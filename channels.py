"""Online handoff of one ingestion channel between independent stores."""
import argparse
from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import sqlite3
from threading import Lock

CHANNELS = ('north', 'south')
EVENT = re.compile(r'[a-zA-Z0-9_-]{1,48}')
MAX_EVENTS = 512
MAX_BODY = 128 * 1024


class Rejected(ValueError):
    def __init__(self, status, message):
        self.status = status
        super().__init__(message)


def value(data):
    if type(data) is not int or not -(2**31) <= data < 2**31:
        raise Rejected(400, 'expected an integer sample')
    return data


@contextmanager
def database(path, write=False):
    with closing(sqlite3.connect(path, timeout=4, isolation_level=None)) as conn, conn:
        conn.execute('PRAGMA synchronous=FULL')
        conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
        yield conn


def event_path(path):
    parts = path.split('/')
    if len(parts) not in (3, 4) or parts[1] != 'channels' or parts[2] not in CHANNELS:
        raise Rejected(404, 'unknown channel endpoint')
    if len(parts) == 4 and not EVENT.fullmatch(parts[3]):
        raise Rejected(404, 'invalid event identifier')
    return parts[2], parts[3] if len(parts) == 4 else None


class Node:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as conn, conn:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
                raise RuntimeError('SQLite WAL required')
            conn.execute('CREATE TABLE IF NOT EXISTS events (channel TEXT, id TEXT, value INTEGER NOT NULL, PRIMARY KEY(channel,id)) WITHOUT ROWID')

    def dispatch(self, method, path, data):
        channel, event = event_path(path)
        if method not in ('GET', 'PUT'):
            raise Rejected(405, 'method unsupported')
        with database(self.path, write=method == 'PUT') as conn:
            if method == 'GET' and event is not None:
                row = conn.execute('SELECT value FROM events WHERE channel=? AND id=?', (channel, event)).fetchone()
                if row is None:
                    raise Rejected(404, 'event missing')
                return row[0]
            observed = dict(conn.execute('SELECT id,value FROM events WHERE channel=?', (channel,)))
            if method == 'GET':
                return observed
            if event is not None:
                sample = value(data)
                if event in observed:
                    if observed[event] != sample:
                        raise Rejected(409, 'event identity conflict')
                    return sample
                if len(observed) >= MAX_EVENTS:
                    raise Rejected(507, 'channel capacity reached')
                conn.execute('INSERT INTO events VALUES (?,?,?)', (channel, event, sample))
                return sample
            if type(data) is not dict or len(data) > MAX_EVENTS or any(not EVENT.fullmatch(key) for key in data):
                raise Rejected(400, 'invalid channel snapshot')
            incoming = {key: value(sample) for key, sample in data.items()}
            if any(incoming.get(key) != sample for key, sample in observed.items()):
                raise Rejected(409, 'target has divergent events')
            conn.executemany('INSERT INTO events VALUES (?,?,?)',
                             ((channel, key, sample) for key, sample in incoming.items() if key not in observed))
            return len(incoming)


def request(endpoint, method, path, data=None):
    conn = HTTPConnection(endpoint, timeout=4)
    try:
        conn.request(method, path, None if data is None else json.dumps(data).encode('utf-8'))
        response = conn.getresponse()
        body = response.read(MAX_BODY + 1)
        if len(body) > MAX_BODY:
            raise ValueError('upstream body too large')
        return response.status, json.loads(body)
    finally:
        conn.close()


def call(endpoint, method, path, data=None):
    try:
        status, result = request(endpoint, method, path, data)
    except (OSError, HTTPException, ValueError) as exc:
        raise Rejected(503, 'channel store unavailable') from exc
    if status != 200:
        raise Rejected(status, result['error'])
    return result


class Router:
    def __init__(self, source, destination, path):
        self.endpoints = {'source': source, 'target': destination}
        self.path = path
        self.locks = {channel: Lock() for channel in CHANNELS}
        with database(path, write=True) as conn:
            conn.execute('CREATE TABLE IF NOT EXISTS route (channel TEXT PRIMARY KEY, owner TEXT NOT NULL)')
            self.owners = dict(conn.execute('SELECT channel,owner FROM route'))

    def dispatch(self, method, path, data):
        if path.startswith('/move/') and method == 'POST':
            channel = path.removeprefix('/move/')
            if channel not in CHANNELS:
                raise Rejected(404, 'unknown channel')
            return self.move(channel)
        channel, event = event_path(path)
        if method not in ('GET', 'PUT') or method == 'PUT' and event is None:
            raise Rejected(405, 'method unsupported')
        with self.locks[channel]:
            owner = self.owners.get(channel, 'source')
            result = call(self.endpoints[owner], method, path, data)
            return {'owner': owner, 'result': result}

    def move(self, channel):
        path = f'/channels/{channel}'
        with self.locks[channel]:
            if self.owners.get(channel) == 'target':
                return {'owner': 'target'}
            snapshot = call(self.endpoints['source'], 'GET', path)
            call(self.endpoints['target'], 'PUT', path, snapshot)
            if call(self.endpoints['target'], 'GET', path) != snapshot:
                raise Rejected(409, 'target does not match source')
            with database(self.path, write=True) as conn:
                conn.execute('INSERT INTO route VALUES (?,?)', (channel, 'target'))
            self.owners[channel] = 'target'
            return {'owner': 'target', 'copied': len(snapshot)}


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(6)
        super().setup()

    def exchange(self):
        try:
            length = self.headers.get('Content-Length', '0')
            if (self.headers.get('Transfer-Encoding') or len(length) > 8
                    or not length.isascii() or not length.isdecimal()):
                raise Rejected(400, 'invalid request length')
            size = int(length)
            if size > MAX_BODY:
                raise Rejected(413, 'request body too large')
            data = self.rfile.read(size)
            if len(data) != size:
                raise Rejected(400, 'truncated request body')
            result = self.server.app.dispatch(self.command, self.path, json.loads(data) if size else None)
            status = 200
        except Rejected as exc:
            status, result = exc.status, {'error': str(exc)}
        except (ValueError, RecursionError):
            status, result = 400, {'error': 'invalid JSON'}
        except (OSError, sqlite3.Error):
            status, result = 503, {'error': 'store temporarily unavailable'}
        raw = json.dumps(result).encode('utf-8')
        try:
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except OSError:
            pass

    do_GET = do_PUT = do_POST = exchange

    def log_message(self, *_):
        pass


def server(app, host='127.0.0.1', port=0):
    listener = ThreadingHTTPServer((host, port), Handler)
    listener.app = app
    return listener


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--port', type=int, default=8080)
    cli.add_argument('--host', default='127.0.0.1')
    cli.add_argument('path')
    cli.add_argument('upstreams', nargs='*')
    args = cli.parse_args()
    if not args.upstreams:
        app = Node(args.path)
    elif len(args.upstreams) == 2:
        app = Router(*args.upstreams, args.path)
    else:
        cli.error('supply both upstreams for a router')
    with server(app, args.host, args.port) as listener:
        listener.serve_forever()


if __name__ == '__main__':
    main()
