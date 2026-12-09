"""Online handoff of one ingestion channel between independent stores.

Two router gateways may front the same source/target node pair.  They share
the routing database, which is also their coordination point:

* ``route`` holds the committed owner of each channel.
* ``migration`` holds a short, lease-based handoff slot so only one gateway
  moves a channel at a time.  The phase is either ``copying`` (the channel is
  still served from the source) or ``switching`` (the source is fenced and the
  final drain is running).

Regular reads and writes never block on the target node.  During the copying
phase every write stays on the source.  When the mover fences the source,
writes that arrive at either gateway wait briefly for the commit and are then
served by the new owner, so no confirmed event is lost, duplicated or moved
with a changed value.
"""
import argparse
from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import sqlite3
import time
import uuid
from threading import Lock

CHANNELS = ('north', 'south')
EVENT = re.compile(r'[a-zA-Z0-9_-]{1,48}')
MAX_EVENTS = 512
MAX_BODY = 128 * 1024

# Upstream call budgets.  Event calls must leave the gateway inside the 1.5s
# end-to-end limit even when a store is unresponsive; migration calls are
# allowed to ride out the documented 2.5s target pause.
EVENT_TIMEOUT = 1.25
MIGRATION_TIMEOUT = 8.0
MIGRATION_LEASE = 15.0
HANDOFF_WAIT = 1.1
FENCE_STATUS = 423
POLL_INTERVAL = 0.02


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
        self._fence_lock = Lock()
        self._fences = {}
        # Serializes single-event writes against fence changes so a fence can
        # only activate after an in-flight write has committed.  Without this,
        # a write that passed the fence check could commit after the drain
        # read the source and lose the event at the new owner.
        self._channel_locks = {channel: Lock() for channel in CHANNELS}
        with closing(sqlite3.connect(path)) as conn, conn:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
                raise RuntimeError('SQLite WAL required')
            conn.execute('CREATE TABLE IF NOT EXISTS events (channel TEXT, id TEXT, value INTEGER NOT NULL, PRIMARY KEY(channel,id)) WITHOUT ROWID')

    def _fenced(self, channel):
        """Return the active fence token for a channel, expiring stale ones."""
        now = time.monotonic()
        with self._fence_lock:
            current = self._fences.get(channel)
            if current is None:
                return None
            token, deadline = current
            if deadline <= now:
                self._fences.pop(channel, None)
                return None
            return token

    def fence(self, path, data):
        parts = path.split('/')
        if len(parts) != 3 or parts[1] not in ('fence', 'unfence') or parts[2] not in CHANNELS:
            raise Rejected(404, 'unknown fence endpoint')
        _, action, channel = parts
        if not isinstance(data, dict) or not isinstance(data.get('token'), str) or not data['token']:
            raise Rejected(400, 'invalid fence request')
        token = data['token']
        now = time.monotonic()
        # Holding the channel lock makes this linearize with single-event
        # writes: once this returns fenced, every earlier write has committed.
        with self._channel_locks[channel]:
            with self._fence_lock:
                current = self._fences.get(channel)
                if action == 'unfence':
                    if current is None or current[1] <= now or current[0] == token:
                        self._fences.pop(channel, None)
                    return {'fenced': channel in self._fences}
                if current is not None and current[1] > now and current[0] != token:
                    raise Rejected(409, 'fence already held')
                lease = data.get('lease', MIGRATION_LEASE)
                if type(lease) not in (int, float) or not 0 < lease <= MIGRATION_LEASE:
                    raise Rejected(400, 'invalid fence lease')
                self._fences[channel] = (token, now + lease)
                return {'fenced': True, 'token': token}

    def _event_write(self, conn, channel, event, data):
        observed = dict(conn.execute('SELECT id,value FROM events WHERE channel=?', (channel,)))
        sample = value(data)
        if event in observed:
            if observed[event] != sample:
                raise Rejected(409, 'event identity conflict')
            return sample
        if len(observed) >= MAX_EVENTS:
            raise Rejected(507, 'channel capacity reached')
        conn.execute('INSERT INTO events VALUES (?,?,?)', (channel, event, sample))
        return sample

    def dispatch(self, method, path, data):
        if method == 'POST' and path.startswith(('/fence/', '/unfence/')):
            return self.fence(path, data)
        channel, event = event_path(path)
        if method not in ('GET', 'PUT'):
            raise Rejected(405, 'method unsupported')
        # Single-event writes take the channel lock for the whole transaction
        # so they linearize against fence changes: a write that observes the
        # unfenced state is guaranteed to commit before any later fence.
        if method == 'PUT' and event is not None:
            with self._channel_locks[channel]:
                if self._fenced(channel) is not None:
                    raise Rejected(FENCE_STATUS, 'channel fenced')
                with database(self.path, write=True) as conn:
                    return self._event_write(conn, channel, event, data)
        with database(self.path, write=method == 'PUT') as conn:
            if method == 'GET' and event is not None:
                row = conn.execute('SELECT value FROM events WHERE channel=? AND id=?', (channel, event)).fetchone()
                if row is None:
                    raise Rejected(404, 'event missing')
                return row[0]
            observed = dict(conn.execute('SELECT id,value FROM events WHERE channel=?', (channel,)))
            if method == 'GET':
                return observed
            if type(data) is not dict or len(data) > MAX_EVENTS or any(not EVENT.fullmatch(key) for key in data):
                raise Rejected(400, 'invalid channel snapshot')
            incoming = {key: value(sample) for key, sample in data.items()}
            if any(incoming.get(key) != sample for key, sample in observed.items()):
                raise Rejected(409, 'target has divergent events')
            conn.executemany('INSERT INTO events VALUES (?,?,?)',
                             ((channel, key, sample) for key, sample in incoming.items() if key not in observed))
            return len(incoming)


def request(endpoint, method, path, data=None, timeout=8.0):
    conn = HTTPConnection(endpoint, timeout=timeout)
    try:
        conn.request(method, path, None if data is None else json.dumps(data).encode('utf-8'))
        response = conn.getresponse()
        body = response.read(MAX_BODY + 1)
        if len(body) > MAX_BODY:
            raise ValueError('upstream body too large')
        return response.status, json.loads(body)
    finally:
        conn.close()


def call(endpoint, method, path, data=None, timeout=MIGRATION_TIMEOUT):
    try:
        status, result = request(endpoint, method, path, data, timeout)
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
        with closing(sqlite3.connect(path)) as conn, conn:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
                raise RuntimeError('SQLite WAL required')
            conn.execute('CREATE TABLE IF NOT EXISTS route (channel TEXT PRIMARY KEY, owner TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS migration ('
                         'channel TEXT PRIMARY KEY, holder TEXT NOT NULL, phase TEXT NOT NULL, '
                         'token TEXT NOT NULL, deadline REAL NOT NULL)')

    def routing(self, channel):
        """Return (committed owner, live handoff phase) from the shared DB."""
        with database(self.path) as conn:
            row = conn.execute('SELECT owner FROM route WHERE channel=?', (channel,)).fetchone()
            migration = conn.execute('SELECT phase, deadline FROM migration WHERE channel=?',
                                     (channel,)).fetchone()
        owner = row[0] if row is not None else 'source'
        phase = None
        if migration is not None and migration[1] > time.monotonic():
            phase = migration[0]
        return owner, phase

    def acquire_migration(self, channel):
        holder = uuid.uuid4().hex
        token = uuid.uuid4().hex
        while True:
            try:
                with database(self.path, write=True) as conn:
                    row = conn.execute('SELECT deadline FROM migration WHERE channel=?',
                                       (channel,)).fetchone()
                    if row is not None and row[0] > time.monotonic():
                        busy = True
                    else:
                        conn.execute('INSERT INTO migration VALUES (?,?,?,?,?) '
                                     'ON CONFLICT(channel) DO UPDATE SET '
                                     'holder=excluded.holder, phase=excluded.phase, '
                                     'token=excluded.token, deadline=excluded.deadline',
                                     (channel, holder, 'copying', token,
                                      time.monotonic() + MIGRATION_LEASE))
                        busy = False
                if not busy:
                    return holder, token
            except sqlite3.Error:
                pass
            time.sleep(POLL_INTERVAL)

    def refresh_migration(self, channel, holder, phase):
        with database(self.path, write=True) as conn:
            conn.execute('UPDATE migration SET phase=?, deadline=? WHERE channel=? AND holder=?',
                         (phase, time.monotonic() + MIGRATION_LEASE, channel, holder))

    def release_migration(self, channel, holder):
        with database(self.path, write=True) as conn:
            conn.execute('DELETE FROM migration WHERE channel=? AND holder=?', (channel, holder))

    def wait_handoff(self, channel, deadline):
        while True:
            owner, phase = self.routing(channel)
            if phase is None:
                return owner
            if time.monotonic() >= deadline:
                raise Rejected(503, 'channel handoff in progress')
            time.sleep(POLL_INTERVAL)

    def dispatch(self, method, path, data):
        if path.startswith('/move/') and method == 'POST':
            channel = path.removeprefix('/move/')
            if channel not in CHANNELS:
                raise Rejected(404, 'unknown channel')
            return self.move(channel)
        channel, event = event_path(path)
        if method not in ('GET', 'PUT') or method == 'PUT' and event is None:
            raise Rejected(405, 'method unsupported')
        if method == 'GET':
            owner, _ = self.routing(channel)
            return {'owner': owner,
                    'result': call(self.endpoints[owner], method, path, data, EVENT_TIMEOUT)}
        deadline = time.monotonic() + HANDOFF_WAIT
        while True:
            owner, phase = self.routing(channel)
            if owner == 'target':
                result = call(self.endpoints['target'], method, path, data, EVENT_TIMEOUT)
                return {'owner': 'target', 'result': result}
            if phase == 'switching':
                self.wait_handoff(channel, deadline)
                continue
            try:
                result = call(self.endpoints['source'], method, path, data, EVENT_TIMEOUT)
                return {'owner': 'source', 'result': result}
            except Rejected as exc:
                if exc.status != FENCE_STATUS:
                    raise
                self.wait_handoff(channel, deadline)

    def drain_and_verify(self, channel, holder):
        field = f'/channels/{channel}'
        stable = 0
        while True:
            source_snapshot = call(self.endpoints['source'], 'GET', field)
            target_snapshot = call(self.endpoints['target'], 'GET', field)
            divergent = any(key in target_snapshot and target_snapshot[key] != sample
                            for key, sample in source_snapshot.items())
            if divergent or set(target_snapshot) - set(source_snapshot):
                raise Rejected(409, 'target has divergent events')
            missing = {key: sample for key, sample in source_snapshot.items()
                       if key not in target_snapshot}
            if missing:
                call(self.endpoints['target'], 'PUT', field, missing)
                stable = 0
                continue
            if source_snapshot == target_snapshot:
                stable += 1
                if stable == 2:
                    return len(source_snapshot)
            self.refresh_migration(channel, holder, 'switching')
            time.sleep(POLL_INTERVAL)

    def move(self, channel):
        with self.locks[channel]:
            holder, token = self.acquire_migration(channel)
            fenced = False
            try:
                owner, _ = self.routing(channel)
                if owner == 'target':
                    return {'owner': 'target'}
                field = f'/channels/{channel}'
                self.refresh_migration(channel, holder, 'copying')
                # Observe the target once while the channel is still served
                # from the source.  This also lets a slow target delay the
                # handoff without blocking any event write, which keeps going
                # to the source until the fence below.
                call(self.endpoints['target'], 'GET', field)
                call(self.endpoints['source'], 'POST', f'/fence/{channel}',
                     {'token': token, 'lease': MIGRATION_LEASE})
                fenced = True
                self.refresh_migration(channel, holder, 'switching')
                copied = self.drain_and_verify(channel, holder)
                with database(self.path, write=True) as conn:
                    conn.execute('INSERT INTO route(channel,owner) VALUES(?,?) '
                                 'ON CONFLICT(channel) DO UPDATE SET owner=excluded.owner',
                                 (channel, 'target'))
                    conn.execute('DELETE FROM migration WHERE channel=? AND holder=?',
                                 (channel, holder))
                return {'owner': 'target', 'copied': copied}
            finally:
                if fenced:
                    try:
                        call(self.endpoints['source'], 'POST', f'/unfence/{channel}',
                             {'token': token}, timeout=EVENT_TIMEOUT)
                    except Rejected:
                        pass
                try:
                    self.release_migration(channel, holder)
                except sqlite3.Error:
                    pass


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(10)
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
