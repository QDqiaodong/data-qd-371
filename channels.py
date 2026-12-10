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
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import sqlite3
import struct
import time
import uuid
import zlib
import threading
from threading import Lock, Thread, current_thread

CHANNELS = ('north', 'south')
EVENT = re.compile(r'[a-zA-Z0-9_-]{1,48}')
BATCH_LIMIT = 512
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

# Paired batch recovery.  A pending job is a lease-backed reservation in the
# shared routing database; the owning gateway refreshes the lease while its
# saga is alive.  A killed gateway stops refreshing, so the reservation and
# any provenance-marked partial legs are reclaimed by the reaper within the
# documented five-second window after the nodes answer again.
PAIR_CALL_TIMEOUT = 1.5
PAIR_READ_BUDGET = 4.0
PAIR_WRITE_BUDGET = 5.0
PAIR_OWNER_BUDGET = 2.0
PAIR_JOB_LEASE = 4.0
PAIR_REAP_INTERVAL = 0.2
PAIR_ROLLBACK_TIMEOUT = 0.6

# Disaster recovery.  The routing disk (and every file beside it) may be
# permanently lost, so all evidence needed to rebuild authoritative ownership
# and committed pairs must live on the two station data disks instead:
#
# * ``route_state`` rows are written to both stations when a cutover commits
#   and survive the routing database disappearing.  They disambiguate a
#   one-station recovery where snapshots alone cannot say who owns a channel.
# * ``pair_records`` rows are written in the same transaction as each pair
#   leg, so a batch whose answer never came back can still be reconstructed
#   when both legs are present, or undone when only one station holds evidence.
RECOVER_PROBE_TIMEOUT = 0.6
RECOVER_LOCK_TIMEOUT = 5.0
ENROLL_INTERVAL = 0.5
LIVENESS_INTERVAL = 0.25
UNKNOWN_OWNER = 'unknown'

# Disconnection-recorder replay packets (POST /replay, application/octet-stream).
# Wire framing is HDLC-like: the packet opens with a single 0x7e header and
# every segment (one frame) is closed by 0x7e.  Inside a segment 7d 5e and
# 7d 5d unescape to 7e and 7d; any other 7d lead is a bad escape.  A decoded
# frame is channel byte (0=north, 1=south), ID length, ASCII ID in the normal
# event format, signed big-endian int32 sample and big-endian CRC-32 (zlib)
# over every preceding frame byte.
REPLAY_MARK = 0x7E
REPLAY_ESCAPE = 0x7D
REPLAY_ESCAPED_MARK = 0x5E
REPLAY_ESCAPED_ESCAPE = 0x5D
REPLAY_MAX_BYTES = 16 * 1024
REPLAY_MAX_FRAMES = 64
# The client must collect the whole result within six seconds of finishing
# the send.  Processing stops retrying a frame at this shared deadline so the
# answer (and its in-flight call overrun) stays inside that budget; the
# deadline still covers a station recovering inside the documented 2.5s
# window with room for the ordered north chain to finish afterwards.
REPLAY_BUDGET = 4.6
REPLAY_CALL_TIMEOUT = 1.0
REPLAY_CLASSIFY_TIMEOUT = 0.8
# Bounded intra-channel concurrency for frames that are provably independent
# (distinct ids and enough free capacity).  Eight slow ~70ms station round
# trips in parallel drain 36 new samples in well under the two-second
# readability window without bursting the station accept queue.
REPLAY_CHANNEL_WORKERS = 8

# Store-and-forward intake receipts (PUT /intake/<ticket>).  A accepted
# receipt is one durable row in the shared routing database; a dispatcher
# thread in every gateway delivers pending rows through the ordinary
# per-channel event path to the channel's current authoritative station.
# Same (channel, event) chains are linearized by the durable enqueue seq, and
# each station keeps a durable intake_records attribution row atomically
# with a creating insert so a lost answer is still settled as ``stored``
# after both gateways restart.
INTAKE_LIMIT = 128
INTAKE_SCAN_INTERVAL = 0.05
INTAKE_CALL_TIMEOUT = 0.8
INTAKE_READ_TIMEOUT = 0.8
INTAKE_OWNER_BUDGET = 1.2
INTAKE_BACKOFF_START = 0.1
INTAKE_BACKOFF_MAX = 1.0
INTAKE_CLOSE_JOIN = 2.0
INTAKE_TERMINAL_STATES = ('stored', 'duplicate', 'conflict', 'full')

# Per-request transport context for the internal batch provenance header.
# Handler threads are one-request threads, so a thread-local is enough and
# keeps the wire path identical to an ordinary single-event PUT.
request_context = threading.local()


class Rejected(ValueError):
    def __init__(self, status, message):
        self.status = status
        super().__init__(message)


def value(data):
    if type(data) is not int or not -(2**31) <= data < 2**31:
        raise Rejected(400, 'expected an integer sample')
    return data


def parse_pair_batch(batch, data):
    """Validate ``PUT /pairs/<batch>`` and return the normalized document.

    The document is exactly ``{"north": {event: int}, "south": {event: int}}``
    with one event identity per channel.  The normalized structure is also the
    canonical content used for idempotency and conflict comparison.
    """
    if not isinstance(batch, str) or not EVENT.fullmatch(batch):
        raise Rejected(404, 'invalid batch identifier')
    if type(data) is not dict or set(data) != set(CHANNELS):
        raise Rejected(400, 'pair body must contain exactly north and south')
    doc = {}
    for channel in CHANNELS:
        spec = data[channel]
        if type(spec) is not dict or len(spec) != 1:
            raise Rejected(400, f'{channel} must contain exactly one event')
        event, sample = next(iter(spec.items()))
        if not isinstance(event, str) or not EVENT.fullmatch(event):
            raise Rejected(400, 'invalid event identifier in pair')
        doc[channel] = {event: value(sample)}
    return doc


def pair_canonical(doc):
    return json.dumps(doc, sort_keys=True, separators=(',', ':'))


# ----------------------------------------------------------------- replay codec

class ReplayFrame:
    """One structurally valid replay frame addressed to a channel."""

    __slots__ = ('channel', 'event', 'value')

    def __init__(self, channel, event, value):
        self.channel = channel
        self.event = event
        self.value = value


def encode_replay_frame(channel_byte, event, value, bad_crc=False):
    """Encode the unescaped frame payload (channel..CRC) for one frame."""
    if channel_byte not in (0, 1):
        raise ValueError('replay channel byte must be 0 (north) or 1 (south)')
    if not isinstance(event, str) or not EVENT.fullmatch(event):
        raise ValueError('invalid replay event identifier')
    if type(value) is not int or not -(2 ** 31) <= value < 2 ** 31:
        raise ValueError('replay sample must be a signed 32-bit integer')
    ident = event.encode('ascii')
    body = bytes((channel_byte, len(ident))) + ident + struct.pack('>i', value)
    crc = zlib.crc32(body) & 0xFFFFFFFF
    if bad_crc:
        crc ^= 0xFFFFFFFF
    return body + struct.pack('>I', crc)


def escape_replay_segment(payload):
    """Escape the frame payload so no raw 0x7e/0x7d survives in a segment."""
    out = bytearray()
    for byte in payload:
        if byte == REPLAY_MARK:
            out.extend((REPLAY_ESCAPE, REPLAY_ESCAPED_MARK))
        elif byte == REPLAY_ESCAPE:
            out.extend((REPLAY_ESCAPE, REPLAY_ESCAPED_ESCAPE))
        else:
            out.append(byte)
    return bytes(out)


def build_replay_packet(frames):
    """Build a wire packet from frame specifications.

    Each specification is either a ``(channel_byte, event, value[, bad_crc])``
    tuple or an already-encoded raw frame ``bytes`` (used to craft malformed
    segments in tests).  The leading 0x7e header and the closing 0x7e of
    every segment are added here.
    """
    packet = bytearray((REPLAY_MARK,))
    for spec in frames:
        if isinstance(spec, (bytes, bytearray)):
            payload = bytes(spec)
        else:
            channel_byte, event, value = spec[:3]
            bad_crc = bool(spec[3]) if len(spec) > 3 else False
            payload = encode_replay_frame(
                channel_byte, event, value, bad_crc=bad_crc)
        packet.extend(escape_replay_segment(payload))
        packet.append(REPLAY_MARK)
    return bytes(packet)


def _unescape_replay_segment(raw):
    """Reverse segment escaping; return ``None`` on an invalid escape."""
    out = bytearray()
    i = 0
    while i < len(raw):
        byte = raw[i]
        if byte == REPLAY_ESCAPE:
            if i + 1 >= len(raw):
                return None  # dangling escape lead at segment end
            following = raw[i + 1]
            if following == REPLAY_ESCAPED_MARK:
                out.append(REPLAY_MARK)
            elif following == REPLAY_ESCAPED_ESCAPE:
                out.append(REPLAY_ESCAPE)
            else:
                return None  # any other escape pair is invalid
            i += 2
        else:
            out.append(byte)
            i += 1
    return bytes(out)


def _parse_replay_payload(payload):
    """Validate and decode an unescaped frame payload; ``None`` if bad."""
    if len(payload) < 10:
        return None
    channel_byte = payload[0]
    if channel_byte not in (0, 1):
        return None
    id_length = payload[1]
    # channel(1) + id-length(1) + ID + sample(4) + CRC(4)
    if len(payload) != 2 + id_length + 8:
        return None
    try:
        event = payload[2:2 + id_length].decode('ascii')
    except UnicodeDecodeError:
        return None
    if not EVENT.fullmatch(event):
        return None
    value = struct.unpack('>i', payload[2 + id_length:6 + id_length])[0]
    stored_crc = struct.unpack('>I', payload[6 + id_length:10 + id_length])[0]
    calculated_crc = zlib.crc32(payload[:6 + id_length]) & 0xFFFFFFFF
    if stored_crc != calculated_crc:
        return None
    return ReplayFrame(CHANNELS[channel_byte], event, value)


def _parse_replay_segment(raw):
    payload = _unescape_replay_segment(raw)
    if payload is None:
        return None
    return _parse_replay_payload(payload)


def parse_replay_packet(packet):
    """Parse a raw replay packet into one item per segment position.

    A valid item is a :class:`ReplayFrame`; a structurally bad segment (empty
    segment, bad escape, bad content or CRC, or a trailing unclosed non-empty
    segment) is ``None`` and maps to a per-frame ``400`` result.

    Fatal packet-level problems raise :class:`Rejected(400)` before any frame
    is processed: a missing leading header, an empty packet, the 16 KiB or
    64-frame limit, or a packet with no segment at all.
    """
    if (not isinstance(packet, (bytes, bytearray)) or len(packet) == 0
            or packet[0] != REPLAY_MARK):
        raise Rejected(400, 'replay packet must start with the 0x7e header')
    if len(packet) > REPLAY_MAX_BYTES:
        raise Rejected(400, 'replay packet exceeds the 16 KiB limit')
    items = []
    segment = bytearray()
    for byte in packet[1:]:
        if byte == REPLAY_MARK:
            # The delimiter closes the current segment (possibly empty, which
            # is itself one bad frame position).
            items.append(_parse_replay_segment(bytes(segment)))
            segment = bytearray()
        else:
            segment.append(byte)
    if segment:
        # Bytes after the last closing delimiter (or after the header when no
        # delimiter exists) are a trailing non-empty segment that never got
        # its closing 0x7e: the framing rule counts it as one bad frame even
        # when the undecoded bytes happen to look like a valid frame.
        items.append(None)
    if not items:
        raise Rejected(400, 'replay packet contains no frames')
    if len(items) > REPLAY_MAX_FRAMES:
        raise Rejected(400, 'replay packet exceeds the 64 frame limit')
    return items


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
            conn.execute('CREATE TABLE IF NOT EXISTS events (channel TEXT, id TEXT, value INTEGER NOT NULL, '
                         'batch TEXT, PRIMARY KEY(channel,id)) WITHOUT ROWID')
            # Older stores predate pair provenance; add the marker column.
            try:
                conn.execute('ALTER TABLE events ADD COLUMN batch TEXT')
            except sqlite3.OperationalError:
                pass
            # Durable cutover evidence: the owner committed for a channel when
            # this station last took part in a migration.  Written to both
            # stations so the routing database can be rebuilt from their disks.
            conn.execute('CREATE TABLE IF NOT EXISTS route_state ('
                         'channel TEXT PRIMARY KEY, owner TEXT NOT NULL, updated REAL NOT NULL)')
            # One durable row per committed pair leg, inserted atomically with
            # the event it describes.  Recovery joins the two stations' rows to
            # decide which batches truly committed and which only half-wrote.
            conn.execute('CREATE TABLE IF NOT EXISTS pair_records ('
                         'batch TEXT NOT NULL, channel TEXT NOT NULL, '
                         'event TEXT NOT NULL, value INTEGER NOT NULL, '
                         'doc TEXT NOT NULL, updated REAL NOT NULL, '
                         'PRIMARY KEY(batch, channel)) WITHOUT ROWID')
            # One durable attribution row per intake ticket whose marked
            # delivery performed the creating insert, written in the same
            # transaction as the event.  A pre-existing same-value event never
            # creates this row, so after a lost ack / gateway restart the
            # dispatcher can still tell this receipt's first persistence
            # (stored) from a sample that already existed (duplicate).
            conn.execute('CREATE TABLE IF NOT EXISTS intake_records ('
                         'ticket TEXT PRIMARY KEY, channel TEXT NOT NULL, '
                         'event TEXT NOT NULL, value INTEGER NOT NULL, '
                         'updated REAL NOT NULL) WITHOUT ROWID')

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
            result = sample
        else:
            if len(observed) >= MAX_EVENTS:
                raise Rejected(507, 'channel capacity reached')
            marker = getattr(request_context, 'pair_batch', None)
            if not isinstance(marker, str) or not EVENT.fullmatch(marker):
                marker = None
            conn.execute('INSERT INTO events (channel,id,value,batch) VALUES (?,?,?,?)',
                         (channel, event, sample, marker))
            intake_ticket = getattr(request_context, 'intake_ticket', None)
            if isinstance(intake_ticket, str) and EVENT.fullmatch(intake_ticket):
                # Same transaction as the creating insert: if the answer is
                # lost and the gateway dies, the ticket still has durable
                # proof that this delivery first persisted the event.
                conn.execute(
                    'INSERT INTO intake_records(ticket,channel,event,value,updated) '
                    'VALUES (?,?,?,?,?) ON CONFLICT(ticket) DO UPDATE SET '
                    'channel=excluded.channel, event=excluded.event, '
                    'value=excluded.value, updated=excluded.updated',
                    (intake_ticket, channel, event, sample, time.time()))
            result = sample
        # A pair leg carries its batch marker and the canonical two-station
        # document.  The evidence row is upserted in the same transaction as
        # the event, including for a pre-existing same-value leg, so recovery
        # can prove the batch committed on this channel even when the event
        # itself was already there.
        marker = getattr(request_context, 'pair_batch', None)
        doc = getattr(request_context, 'pair_doc', None)
        if (isinstance(marker, str) and EVENT.fullmatch(marker)
                and isinstance(doc, str) and 0 < len(doc) <= MAX_BODY):
            conn.execute(
                'INSERT INTO pair_records(batch,channel,event,value,doc,updated) '
                'VALUES (?,?,?,?,?,?) ON CONFLICT(batch,channel) DO UPDATE SET '
                'event=excluded.event, value=excluded.value, doc=excluded.doc, '
                'updated=excluded.updated',
                (marker, channel, event, sample, doc, time.time()))
        return result

    def pair_rollback(self, path, data):
        """Internal compensation: delete only rows marked with this batch."""
        parts = path.split('/')
        if (len(parts) != 4 or parts[1] != 'pair' or parts[2] != 'rollback'
                or not EVENT.fullmatch(parts[3])):
            raise Rejected(404, 'unknown pair rollback endpoint')
        batch = parts[3]
        if type(data) is not dict or type(data.get('legs')) is not list:
            raise Rejected(400, 'invalid pair rollback request')
        removed = 0
        for leg in data['legs']:
            if type(leg) is not dict:
                raise Rejected(400, 'invalid pair rollback leg')
            channel, event = leg.get('channel'), leg.get('id')
            if channel not in CHANNELS or not isinstance(event, str) or not EVENT.fullmatch(event):
                raise Rejected(400, 'invalid pair rollback leg')
            with self._channel_locks[channel]:
                with database(self.path, write=True) as conn:
                    cur = conn.execute(
                        'DELETE FROM events WHERE channel=? AND id=? AND batch=?',
                        (channel, event, batch))
                    removed += cur.rowcount
                    # The durable leg evidence is part of the same provenance:
                    # an undone half-batch must leave no trace that recovery
                    # could later mistake for a committed pair.
                    conn.execute('DELETE FROM pair_records WHERE batch=? AND channel=?',
                                 (batch, channel))
        return {'rolled_back': removed}

    def route_state(self, path, data):
        """Read or replace the durable per-channel ownership marker."""
        parts = path.split('/')
        if len(parts) != 3 or parts[1] != 'route-state' or parts[2] not in CHANNELS:
            raise Rejected(404, 'unknown route state endpoint')
        channel = parts[2]
        if data is None:
            with database(self.path) as conn:
                row = conn.execute('SELECT owner FROM route_state WHERE channel=?',
                                   (channel,)).fetchone()
            return {'channel': channel, 'owner': row[0] if row is not None else None}
        if not isinstance(data, dict) or data.get('owner') not in ('source', 'target'):
            raise Rejected(400, 'invalid route state request')
        with database(self.path, write=True) as conn:
            conn.execute(
                'INSERT INTO route_state(channel,owner,updated) VALUES (?,?,?) '
                'ON CONFLICT(channel) DO UPDATE SET owner=excluded.owner, updated=excluded.updated',
                (channel, data['owner'], time.time()))
        return {'channel': channel, 'owner': data['owner']}

    def pair_record_upsert(self, path, data):
        """Admin backfill of one durable pair leg without touching events."""
        parts = path.split('/')
        if (len(parts) != 4 or parts[1] != 'admin' or parts[2] != 'pair-record'
                or not EVENT.fullmatch(parts[3])):
            raise Rejected(404, 'unknown pair record endpoint')
        batch = parts[3]
        if not isinstance(data, dict):
            raise Rejected(400, 'invalid pair record request')
        channel = data.get('channel')
        event = data.get('event')
        if channel not in CHANNELS or not isinstance(event, str) or not EVENT.fullmatch(event):
            raise Rejected(400, 'invalid pair record leg')
        sample = value(data.get('value'))
        doc = data.get('doc')
        if not isinstance(doc, str) or not doc or len(doc) > MAX_BODY:
            raise Rejected(400, 'invalid pair record document')
        with self._channel_locks[channel]:
            with database(self.path, write=True) as conn:
                conn.execute(
                    'INSERT INTO pair_records(batch,channel,event,value,doc,updated) '
                    'VALUES (?,?,?,?,?,?) ON CONFLICT(batch,channel) DO UPDATE SET '
                    'event=excluded.event, value=excluded.value, doc=excluded.doc, '
                    'updated=excluded.updated',
                    (batch, channel, event, sample, doc, time.time()))
        return {'batch': batch, 'channel': channel}

    def pair_records(self, path):
        """Return durable pair legs grouped as ``{batch: {channel: leg}}``."""
        if path != '/pair-records':
            raise Rejected(404, 'unknown pair records endpoint')
        with database(self.path) as conn:
            rows = conn.execute(
                'SELECT batch, channel, event, value, doc FROM pair_records').fetchall()
        records = {}
        for batch, channel, event, sample, doc in rows:
            records.setdefault(batch, {})[channel] = {
                'channel': channel, 'event': event,
                'value': sample, 'doc': doc}
        return records

    def intake_record(self, path):
        """Return the durable attribution row for one intake ticket."""
        parts = path.split('/')
        if len(parts) != 3 or parts[1] != 'intake-records':
            raise Rejected(404, 'unknown intake record endpoint')
        ticket = parts[2]
        if not EVENT.fullmatch(ticket):
            raise Rejected(404, 'intake record missing')
        with database(self.path) as conn:
            row = conn.execute(
                'SELECT ticket, channel, event, value FROM intake_records '
                'WHERE ticket=?', (ticket,)).fetchone()
        if row is None:
            raise Rejected(404, 'intake record missing')
        return {'ticket': row[0], 'channel': row[1],
                'event': row[2], 'value': row[3]}

    def marked_events(self, path):
        """Return events still carrying an unresolved batch marker per channel."""
        if path != '/marked-events':
            raise Rejected(404, 'unknown marked events endpoint')
        with database(self.path) as conn:
            rows = conn.execute(
                'SELECT channel, id, batch FROM events WHERE batch IS NOT NULL').fetchall()
        marked = {channel: {} for channel in CHANNELS}
        for channel, event, batch in rows:
            marked.setdefault(channel, {})[event] = batch
        return marked

    def diagnostics(self, path):
        if path != '/diag/info':
            raise Rejected(404, 'unknown diagnostics endpoint')
        with database(self.path) as conn:
            event_count = conn.execute('SELECT COUNT(*) FROM events').fetchone()[0]
            pair_count = conn.execute('SELECT COUNT(*) FROM pair_records').fetchone()[0]
            routes = dict(conn.execute('SELECT channel, owner FROM route_state').fetchall())
        return {'events': event_count, 'pair_records': pair_count,
                'route_state': routes}

    def dispatch(self, method, path, data):
        if method == 'POST' and path.startswith(('/fence/', '/unfence/')):
            return self.fence(path, data)
        if method == 'POST' and path.startswith('/pair/rollback/'):
            return self.pair_rollback(path, data)
        if path.startswith('/route-state/'):
            if method not in ('GET', 'POST'):
                raise Rejected(405, 'method unsupported')
            return self.route_state(path, data)
        if path.startswith('/admin/pair-record/'):
            if method != 'POST':
                raise Rejected(405, 'method unsupported')
            return self.pair_record_upsert(path, data)
        if path == '/pair-records':
            if method != 'GET':
                raise Rejected(405, 'method unsupported')
            return self.pair_records(path)
        if path == '/marked-events':
            if method != 'GET':
                raise Rejected(405, 'method unsupported')
            return self.marked_events(path)
        if path.startswith('/intake-records/'):
            if method != 'GET':
                raise Rejected(405, 'method unsupported')
            return self.intake_record(path)
        if path == '/diag/info':
            if method != 'GET':
                raise Rejected(405, 'method unsupported')
            return self.diagnostics(path)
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
            conn.executemany('INSERT INTO events (channel,id,value) VALUES (?,?,?)',
                             ((channel, key, sample) for key, sample in incoming.items() if key not in observed))
            return len(incoming)


def request(endpoint, method, path, data=None, timeout=8.0, headers=None):
    conn = HTTPConnection(endpoint, timeout=timeout)
    try:
        payload = None if data is None else json.dumps(data).encode('utf-8')
        conn.request(method, path, payload, headers or {})
        response = conn.getresponse()
        body = response.read(MAX_BODY + 1)
        if len(body) > MAX_BODY:
            raise ValueError('upstream body too large')
        return response.status, json.loads(body)
    finally:
        conn.close()


def call(endpoint, method, path, data=None, timeout=MIGRATION_TIMEOUT, headers=None):
    try:
        status, result = request(endpoint, method, path, data, timeout, headers)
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
        self._reaper_stop = threading.Event()
        # Serializes concurrent POST /recover calls across this gateway; the
        # shared routing database plus idempotent node evidence keeps recovery
        # safe across the two gateways as well.
        self._recover_lock = Lock()
        # Last observed reachability of each station, cached between probes.
        self._live = {'source': True, 'target': True}
        with closing(sqlite3.connect(path)) as conn, conn:
            if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
                raise RuntimeError('SQLite WAL required')
            conn.execute('CREATE TABLE IF NOT EXISTS route (channel TEXT PRIMARY KEY, owner TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS migration ('
                         'channel TEXT PRIMARY KEY, holder TEXT NOT NULL, phase TEXT NOT NULL, '
                         'token TEXT NOT NULL, deadline REAL NOT NULL)')
            # Committed pair batches.  Only rows here count toward the 512
            # batch retention limit; a pending job is not a committed batch.
            conn.execute('CREATE TABLE IF NOT EXISTS pairs ('
                         'batch TEXT PRIMARY KEY, doc TEXT NOT NULL, '
                         'created REAL NOT NULL, committed REAL NOT NULL)')
            # Lease-backed in-flight/unknown-result pair operations.  A row
            # both reserves the pair identities for contention handling and
            # lets any gateway (or the reaper) finish or undo the batch after
            # the originating gateway exits.
            conn.execute('CREATE TABLE IF NOT EXISTS pair_jobs ('
                         'batch TEXT PRIMARY KEY, doc TEXT NOT NULL, legs TEXT NOT NULL DEFAULT \'[]\', '
                         'state TEXT NOT NULL DEFAULT \'running\', deadline REAL NOT NULL, '
                         'updated REAL NOT NULL)')
            # One-row enrollment marker.  A routing database is either an
            # established one (reopened with its route/pairs intact) or a
            # freshly inserted replacement that must be reconstructed before
            # it may serve traffic.
            conn.execute('CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
            # Shared station liveness so both gateways degrade identically when
            # one station is unreachable, even if that gateway has not probed
            # it itself.
            conn.execute('CREATE TABLE IF NOT EXISTS node_state ('
                         'node TEXT PRIMARY KEY, reachable INTEGER NOT NULL, updated REAL NOT NULL)')
            # Store-and-forward intake receipts.  Every accepted ticket is one
            # row; ``seq`` is the durable enqueue order that linearizes same
            # (channel, event) chains across the two gateways.  ``state`` is
            # pending or one of the fixed terminal outcomes and ``status`` is
            # the HTTP code a retry/GET must answer with.  Retire deletes the
            # row, releasing both the 128-ticket accounting and the ticket id.
            conn.execute('CREATE TABLE IF NOT EXISTS intake_tickets ('
                         'seq INTEGER PRIMARY KEY AUTOINCREMENT, '
                         'ticket TEXT NOT NULL UNIQUE, '
                         'channel TEXT NOT NULL, event TEXT NOT NULL, '
                         'value INTEGER NOT NULL, canonical TEXT NOT NULL, '
                         'state TEXT NOT NULL DEFAULT \'pending\', '
                         'status INTEGER NOT NULL DEFAULT 202, '
                         'created REAL NOT NULL, updated REAL NOT NULL)')
        self._reaper = Thread(target=self._reap_loop, name='pair-reaper', daemon=True)
        self._enroller = Thread(target=self._enroll_loop, name='route-enroller', daemon=True)
        self._liveness = Thread(target=self._liveness_loop, name='node-liveness', daemon=True)
        # Intake dispatcher state.  Workers are daemon threads (one per
        # pending ticket this gateway is driving); the shared database plus
        # atomic terminal transitions and station evidence make duplicate
        # driving by the two gateways safe.
        self._intake_stop = threading.Event()
        self._intake_active = set()
        self._intake_threads = set()
        self._intake_threads_lock = Lock()
        self._intake_scheduler = Thread(
            target=self._intake_loop, name='intake-dispatcher', daemon=True)
        self._bootstrap()
        self._reaper.start()
        self._enroller.start()
        self._liveness.start()
        self._intake_scheduler.start()

    def close(self):
        self._reaper_stop.set()
        self._reaper.join(timeout=1.0)
        self._enroller.join(timeout=1.0)
        self._liveness.join(timeout=1.0)
        self._intake_stop.set()
        self._intake_scheduler.join(timeout=1.0)
        with self._intake_threads_lock:
            intake_threads = list(self._intake_threads)
        deadline = time.monotonic() + INTAKE_CLOSE_JOIN
        for thread in intake_threads:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))

    # --------------------------------------------------------- enrollment

    def _meta(self, key):
        with database(self.path) as conn:
            row = conn.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()
        return row[0] if row is not None else None

    def _set_meta(self, key, value):
        with database(self.path, write=True) as conn:
            conn.execute('INSERT INTO meta(key,value) VALUES(?,?) '
                         'ON CONFLICT(key) DO UPDATE SET value=excluded.value', (key, value))

    def enrolled(self):
        return self._meta('enrolled') == '1'

    def _bootstrap(self):
        """Decide whether a brand-new routing disk may serve immediately.

        An established routing database already carries committed state and is
        enrolled straight away.  An empty replacement disk is enrolled only
        when both stations are reachable and hold no recovery evidence at all
        (the ordinary fresh-cluster case); otherwise it stays gated until an
        operator runs ``POST /recover``.
        """
        with database(self.path) as conn:
            established = (conn.execute('SELECT COUNT(*) FROM route').fetchone()[0]
                           or conn.execute('SELECT COUNT(*) FROM pairs').fetchone()[0]
                           or conn.execute('SELECT COUNT(*) FROM pair_jobs').fetchone()[0]
                           or conn.execute('SELECT COUNT(*) FROM migration').fetchone()[0])
        if established:
            self._set_meta('enrolled', '1')
            return
        statuses = self._probe_nodes()
        if all(statuses.values()) and self._stations_probably_empty():
            self._adopt_default_routes()
            self._set_meta('enrolled', '1')

    def _probe_nodes(self):
        """Return ``{node: reachable}`` from one cheap probe each."""
        statuses = {}
        for name, endpoint in self.endpoints.items():
            try:
                call(endpoint, 'GET', '/diag/info', timeout=RECOVER_PROBE_TIMEOUT)
                statuses[name] = True
            except Rejected:
                statuses[name] = False
        self._record_liveness(statuses)
        return statuses

    def _record_liveness(self, statuses):
        now = time.time()
        with database(self.path, write=True) as conn:
            for name, reachable in statuses.items():
                conn.execute(
                    'INSERT INTO node_state(node,reachable,updated) VALUES(?,?,?) '
                    'ON CONFLICT(node) DO UPDATE SET reachable=excluded.reachable, '
                    'updated=excluded.updated',
                    (name, 1 if reachable else 0, now))
        self._live.update(statuses)

    def _stations_probably_empty(self):
        for endpoint in self.endpoints.values():
            try:
                info = call(endpoint, 'GET', '/diag/info', timeout=RECOVER_PROBE_TIMEOUT)
            except Rejected:
                return False
            if info.get('events') or info.get('pair_records') or info.get('route_state'):
                return False
        return True

    def _adopt_default_routes(self):
        with database(self.path, write=True) as conn:
            for channel in CHANNELS:
                conn.execute('INSERT INTO route(channel,owner) VALUES(?,?) '
                             'ON CONFLICT(channel) DO NOTHING', (channel, 'source'))

    def _enroll_loop(self):
        # Reconcile evidence onto an intact routing database and keep retrying
        # enrollment for a replacement disk while stations are unavailable.
        while not self._reaper_stop.wait(ENROLL_INTERVAL):
            try:
                if self.enrolled():
                    self._reconcile_evidence()
                else:
                    statuses = self._probe_nodes()
                    if all(statuses.values()):
                        self.recover()
            except Exception:
                pass

    def _reconcile_evidence(self):
        """Backfill station evidence missing because it was written elsewhere.

        The routing database is the authority while it survives.  This makes
        every station eventually carry the current route marker and every
        committed pair leg, so a later total loss still has full evidence.
        """
        statuses = self._probe_nodes()
        if not all(statuses.values()):
            return
        with database(self.path) as conn:
            if (conn.execute('SELECT COUNT(*) FROM migration').fetchone()[0]
                    or conn.execute('SELECT COUNT(*) FROM pair_jobs').fetchone()[0]):
                return
            routes = dict(conn.execute('SELECT channel, owner FROM route').fetchall())
            pairs = conn.execute('SELECT doc FROM pairs').fetchall()
        for channel, owner in routes.items():
            if owner not in self.endpoints:
                continue
            try:
                self._write_route_state(channel, owner)
            except Rejected:
                pass
        for batch, doc_text in pairs:
            try:
                doc = json.loads(doc_text)
            except (ValueError, TypeError):
                continue
            self._backfill_pair_leg(batch, doc)

    def _backfill_pair_leg(self, batch, doc):
        canonical = pair_canonical(doc)
        for channel in CHANNELS:
            spec = doc.get(channel)
            if not isinstance(spec, dict) or len(spec) != 1:
                continue
            event, sample = next(iter(spec.items()))
            owner, _ = self.routing(channel)
            endpoint = self.endpoints[owner]
            try:
                call(endpoint, 'POST', f'/admin/pair-record/{batch}',
                     {'channel': channel, 'event': event,
                      'value': sample, 'doc': canonical},
                     timeout=PAIR_CALL_TIMEOUT)
            except Rejected:
                pass

    def _liveness_loop(self):
        while not self._reaper_stop.wait(LIVENESS_INTERVAL):
            try:
                self._probe_nodes()
            except Exception:
                pass

    def _node_reachable(self, name):
        """Cached reachability; the shared node_state table backs a cold cache."""
        with database(self.path) as conn:
            row = conn.execute('SELECT reachable FROM node_state WHERE node=?',
                               (name,)).fetchone()
        if row is None:
            return True
        reachable = row[0] == 1
        self._live[name] = reachable
        return reachable

    def _degraded(self):
        return not all(self._node_reachable(name) for name in self.endpoints)

    # ---------------------------------------------------------------- recovery

    def _node_snapshot(self, name, channel):
        return call(self.endpoints[name], 'GET', f'/channels/{channel}',
                    timeout=RECOVER_PROBE_TIMEOUT)

    def _node_route_marker(self, name, channel):
        result = call(self.endpoints[name], 'GET', f'/route-state/{channel}',
                      timeout=RECOVER_PROBE_TIMEOUT)
        owner = result.get('owner')
        return owner if owner in ('source', 'target') else None

    def _write_route_state(self, channel, owner):
        for name in ('source', 'target'):
            call(self.endpoints[name], 'POST', f'/route-state/{channel}',
                 {'owner': owner}, timeout=RECOVER_PROBE_TIMEOUT)

    @staticmethod
    def _infer_owner(source_view, target_view):
        """Infer an owner from snapshots when both stations are reachable.

        A completed cutover leaves every source event on the target, after
        which new writes land only on the target, so the target is normally a
        strict superset of the source.  A shared key with different values is
        genuine divergence no owner can safely serve.  Events that remain only
        on the source mean the channel never migrated.
        """
        for event, sample in source_view.items():
            if event in target_view and target_view[event] != sample:
                return None
        if all(target_view.get(event) == sample
               for event, sample in source_view.items()) and target_view:
            return 'target'
        return 'source'

    def _decide_channel(self, channel, reachable):
        """Return the serviceable owner, or ``None`` while it is undecided."""
        if all(reachable.values()):
            try:
                source_view = self._node_snapshot('source', channel)
                target_view = self._node_snapshot('target', channel)
            except Rejected:
                return None
            inferred = self._infer_owner(source_view, target_view)
            if inferred is None:
                return None
            # Confirm the inference against the durable cutover markers when
            # both stations remember one; a contradiction stays undecided.
            markers = []
            for name in ('source', 'target'):
                try:
                    marker = self._node_route_marker(name, channel)
                except Rejected:
                    marker = None
                if marker is not None:
                    markers.append(marker)
            if markers and any(marker != inferred for marker in markers):
                return None
            return inferred
        # Degraded recovery: the durable cutover markers settle ownership while
        # the other station is silent.  A reachable station that remembers
        # itself as the owner is serviceable.  A reachable source with no
        # target-marker history still holding the channel is authoritative for
        # a channel that never migrated; anything else stays undecided (null)
        # and its traffic returns 503, even when the healthy station keeps a
        # full old copy of the data.
        saw_target_marker = False
        for name in ('source', 'target'):
            if not reachable[name]:
                continue
            try:
                marker = self._node_route_marker(name, channel)
            except Rejected:
                return None
            if marker == name:
                return name
            if marker == 'target':
                saw_target_marker = True
        if reachable['source'] and not reachable['target'] and not saw_target_marker:
            try:
                if self._node_snapshot('source', channel):
                    return 'source'
            except Rejected:
                return None
        return None

    def _collect_pair_evidence(self, reachable):
        """Gather ``{batch: {channel: leg}}`` from every reachable station."""
        evidence = {}
        for name in ('source', 'target'):
            if not reachable[name]:
                continue
            records = call(self.endpoints[name], 'GET', '/pair-records',
                           timeout=RECOVER_PROBE_TIMEOUT)
            if not isinstance(records, dict):
                continue
            for batch, legs in records.items():
                if not isinstance(legs, dict):
                    continue
                for channel, leg in legs.items():
                    if (channel not in CHANNELS or not isinstance(leg, dict)
                            or not isinstance(leg.get('event'), str)
                            or not EVENT.fullmatch(leg['event'])
                            or type(leg.get('value')) is not int):
                        continue
                    evidence.setdefault(batch, {})[channel] = leg
        return evidence

    def _rollback_recovered_batch(self, batch, doc):
        """Undo a half-committed batch on every station that holds a leg.

        Scoped by the batch marker, so a pre-existing same-value sample (whose
        event row carries no marker from this batch) is never deleted.
        """
        for channel in CHANNELS:
            spec = doc.get(channel) if isinstance(doc, dict) else None
            if not isinstance(spec, dict) or len(spec) != 1:
                continue
            event = next(iter(spec))
            for name in ('source', 'target'):
                try:
                    call(self.endpoints[name], 'POST', f'/pair/rollback/{batch}',
                         {'legs': [{'channel': channel, 'id': event}]},
                         timeout=PAIR_ROLLBACK_TIMEOUT)
                except Rejected:
                    pass

    def _recover_pairs(self, reachable):
        """Rebuild committed pairs and erase one-leg leftovers.

        Both stations must answer: a two-leg batch cannot be distinguished from
        a half-written one while a station is silent, so pair work waits.
        """
        if not all(reachable.values()):
            return
        evidence = self._collect_pair_evidence(reachable)
        with database(self.path) as conn:
            existing = dict(conn.execute('SELECT batch, doc FROM pairs').fetchall())
        inserts = []
        for batch, legs in evidence.items():
            if not EVENT.fullmatch(batch):
                continue
            if set(legs) == set(CHANNELS):
                docs = {legs[channel].get('doc') for channel in CHANNELS}
                if len(docs) != 1:
                    continue
                try:
                    doc = json.loads(next(iter(docs)))
                    parse_pair_batch(batch, doc)
                except (ValueError, TypeError, Rejected):
                    continue
                consistent = all(
                    doc[channel] == {legs[channel]['event']: legs[channel]['value']}
                    for channel in CHANNELS)
                if consistent and batch not in existing:
                    inserts.append((batch, pair_canonical(doc)))
                elif batch in existing and existing[batch] != pair_canonical(doc):
                    raise Rejected(409, 'pair batch content conflict')
            elif len(legs) == 1:
                # Only one station ever durably accepted this batch: it never
                # committed.  Rebuild its intended document solely to scope the
                # rollback; nothing about it enters the committed table.
                leg = next(iter(legs.values()))
                channel = leg['channel']
                try:
                    doc = json.loads(leg.get('doc'))
                except (ValueError, TypeError):
                    doc = None
                if isinstance(doc, dict) and set(doc) == set(CHANNELS):
                    self._rollback_recovered_batch(batch, doc)
        if inserts:
            with database(self.path, write=True) as conn:
                count = conn.execute('SELECT COUNT(*) FROM pairs').fetchone()[0]
                for batch, canonical in inserts:
                    if count >= BATCH_LIMIT:
                        break
                    conn.execute(
                        'INSERT INTO pairs(batch,doc,created,committed) VALUES(?,?,?,?) '
                        'ON CONFLICT(batch) DO NOTHING',
                        (batch, canonical, time.time(), time.time()))
                    count += 1
                conn.execute('DELETE FROM pair_jobs')

    def recover(self):
        """Rebuild routing state onto a replacement routing disk.

        Idempotent and repeatable: every station write is an upsert and every
        routing-table row is reconciled rather than blindly replaced.  Works
        with one station unreachable, reporting ``null`` for any channel whose
        authoritative owner cannot be confirmed from the remaining evidence.
        """
        if not self._recover_lock.acquire(timeout=RECOVER_LOCK_TIMEOUT):
            raise Rejected(503, 'recovery already in progress')
        try:
            reachable = self._probe_nodes()
            owners = {}
            for channel in CHANNELS:
                owners[channel] = self._decide_channel(channel, reachable)
            with database(self.path, write=True) as conn:
                for channel, owner in owners.items():
                    stored = owner if owner is not None else UNKNOWN_OWNER
                    conn.execute(
                        'INSERT INTO route(channel,owner) VALUES(?,?) '
                        'ON CONFLICT(channel) DO UPDATE SET owner=excluded.owner',
                        (channel, stored))
            # Durable markers are only refreshed while both stations answer;
            # the existing evidence on a silent station must not be overwritten.
            if all(reachable.values()):
                for channel, owner in owners.items():
                    if owner is not None:
                        try:
                            self._write_route_state(channel, owner)
                        except Rejected:
                            pass
                self._recover_pairs(reachable)
            self._set_meta('enrolled', '1')
            return owners
        finally:
            self._recover_lock.release()

    # ------------------------------------------------------------------ pairs

    def _active_jobs(self, now=None):
        """Return ``(batch, doc)`` for jobs whose lease is still valid."""
        if now is None:
            now = time.monotonic()
        with database(self.path) as conn:
            rows = conn.execute('SELECT batch, doc FROM pair_jobs WHERE deadline > ?', (now,)).fetchall()
        jobs = []
        for batch, doc_text in rows:
            try:
                jobs.append((batch, json.loads(doc_text)))
            except (ValueError, TypeError):
                continue
        return jobs

    def _pending_identity(self, channel, event):
        for _, doc in self._active_jobs():
            spec = doc.get(channel)
            if isinstance(spec, dict) and event in spec:
                return True
        return False

    def _filter_pending(self, channel, view):
        hidden = set()
        for _, doc in self._active_jobs():
            spec = doc.get(channel)
            if isinstance(spec, dict):
                hidden.update(spec.keys())
        return {event: sample for event, sample in view.items() if event not in hidden}

    def _touch_job(self, batch):
        now = time.monotonic()
        with database(self.path, write=True) as conn:
            conn.execute('UPDATE pair_jobs SET deadline=?, updated=? WHERE batch=?',
                         (now + PAIR_JOB_LEASE, now, batch))

    def _delete_job(self, batch):
        with database(self.path, write=True) as conn:
            conn.execute('DELETE FROM pair_jobs WHERE batch=?', (batch,))

    def _rollback_batch(self, batch, doc):
        """Delete batch-provenance rows on every node that could hold a leg.

        The node delete is scoped by the batch marker, so samples that existed
        before the batch (or were confirmed by an independent single write) are
        never removed.  Best effort: the reaper retries while a node is down.
        """
        for channel in CHANNELS:
            spec = doc.get(channel) if isinstance(doc, dict) else None
            if not isinstance(spec, dict) or len(spec) != 1:
                continue
            event = next(iter(spec))
            leg = [{'channel': channel, 'id': event}]
            for endpoint in self.endpoints.values():
                try:
                    call(endpoint, 'POST', f'/pair/rollback/{batch}',
                         {'legs': leg}, timeout=PAIR_ROLLBACK_TIMEOUT)
                except Rejected:
                    pass

    def _reap_once(self):
        now = time.monotonic()
        with database(self.path) as conn:
            rows = conn.execute('SELECT batch, doc FROM pair_jobs WHERE deadline <= ?', (now,)).fetchall()
        for batch, doc_text in rows:
            try:
                doc = json.loads(doc_text)
            except (ValueError, TypeError):
                self._delete_job(batch)
                continue
            # Claim the expired row.  A retry that adopts the batch refreshes
            # the deadline and resets state to 'running', so this claim loses
            # the race and the row is left for the live attempt.
            with database(self.path, write=True) as conn:
                claimed = conn.execute(
                    "UPDATE pair_jobs SET state='reaping', updated=? "
                    'WHERE batch=? AND deadline<=? AND state IN (\'running\',\'reaping\')',
                    (now, batch, now)).rowcount == 1
            if not claimed:
                continue
            # Remove batch-provenance legs left by the dead attempt.  The node
            # deletes are scoped by the batch marker and serialize with leg
            # writes on the per-channel locks.
            self._rollback_batch(batch, doc)
            reachable = True
            with database(self.path) as conn:
                for channel in CHANNELS:
                    spec = doc.get(channel)
                    if not isinstance(spec, dict) or len(spec) != 1:
                        continue
                    event = next(iter(spec))
                    for endpoint in self.endpoints.values():
                        try:
                            call(endpoint, 'GET', f'/channels/{channel}/{event}',
                                 timeout=PAIR_ROLLBACK_TIMEOUT)
                        except Rejected as exc:
                            if exc.status != 404:
                                reachable = False
            if reachable:
                # Only remove the row if this reaper still owns the claim; an
                # adopting retry has flipped state back to 'running'.
                with database(self.path, write=True) as conn:
                    conn.execute("DELETE FROM pair_jobs WHERE batch=? AND state='reaping'",
                                 (batch,))

    def _reap_loop(self):
        while not self._reaper_stop.wait(PAIR_REAP_INTERVAL):
            try:
                self._reap_once()
            except Exception:
                # The reaper must never die on a transient store error.
                pass

    def _owner_endpoint(self, channel, budget=PAIR_OWNER_BUDGET):
        deadline = time.monotonic() + budget
        while True:
            owner, phase = self.routing(channel)
            if owner == 'target':
                return self.endpoints['target']
            if phase != 'switching':
                return self.endpoints['source']
            if time.monotonic() >= deadline:
                raise Rejected(503, 'channel handoff in progress')
            time.sleep(POLL_INTERVAL)

    def _pair_node_call(self, endpoint, method, path, data=None, batch=None,
                        budget=PAIR_READ_BUDGET, lease_batch=None, doc=None):
        """Call a node leg, retrying retryable availability/fence failures."""
        deadline = time.monotonic() + budget
        headers = {'X-Pair-Batch': batch} if batch else None
        if headers is not None and doc is not None:
            headers['X-Pair-Doc'] = doc
        last = None
        while True:
            if lease_batch is not None:
                self._touch_job(lease_batch)
            try:
                return call(endpoint, method, path, data,
                            timeout=PAIR_CALL_TIMEOUT, headers=headers)
            except Rejected as exc:
                last = exc
                if exc.status not in (503, FENCE_STATUS):
                    raise
            if time.monotonic() >= deadline:
                raise Rejected(503, 'pair node temporarily unavailable') from last
            time.sleep(POLL_INTERVAL)

    def _run_pair_saga(self, batch, doc):
        canonical = pair_canonical(doc)
        plan = [(channel, next(iter(doc[channel])), doc[channel][next(iter(doc[channel]))])
                for channel in CHANNELS]
        # Phase 1: read-only conflict/capacity validation of both legs against
        # the owners currently committed in the shared route table.  Nothing is
        # written until both legs are known to be compatible.
        preexisting = set()
        for channel, event, sample in plan:
            endpoint = self._owner_endpoint(channel)
            self._touch_job(batch)
            try:
                current = self._pair_node_call(
                    endpoint, 'GET', f'/channels/{channel}/{event}',
                    budget=PAIR_READ_BUDGET, lease_batch=batch)
            except Rejected as exc:
                if exc.status != 404:
                    raise
                current = None
            if current is not None:
                if current != sample:
                    raise Rejected(409, 'event identity conflict')
                preexisting.add((channel, event))
                continue
            snapshot = self._pair_node_call(
                endpoint, 'GET', f'/channels/{channel}',
                budget=PAIR_READ_BUDGET, lease_batch=batch)
            if event not in snapshot and len(snapshot) >= MAX_EVENTS:
                raise Rejected(507, 'channel capacity reached')
        # Phase 2: durably write each new leg through the ordinary event path.
        # Order north first so the station whose owner is the stalled target in
        # the acceptance scenario parks before the healthy south leg is sent.
        # Every leg (including one that joins a pre-existing same-value event)
        # carries its pair evidence so recovery can prove a two-leg commit.
        for channel, event, sample in plan:
            if (channel, event) in preexisting:
                endpoint = self._owner_endpoint(channel)
                self._touch_job(batch)
                self._pair_node_call(
                    endpoint, 'PUT', f'/channels/{channel}/{event}', sample,
                    batch=batch, budget=PAIR_WRITE_BUDGET,
                    lease_batch=batch, doc=canonical)
                continue
            endpoint = self._owner_endpoint(channel)
            self._touch_job(batch)
            self._pair_node_call(
                endpoint, 'PUT', f'/channels/{channel}/{event}', sample,
                batch=batch, budget=PAIR_WRITE_BUDGET,
                lease_batch=batch, doc=canonical)

    def put_pair(self, batch, data):
        doc = parse_pair_batch(batch, data)
        canonical = pair_canonical(doc)
        with database(self.path) as conn:
            row = conn.execute('SELECT doc FROM pairs WHERE batch=?', (batch,)).fetchone()
            batch_count = conn.execute('SELECT COUNT(*) FROM pairs').fetchone()[0]
        if row is not None:
            if json.loads(row[0]) == doc:
                return doc
            raise Rejected(409, 'pair batch content conflict')
        if batch_count >= BATCH_LIMIT:
            raise Rejected(507, 'pair batch limit reached')
        now = time.monotonic()
        with database(self.path, write=True) as conn:
            conn.execute('INSERT INTO pair_jobs(batch,doc,legs,state,deadline,updated) '
                         'VALUES (?,?,?, \'running\',?,?) '
                         'ON CONFLICT(batch) DO UPDATE SET doc=excluded.doc, '
                         'legs=\'[]\', state=\'running\', deadline=excluded.deadline, '
                         'updated=excluded.updated',
                         (batch, canonical, '[]', now + PAIR_JOB_LEASE, now))
        try:
            self._run_pair_saga(batch, doc)
        except Rejected as exc:
            if exc.status == 503:
                # Unknown/outage result: keep the lease-backed job so the batch
                # is queryable-as-pending and a retry can resume the saga.
                self._touch_job(batch)
                raise
            # A semantic rejection (conflict/capacity) must leave no batch-owned
            # sample or reservation behind, including a leg an earlier attempt
            # managed to commit with the batch marker.
            self._rollback_batch(batch, doc)
            self._delete_job(batch)
            raise
        # Phase 3: publish the committed batch and release the job in one txn.
        try:
            with database(self.path, write=True) as conn:
                existing = conn.execute('SELECT doc FROM pairs WHERE batch=?', (batch,)).fetchone()
                if existing is None:
                    if conn.execute('SELECT COUNT(*) FROM pairs').fetchone()[0] >= BATCH_LIMIT:
                        raise Rejected(507, 'pair batch limit reached')
                    conn.execute('INSERT INTO pairs(batch,doc,created,committed) VALUES (?,?,?,?)',
                                 (batch, canonical, time.time(), time.time()))
                elif json.loads(existing[0]) != doc:
                    raise Rejected(409, 'pair batch content conflict')
                conn.execute('DELETE FROM pair_jobs WHERE batch=?', (batch,))
        except Rejected:
            self._rollback_batch(batch, doc)
            self._delete_job(batch)
            raise
        except sqlite3.Error as exc:
            raise Rejected(503, 'routing store unavailable') from exc
        return doc

    def get_pair(self, batch):
        if not EVENT.fullmatch(batch):
            raise Rejected(404, 'invalid batch identifier')
        with database(self.path) as conn:
            row = conn.execute('SELECT doc FROM pairs WHERE batch=?', (batch,)).fetchone()
        if row is None:
            raise Rejected(404, 'pair batch missing')
        return json.loads(row[0])

    def dispatch_pair(self, method, path, data):
        batch = path[len('/pairs/'):]
        if '?' in batch:
            batch = batch.split('?', 1)[0]
        if method == 'PUT':
            return self.put_pair(batch, data)
        if method == 'GET':
            return self.get_pair(batch)
        raise Rejected(405, 'method unsupported')

    # ------------------------------------------------------------- intake

    def dispatch_intake(self, method, path, data):
        """Route ``/intake/<ticket>`` and ``/intake/<ticket>/retire``.

        Success answers are ``(http_status, body)`` tuples so the handler can
        emit 202 for a pending receipt and 200 for every fixed terminal state.
        """
        rest = path[len('/intake/'):]
        if not rest:
            raise Rejected(404, 'unknown intake endpoint')
        parts = rest.split('/')
        if len(parts) == 1:
            ticket = parts[0]
            if method == 'PUT':
                return self.put_intake(ticket, data)
            if method == 'GET':
                return self.get_intake(ticket)
            raise Rejected(405, 'method unsupported')
        if len(parts) == 2 and parts[1] == 'retire':
            ticket = parts[0]
            if method == 'POST':
                return self.retire_intake(ticket)
            raise Rejected(405, 'method unsupported')
        raise Rejected(404, 'unknown intake endpoint')

    @staticmethod
    def _parse_intake_body(data):
        if type(data) is not dict:
            raise Rejected(400, 'intake body must be a JSON object')
        channel = data.get('channel')
        event = data.get('event')
        if channel not in CHANNELS:
            raise Rejected(400, 'invalid intake channel')
        if not isinstance(event, str) or not EVENT.fullmatch(event):
            raise Rejected(400, 'invalid intake event identifier')
        sample = value(data.get('value'))
        canonical = pair_canonical(
            {'channel': channel, 'event': event, 'value': sample})
        return channel, event, sample, canonical

    def _intake_row(self, ticket):
        with database(self.path) as conn:
            return conn.execute(
                'SELECT channel, event, value, canonical, state, status '
                'FROM intake_tickets WHERE ticket=?', (ticket,)).fetchone()

    def put_intake(self, ticket, data):
        if not isinstance(ticket, str) or not EVENT.fullmatch(ticket):
            raise Rejected(400, 'invalid intake ticket identifier')
        channel, event, sample, canonical = self._parse_intake_body(data)
        row = self._intake_row(ticket)
        if row is not None:
            # Same id retries never append another delivery: the persisted
            # content decides idempotency and the persisted state/code is
            # returned verbatim (202 pending, 200 terminal).
            if row[3] != canonical:
                raise Rejected(409, 'intake ticket content conflict')
            return row[5], {'state': row[4]}
        now = time.time()
        try:
            with database(self.path, write=True) as conn:
                # The limit counts every retained row: pending plus all four
                # terminal states.  Retire deletes rows, so freed slots are
                # immediately reusable for new ids.
                count = conn.execute(
                    'SELECT COUNT(*) FROM intake_tickets').fetchone()[0]
                if count >= INTAKE_LIMIT:
                    raise Rejected(507, 'intake ticket limit reached')
                conn.execute(
                    'INSERT INTO intake_tickets(ticket,channel,event,value,'
                    'canonical,state,status,created,updated) '
                    "VALUES (?,?,?,?,?,'pending',202,?,?)",
                    (ticket, channel, event, sample, canonical, now, now))
        except sqlite3.IntegrityError:
            # A concurrent insert of the same ticket won the unique index on
            # another gateway/request; answer from the committed row.
            row = self._intake_row(ticket)
            if row is None:
                raise Rejected(503, 'intake routing store unavailable')
            if row[3] != canonical:
                raise Rejected(409, 'intake ticket content conflict')
            return row[5], {'state': row[4]}
        return 202, {'state': 'pending'}

    def get_intake(self, ticket):
        if not isinstance(ticket, str) or not EVENT.fullmatch(ticket):
            raise Rejected(404, 'intake ticket missing')
        row = self._intake_row(ticket)
        if row is None:
            raise Rejected(404, 'intake ticket missing')
        return row[5], {'state': row[4]}

    def retire_intake(self, ticket):
        if not isinstance(ticket, str) or not EVENT.fullmatch(ticket):
            raise Rejected(404, 'intake ticket missing')
        with database(self.path, write=True) as conn:
            row = conn.execute(
                'SELECT state FROM intake_tickets WHERE ticket=?',
                (ticket,)).fetchone()
            if row is None:
                raise Rejected(404, 'intake ticket missing')
            if row[0] == 'pending':
                raise Rejected(409, 'intake ticket is still pending')
            conn.execute('DELETE FROM intake_tickets WHERE ticket=?', (ticket,))
        return 200, {}

    # ----------------------------------------------------- intake delivery

    def _intake_loop(self):
        # Scan immediately on start so a reopened gateway resumes queued
        # receipts without waiting out the poll interval.
        while not self._intake_stop.is_set():
            try:
                self._intake_scan()
            except Exception:
                # The dispatcher must never die on a transient store error.
                pass
            self._intake_stop.wait(INTAKE_SCAN_INTERVAL)

    def _intake_scan(self):
        if self._intake_stop.is_set():
            return
        with database(self.path) as conn:
            rows = conn.execute(
                'SELECT seq, ticket, channel, event, value FROM intake_tickets '
                "WHERE state='pending' ORDER BY seq").fetchall()
            candidates = []
            for seq, ticket, channel, event, sample in rows:
                if ticket in self._intake_active:
                    continue
                # Per-(channel, event) FIFO across both gateways, judged by
                # the durable enqueue seq: a later same-key receipt cannot be
                # dispatched while an earlier one is still unresolved, so it
                # can never preempt the event identity.
                earlier = conn.execute(
                    'SELECT COUNT(*) FROM intake_tickets '
                    'WHERE channel=? AND event=? AND seq<? AND state=\'pending\'',
                    (channel, event, seq)).fetchone()[0]
                if earlier:
                    continue
                candidates.append((ticket, channel, event, sample))
        for ticket, channel, event, sample in candidates:
            if self._intake_stop.is_set() or ticket in self._intake_active:
                continue
            self._intake_active.add(ticket)
            thread = Thread(
                target=self._run_intake,
                args=(ticket, channel, event, sample),
                name=f'intake-{ticket[:24]}', daemon=True)
            with self._intake_threads_lock:
                self._intake_threads.add(thread)
            thread.start()

    def _run_intake(self, ticket, channel, event, value):
        try:
            backoff = INTAKE_BACKOFF_START
            while not self._intake_stop.is_set():
                try:
                    outcome = self._intake_attempt(
                        ticket, channel, event, value)
                except Exception:
                    outcome = None
                if outcome in INTAKE_TERMINAL_STATES:
                    self._intake_set_terminal(ticket, outcome)
                    return
                self._intake_stop.wait(backoff)
                backoff = min(backoff * 2, INTAKE_BACKOFF_MAX)
        finally:
            self._intake_active.discard(ticket)
            with self._intake_threads_lock:
                self._intake_threads.discard(current_thread())

    def _intake_set_terminal(self, ticket, state):
        # CAS on pending: two gateways may drive the same receipt, but only
        # the pending->terminal transition is ever recorded and the state is
        # fixed once queryable.
        with database(self.path, write=True) as conn:
            conn.execute(
                'UPDATE intake_tickets SET state=?, status=200, updated=? '
                "WHERE ticket=? AND state='pending'",
                (state, time.time(), ticket))

    def _intake_endpoint(self, channel):
        """Current authoritative station endpoint, riding out a switch."""
        deadline = time.monotonic() + INTAKE_OWNER_BUDGET
        while True:
            owner, phase = self.routing(channel)
            if owner in self.endpoints and phase != 'switching':
                return self.endpoints[owner]
            if time.monotonic() >= deadline:
                raise Rejected(503, 'intake channel owner unavailable')
            time.sleep(POLL_INTERVAL)

    def _intake_get_value(self, endpoint, channel, event):
        try:
            return call(endpoint, 'GET', f'/channels/{channel}/{event}',
                        timeout=INTAKE_READ_TIMEOUT)
        except Rejected as exc:
            if exc.status == 404:
                return None
            raise

    def _intake_get_record(self, endpoint, ticket):
        try:
            return call(endpoint, 'GET', f'/intake-records/{ticket}',
                        timeout=INTAKE_READ_TIMEOUT)
        except Rejected as exc:
            if exc.status == 404:
                return None
            raise

    def _intake_find_record(self, ticket, endpoint):
        """Return this ticket's durable creating-write evidence on the current
        authoritative station, or ``None`` when it has no such row.

        Only the channel's committed owner is consulted: a ticket always
        delivers to that owner, and probing the other (possibly silent)
        station would let a stalled channel delay healthy channels' tickets.
        A lost-answer retry against the same owner finds the atomic evidence.
        """
        return self._intake_get_record(endpoint, ticket)

    def _intake_attempt(self, ticket, channel, event, value):
        endpoint = self._intake_endpoint(channel)
        # 1. Unknown-answer reconciliation.  If the marked delivery's creating
        #    insert (and its intake_records row) already committed, the receipt
        #    is ``stored`` even when the gateway never received the ack or the
        #    gateways were restarted.  A transport failure here raises and the
        #    worker retries.
        record = self._intake_find_record(ticket, endpoint)
        if record is not None:
            current = self._intake_get_value(endpoint, channel, event)
            if current == value:
                return 'stored'
            if current is not None:
                return 'conflict'
        # 2. Classify against the current authoritative station before writing.
        #    A same-value row that predates this delivery is ``duplicate``; a
        #    different value is the station rejection ``conflict``.  Two
        #    gateways may drive the same ticket concurrently, so a same-value
        #    read is re-checked against this ticket's creating evidence: if a
        #    concurrent driver's marked insert just committed it, the ticket
        #    is still ``stored``, never ``duplicate``.
        current = self._intake_get_value(endpoint, channel, event)
        if current is not None:
            if current == value:
                if self._intake_find_record(ticket, endpoint) is not None:
                    return 'stored'
                return 'duplicate'
            return 'conflict'
        # 3. Deliver through the ordinary single-event path (routing, fence,
        #    pair-contention and reachability rules all apply) carrying the
        #    ticket provenance header.  The station atomically records
        #    intake_records only for the creating insert.
        try:
            self.dispatch('PUT', f'/channels/{channel}/{event}', value,
                          write_timeout=INTAKE_CALL_TIMEOUT,
                          headers={'X-Intake-Ticket': ticket})
        except Rejected as exc:
            if exc.status == 409:
                return 'conflict'
            if exc.status == 507:
                return 'full'
            # 503/423, transport timeouts and outages stay pending; the next
            # attempt's record reconciliation settles a committed-but-unknown
            # write as stored rather than re-classifying it as duplicate.
            return None
        # 4. The write answered.  Evidence proves this ticket created the row;
        #    without it the PUT joined a same-value row that won the race.
        record = self._intake_find_record(ticket, endpoint)
        if record is not None:
            return 'stored'
        current = self._intake_get_value(endpoint, channel, event)
        if current == value:
            return 'duplicate'
        if current is not None:
            return 'conflict'
        return None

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

    def _committed_batches(self):
        with database(self.path) as conn:
            return {row[0] for row in conn.execute('SELECT batch FROM pairs')}

    def _uncommitted_markers(self, channel, owner):
        """Batch markers on the owner that belong to no committed batch.

        After a routing-disk rebuild these are exactly the half-written pair
        legs awaiting (or surviving) rollback; their events must stay hidden
        and must not occupy readable capacity until the batch is settled.
        """
        marked = call(self.endpoints[owner], 'GET', '/marked-events',
                      timeout=EVENT_TIMEOUT).get(channel, {})
        committed = self._committed_batches()
        return {event for event, batch in marked.items() if batch not in committed}

    def _gate_serving(self, method, path):
        """Apply enrollment and degraded-mode channel availability rules."""
        if not self.enrolled():
            raise Rejected(503, 'routing database recovering; call POST /recover')
        if path.startswith('/pairs/') or path.startswith('/move/'):
            if self._degraded():
                raise Rejected(503, 'paired writes and migrations need both stations')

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

    def dispatch(self, method, path, data, write_timeout=EVENT_TIMEOUT,
                 headers=None):
        path = path.split('?', 1)[0]
        if path == '/recover' and method == 'POST':
            return self.recover()
        self._gate_serving(method, path)
        if path.startswith('/intake/'):
            return self.dispatch_intake(method, path, data)
        if path.startswith('/pairs/'):
            return self.dispatch_pair(method, path, data)
        if path.startswith('/move/') and method == 'POST':
            channel = path.removeprefix('/move/')
            if channel not in CHANNELS:
                raise Rejected(404, 'unknown channel')
            return self.move(channel)
        channel, event = event_path(path)
        if method not in ('GET', 'PUT') or method == 'PUT' and event is None:
            raise Rejected(405, 'method unsupported')
        owner, phase = self.routing(channel)
        if owner == UNKNOWN_OWNER or not self._node_reachable(owner):
            # The authoritative owner cannot currently be served; even a full
            # old copy on the healthy station must not answer for the channel.
            raise Rejected(503, 'channel owner temporarily unavailable')
        if method == 'GET':
            if event is not None:
                # A sample owned by an unresolved pair batch stays invisible
                # through the gateway until the batch commits.
                if self._pending_identity(channel, event):
                    raise Rejected(404, 'event missing')
                if event in self._uncommitted_markers(channel, owner):
                    raise Rejected(404, 'event missing')
                result = call(self.endpoints[owner], method, path, data, EVENT_TIMEOUT)
                return {'owner': owner, 'result': result}
            view = call(self.endpoints[owner], method, path, data, EVENT_TIMEOUT)
            view = self._filter_pending(channel, view)
            hidden = self._uncommitted_markers(channel, owner)
            return {'owner': owner,
                    'result': {key: sample for key, sample in view.items()
                               if key not in hidden}}
        # A single write colliding with an unresolved pair identity may be
        # told to retry; otherwise it races the saga at the node and the node's
        # own identity/capacity rules decide the outcome.
        if event is not None and self._pending_identity(channel, event):
            raise Rejected(503, 'pair batch pending, retry the single write')
        if event is not None and event in self._uncommitted_markers(channel, owner):
            raise Rejected(503, 'unresolved pair leg, retry once recovery settles')
        deadline = time.monotonic() + HANDOFF_WAIT
        while True:
            owner, phase = self.routing(channel)
            if owner == UNKNOWN_OWNER or not self._node_reachable(owner):
                raise Rejected(503, 'channel owner temporarily unavailable')
            if owner == 'target':
                result = call(self.endpoints['target'], method, path, data,
                              write_timeout, headers=headers)
                return {'owner': 'target', 'result': result}
            if phase == 'switching':
                self.wait_handoff(channel, deadline)
                continue
            try:
                result = call(self.endpoints['source'], method, path, data,
                              write_timeout, headers=headers)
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
                # Persist the cutover decision on both station disks before the
                # routing transaction.  These markers are the evidence a
                # replacement routing disk uses to rebuild authority after the
                # shared routing database is permanently lost.
                self._write_route_state(channel, 'target')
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

    # ---------------------------------------------------------------- replay

    def replay(self, raw):
        """Apply a framed recorder packet and return ``{'frames': [status]}``.

        The returned list has one entry per packet segment in original
        position order.  Bad segments are already ``400``; every valid frame
        is routed through the ordinary per-channel write path to its current
        authoritative owner, so identity, capacity, visibility, fence and
        pair-contention rules all apply unchanged.

        Scheduling keeps the per-channel occurrence order observable: a
        channel whose sequence has repeated identities or could hit the
        capacity ceiling is replayed as one ordered chain; a channel whose
        frames are distinct and fit is fanned out with bounded concurrency
        (observationally identical to ordered reports for independent ids).
        The two channels run as concurrent lanes, so a stalled north owner
        never delays the healthy south backfill.
        """
        items = parse_replay_packet(raw)
        results = [400 if item is None else None for item in items]
        groups = {}
        for index, item in enumerate(items):
            if item is not None:
                groups.setdefault(item.channel, []).append((index, item))
        deadline = time.monotonic() + REPLAY_BUDGET
        if groups:
            with ThreadPoolExecutor(max_workers=len(groups)) as outer:
                lanes = [outer.submit(self._replay_channel_lane, channel, seq,
                                      results, deadline)
                         for channel, seq in groups.items()]
                for lane in lanes:
                    lane.result()
        for index, status in enumerate(results):
            if status is None:
                results[index] = 503
        return {'frames': results}

    def _replay_channel_lane(self, channel, seq, results, deadline):
        if self._replay_channel_ordered(channel, seq):
            # Strict occurrence order: each frame fully settles before the
            # next is attempted, exactly matching sequential single PUTs.
            for index, frame in seq:
                results[index] = self._replay_one_frame(frame, deadline)
            return
        # Independent new identities with room for all of them: bounded
        # concurrency preserves every per-frame outcome and the final store
        # while hiding a slow station round trip behind parallel calls.
        workers = min(REPLAY_CHANNEL_WORKERS, len(seq))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(self._replay_one_frame, frame, deadline): index
                       for index, frame in seq}
            for future in as_completed(futures):
                results[futures[future]] = future.result()

    def _replay_channel_ordered(self, channel, seq):
        """Whether this channel's packet sequence must be applied in order."""
        try:
            ids = [frame.event for _, frame in seq]
            if len(set(ids)) != len(ids):
                # Repeated ids carry conflict/idempotency ordering (the
                # quota-owner chain in the acceptance uses this).
                return True
            owner, _phase = self.routing(channel)
            if owner == UNKNOWN_OWNER:
                return True
            # Distinct ids can still be order-dependent when the channel is
            # nearly full: the first frames win the last slots.  Ask the
            # owner directly (classification only; the real writes still go
            # through the full gateway path).
            snapshot = call(self.endpoints[owner], 'GET',
                            f'/channels/{channel}',
                            timeout=REPLAY_CLASSIFY_TIMEOUT)
            if not isinstance(snapshot, dict):
                return True
            return len(seq) > MAX_EVENTS - len(snapshot)
        except Exception:
            # Anything unreadable or unexpected keeps the safe ordered path,
            # which also retries a temporarily unavailable owner.
            return True

    def _replay_one_frame(self, frame, deadline):
        """Replay one valid frame, retrying retryable station unavailability."""
        channel, event, sample = frame.channel, frame.event, frame.value
        try:
            contended = self._pending_identity(channel, event)
        except sqlite3.Error:
            contended = False
        if contended:
            # Same rule as an ordinary single PUT racing an unresolved pair:
            # retryable 503 and no sample written.
            return 503
        last_status = 503
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return last_status
            try:
                # Bound the upstream call by both the normal replay call
                # budget and the time left before the answer deadline, so an
                # in-flight call cannot push the response past the client's
                # six-second collection window.
                attempt_timeout = min(REPLAY_CALL_TIMEOUT, max(0.05, remaining))
                self.dispatch('PUT', f'/channels/{channel}/{event}', sample,
                              write_timeout=attempt_timeout)
                return 200
            except Rejected as exc:
                last_status = exc.status
                if exc.status in (400, 404, 405, 409, 507):
                    # Terminal identity/capacity/validation outcomes.
                    return exc.status
                if exc.status == 503:
                    message = str(exc)
                    if ('pair' in message or 'pending' in message
                            or 'unresolved' in message):
                        # Pair contention / unresolved marker is a stable
                        # per-frame rejection for this packet attempt.
                        return 503
                    # Owner unavailable, handoff wait or a transport failure:
                    # retry until the shared replay budget expires.
            except (OSError, sqlite3.Error):
                last_status = 503
            time.sleep(POLL_INTERVAL)


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(10)
        super().setup()

    def exchange(self):
        request_context.pair_batch = self.headers.get('X-Pair-Batch')
        request_context.pair_doc = self.headers.get('X-Pair-Doc')
        request_context.intake_ticket = self.headers.get('X-Intake-Ticket')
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
            path = self.path.split('?', 1)[0]
            replay_app = getattr(self.server.app, 'replay', None)
            status = 200
            if path == '/replay' and callable(replay_app):
                # Binary framed packet is gateway-only; the body is opaque
                # octet stream, not JSON, and Router.replay owns the mapping.
                if self.command != 'POST':
                    raise Rejected(405, 'method unsupported')
                result = replay_app(data)
            else:
                reply = self.server.app.dispatch(
                    self.command, path, json.loads(data) if size else None)
                # Intake handlers answer with an explicit HTTP status
                # (202 pending vs 200 terminal); every other dispatch returns
                # a plain JSON body and keeps the default 200.
                if (isinstance(reply, tuple) and len(reply) == 2
                        and isinstance(reply[0], int)):
                    status, result = reply
                else:
                    status, result = 200, reply
        except Rejected as exc:
            status, result = exc.status, {'error': str(exc)}
        except (ValueError, RecursionError):
            status, result = 400, {'error': 'invalid JSON'}
        except (OSError, sqlite3.Error):
            status, result = 503, {'error': 'store temporarily unavailable'}
        finally:
            request_context.pair_batch = None
            request_context.pair_doc = None
            request_context.intake_ticket = None
        raw = json.dumps(result).encode('utf-8')
        try:
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except OSError:
            pass

    do_GET = do_PUT = do_POST = do_DELETE = do_PATCH = exchange

    def log_message(self, *_):
        pass


class GatewayServer(ThreadingHTTPServer):
    """Threading server that stops app background workers on shutdown."""

    daemon_threads = True
    # A restarted station or reopened gateway must be able to rebind its
    # loopback port immediately instead of waiting out TIME_WAIT.
    allow_reuse_address = True

    def shutdown(self):
        app = getattr(self, 'app', None)
        close = getattr(app, 'close', None)
        if callable(close):
            try:
                close()
            except Exception:
                pass
        super().shutdown()


def server(app, host='127.0.0.1', port=0):
    listener = GatewayServer((host, port), Handler)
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
