"""Acceptance and protocol tests for ``POST /replay`` two-station backfill.

Covers the binary framing/escaping/CRC rules, fatal packet-level 400s,
per-frame status mapping and in-channel ordering, pair-contention 503, and
the full timed acceptance scenario from the task: north migrated to target
with one event slot left, a stalled target, a bad-CRC north frame, two new
north ids plus differing/same replays of the first, a south frame contending
with an unresolved pair and 36 distinct slow south samples that another
gateway must read inside two seconds while target is still silent.
"""
import json
import sqlite3
import struct
import time
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from unittest import mock

import channels
from channels import (
    MAX_EVENTS,
    Node,
    Router,
    build_replay_packet,
    encode_replay_frame,
    escape_replay_segment,
    parse_replay_packet,
    request,
    server,
)
from replay import Frame, build_packet, send_replay


@contextmanager
def running(app):
    listener = server(app)
    thread = Thread(target=listener.serve_forever,
                    kwargs={'poll_interval': 0.02}, daemon=True)
    thread.start()
    try:
        yield f'127.0.0.1:{listener.server_port}'
    finally:
        listener.shutdown()
        listener.server_close()
        thread.join(timeout=3)


def post_raw(endpoint, packet, timeout=8.0, path='/replay'):
    conn = HTTPConnection(endpoint, timeout=timeout)
    try:
        conn.request('POST', path, body=bytes(packet), headers={
            'Content-Type': 'application/octet-stream'})
        response = conn.getresponse()
        raw = response.read()
        try:
            body = json.loads(raw.decode('utf-8'))
        except (UnicodeDecodeError, json.JSONDecodeError):
            body = raw
        return response.status, body
    finally:
        conn.close()


def raw_frame(channel_byte, event=b'', value=0, crc=None, bad_length=False):
    """Craft a frame payload with full control (used for malformed content)."""
    ident = event if isinstance(event, bytes) else event.encode('ascii')
    id_len = len(ident)
    body = bytes((channel_byte, id_len)) + ident + struct.pack('>i', value)
    if bad_length:
        body = body[:-2]
    if crc is None:
        import zlib
        crc = zlib.crc32(body) & 0xFFFFFFFF
    return body + struct.pack('>I', crc)


def sealed(payload):
    """Wrap an already-encoded frame payload as one properly escaped segment."""
    return b'\x7e' + escape_replay_segment(payload) + b'\x7e'


class SlowSource(Node):
    """Source station whose every channel business round trip costs ~70ms."""

    def __init__(self, path, delay=0.07):
        super().__init__(path)
        self.delay = delay

    def dispatch(self, method, path, data):
        if path.startswith('/channels/') or path == '/marked-events':
            time.sleep(self.delay)
        return super().dispatch(method, path, data)


class StallTarget(Node):
    """Target station that holds every request while the gate is closed."""

    def __init__(self, path):
        super().__init__(path)
        self.gate = Event()
        self.gate.set()
        self.business_entered = Event()

    def arm(self):
        self.business_entered.clear()
        self.gate.clear()

    def resume(self):
        self.gate.set()

    def dispatch(self, method, path, data):
        if not self.gate.is_set():
            if path.startswith('/channels/'):
                self.business_entered.set()
            self.gate.wait()
        return super().dispatch(method, path, data)


class ReplayProtocolTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_ep = self.enterContext(
            running(Node(self.root / 'source.sqlite')))
        self.target_ep = self.enterContext(
            running(Node(self.root / 'target.sqlite')))
        self.routes = self.root / 'routes.sqlite'
        self.gw = self.enterContext(running(
            Router(self.source_ep, self.target_ep, self.routes)))

    # ------------------------------------------------------------- codec

    def test_codec_roundtrip_escapes_bytes_like_flags(self):
        # The sample value and/or CRC can contain 7e/7d; escaping must make
        # the wire segment unambiguous and decode back exactly.
        packet = build_replay_packet([
            (1, 'special', 0x7E7D0001),
            (0, 'negative', -17),
        ])
        items = parse_replay_packet(packet)
        self.assertEqual([f.channel for f in items], ['south', 'north'])
        self.assertEqual(items[0].value, 0x7E7D0001)
        self.assertEqual(items[1].value, -17)
        status, body = post_raw(self.gw, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [200, 200])
        self.assertEqual(request(self.source_ep, 'GET',
                                 '/channels/south/special')[1], 0x7E7D0001)
        self.assertEqual(request(self.gw, 'GET',
                                 '/channels/north/negative')[1]['result'], -17)

    def test_builder_enforces_protocol_limits(self):
        with self.assertRaises(ValueError):
            build_packet([Frame(0, f'id{i}', i) for i in range(65)])

    # ------------------------------------------------- fatal packet errors

    def test_fatal_packets_return_400_and_accept_nothing(self):
        fatal = [
            b'',
            b'not-a-packet-at-all',
            b'\x7e',                       # header only: no frames
            b'\x7e' + b'A' * (16 * 1024 + 1),   # over 16 KiB
            build_replay_packet([(0, f'over{i}', i) for i in range(65)]),
        ]
        for packet in fatal:
            with self.subTest(packet_size=len(packet)):
                status, body = post_raw(self.gw, packet)
                self.assertEqual(status, 400, body)
                self.assertIn('error', body)
        north = request(self.gw, 'GET', '/channels/north')[1]['result']
        south = request(self.gw, 'GET', '/channels/south')[1]['result']
        self.assertEqual(north, {})
        self.assertEqual(south, {})

    def test_get_replay_is_405(self):
        conn = HTTPConnection(self.gw, timeout=5)
        try:
            conn.request('GET', '/replay')
            response = conn.getresponse()
            self.assertEqual(response.status, 405)
            response.read()
        finally:
            conn.close()

    # ------------------------------------------------- per-frame badness

    def test_each_bad_segment_is_one_400_in_position(self):
        cases = {
            'empty segment': b'\x7e\x7e',
            'bad escape pair': b'\x7e\x7d\x00\x7e',
            'dangling escape': b'\x7eABC\x7d',
            'bad channel byte': sealed(raw_frame(2, b'ab', 1, crc=0)),
            'bad crc': build_replay_packet([(0, 'badcrc', 1, True)]),
            'truncated content': sealed(encode_replay_frame(1, 'trunc', 7)[:-3]),
            'trailing unclosed valid-looking segment':
                build_replay_packet([(1, 'tail', 3)])[:-1],
            'non-ascii id': sealed(raw_frame(1, b'\xff\xfe', 1)),
        }
        for name, packet in cases.items():
            with self.subTest(case=name):
                status, body = post_raw(self.gw, packet)
                self.assertEqual(status, 200, (name, status, body))
                self.assertEqual(body['frames'], [400], (name, body))

    def test_bad_frame_does_not_stop_later_valid_frames(self):
        # Header + empty segment (bad) + a properly framed good south frame.
        good = build_replay_packet([(1, 'after-empty', 5)])
        packet = b'\x7e\x7e' + good[1:]
        items = parse_replay_packet(packet)
        self.assertIsNone(items[0])
        self.assertIsNotNone(items[1])
        status, body = post_raw(self.gw, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [400, 200])
        self.assertEqual(request(self.gw, 'GET',
                                 '/channels/south/after-empty')[1]['result'], 5)

        # Bad-CRC north, then a good south, then a bad escape, then good north.
        packet = build_replay_packet([
            (0, 'crc-bad', 1, True),
            (1, 'mid-south', 2),
        ])
        packet += b'\x7d\x00\x7e'  # a standalone bad-escape segment
        packet += build_replay_packet([(0, 'last-north', 3)])[1:]
        status, body = post_raw(self.gw, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [400, 200, 400, 200])
        self.assertEqual(request(self.gw, 'GET',
                                 '/channels/south/mid-south')[1]['result'], 2)
        self.assertEqual(request(self.gw, 'GET',
                                 '/channels/north/last-north')[1]['result'], 3)

    # ------------------------------------------------- status semantics

    def test_identity_conflict_capacity_and_ordering(self):
        request(self.gw, 'PUT', '/channels/south/existing-same', 5)
        request(self.gw, 'PUT', '/channels/south/existing-diff', 8)
        packet = build_replay_packet([
            (1, 'existing-same', 5),     # same value -> 200
            (1, 'existing-diff', 9),     # different value -> 409
            (1, 'ordered-new', 1),       # new -> 200
            (1, 'ordered-new', 2),       # same id, different -> 409
            (1, 'ordered-new', 1),       # same id, same -> 200
        ])
        status, body = post_raw(self.gw, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [200, 409, 200, 409, 200])
        self.assertEqual(request(self.gw, 'GET',
                                 '/channels/south/ordered-new')[1]['result'], 1)
        self.assertEqual(request(self.gw, 'GET',
                                 '/channels/south/existing-diff')[1]['result'], 8)

    def test_distinct_ids_at_capacity_are_ordered_by_packet_position(self):
        # 510 rows already on source: two slots remain.  Three distinct new
        # ids in one packet must fill the first two positions and 507 the
        # third, exactly like sequential reports.
        prefill = {f'cap{i:03d}': i for i in range(MAX_EVENTS - 2)}
        status, result = request(self.source_ep, 'PUT', '/channels/north', prefill)
        self.assertEqual(status, 200, result)
        packet = build_replay_packet([
            (0, 'cap-new-a', 1),
            (0, 'cap-new-b', 2),
            (0, 'cap-new-c', 3),
        ])
        status, body = post_raw(self.gw, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [200, 200, 507])
        view = request(self.source_ep, 'GET', '/channels/north')[1]
        self.assertEqual(view['cap-new-a'], 1)
        self.assertEqual(view['cap-new-b'], 2)
        self.assertNotIn('cap-new-c', view)
        self.assertEqual(len(view), MAX_EVENTS)

    def test_pending_pair_reservation_yields_503_without_write(self):
        # Simulate a lease-backed unresolved pair job in the shared routing DB.
        doc = json.dumps({'north': {'pend-n': 1},
                          'south': {'pend-s': 2}}, separators=(',', ':'))
        now = time.monotonic()
        with sqlite3.connect(self.routes) as conn:
            conn.execute(
                'INSERT INTO pair_jobs(batch,doc,legs,state,deadline,updated) '
                "VALUES ('pend-batch',?,'[]','running',?,?)",
                (doc, now + 30, now))
        packet = build_replay_packet([
            (1, 'pend-s', 2),
            (1, 'unrelated-s', 9),
        ])
        status, body = post_raw(self.gw, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [503, 200])
        self.assertEqual(request(self.source_ep, 'GET',
                                 '/channels/south/pend-s')[0], 404)
        self.assertEqual(request(self.source_ep, 'GET',
                                 '/channels/south/unrelated-s')[1], 9)

    def test_replay_is_served_by_either_gateway_and_visible_everywhere(self):
        gw_b = self.enterContext(running(
            Router(self.source_ep, self.target_ep, self.routes)))
        packet_a = build_replay_packet([(1, 'via-a', 10)])
        self.assertEqual(post_raw(self.gw, packet_a)[1]['frames'], [200])
        packet_b = build_replay_packet([(0, 'via-b', 11)])
        self.assertEqual(post_raw(gw_b, packet_b)[1]['frames'], [200])
        for gateway in (self.gw, gw_b):
            self.assertEqual(
                request(gateway, 'GET', '/channels/south/via-a')[1]['result'], 10)
            self.assertEqual(
                request(gateway, 'GET', '/channels/north/via-b')[1]['result'], 11)


class ReplayAcceptanceScenarioTests(unittest.TestCase):
    """The exact timed acceptance scenario from the task statement."""

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_app = SlowSource(self.root / 'source.sqlite')
        self.source_ep = self.enterContext(running(self.source_app))
        self.target_app = StallTarget(self.root / 'target.sqlite')
        self.target_ep = self.enterContext(running(self.target_app))
        self.routes = self.root / 'routes.sqlite'
        self.gw_a = self.enterContext(running(
            Router(self.source_ep, self.target_ep, self.routes)))
        self.gw_b = self.enterContext(running(
            Router(self.source_ep, self.target_ep, self.routes)))

    def _migrate_north_with_one_slot(self):
        # 511 north events on the source, then cut over to the healthy target,
        # leaving exactly one event slot (512 cap).
        prefill = {f'pre{i}': i for i in range(MAX_EVENTS - 1)}
        status, result = request(self.source_ep, 'PUT', '/channels/north', prefill)
        self.assertEqual(status, 200, result)
        status, moved = request(self.gw_a, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, moved)
        self.assertEqual(moved['owner'], 'target')
        self.assertEqual(moved['copied'], MAX_EVENTS - 1)
        target_view = request(self.target_ep, 'GET', '/channels/north')[1]
        self.assertEqual(len(target_view), MAX_EVENTS - 1)
        # South starts empty: at least 64 free slots.
        south = request(self.gw_b, 'GET', '/channels/south')[1]['result']
        self.assertLessEqual(len(south), MAX_EVENTS - 64)

    def _start_pending_south_contention(self):
        # An unresolved pair whose north leg joins an existing migrated north
        # event and whose south leg is the contention identity.  The target is
        # already stalled, so the saga parks on the north leg and the batch
        # stays a lease-backed unresolved job (the setup call eventually
        # answers 503 and keeps the reservation).  Accelerate the pair retry
        # budgets for the unit run; the production constants only make setup
        # take a few seconds longer.
        doc = {'north': {'pre0': 0}, 'south': {'contend-s': 7002}}
        outcome = {}

        def drive_pair():
            try:
                with mock.patch.object(channels, 'PAIR_CALL_TIMEOUT', 0.25), \
                        mock.patch.object(channels, 'PAIR_READ_BUDGET', 1.0):
                    outcome['answer'] = request(
                        self.gw_a, 'PUT', '/pairs/replay-contend', doc, timeout=15)
            except BaseException as exc:  # surface setup failures in the test
                outcome['error'] = exc

        thread = Thread(target=drive_pair, daemon=True)
        thread.start()
        try:
            self.assertTrue(self.target_app.business_entered.wait(3))
        finally:
            # Give the job row a moment to be committed after the saga enters.
            time.sleep(0.15)
        thread.join(timeout=12)
        self.assertFalse(thread.is_alive(), 'pending pair setup did not finish')
        self.assertNotIn('error', outcome, outcome.get('error'))
        status, _body = outcome['answer']
        self.assertEqual(status, 503)
        with sqlite3.connect(self.routes) as conn:
            row = conn.execute(
                "SELECT state, deadline FROM pair_jobs WHERE batch=?",
                ('replay-contend',)).fetchone()
        self.assertIsNotNone(row, 'unresolved pair job must remain leased')
        self.assertGreater(row[1], time.monotonic())

    def test_full_two_station_replay_acceptance(self):
        self._migrate_north_with_one_slot()
        self.target_app.arm()
        self._start_pending_south_contention()

        # Exact packet composition from the acceptance:
        # 0 bad-CRC north; 1 first valid north id A; 2 second valid north id B;
        # 3 A with a different value; 4 A with the same value;
        # 5 south frame contending with the unresolved pair;
        # 6..41 thirty-six distinct valid south samples.
        frames = [
            Frame(0, 'nbad-crc', 1, bad_crc=True),
            Frame(0, 'n-a', 111),
            Frame(0, 'n-b', 222),
            Frame(0, 'n-a', 999),
            Frame(0, 'n-a', 111),
            Frame(1, 'contend-s', 7002),
        ]
        frames.extend(Frame(1, f's-bulk-{i:02d}', 5000 + i) for i in range(36))
        packet = build_packet(frames)
        self.assertLessEqual(len(packet), 16 * 1024)
        self.assertLessEqual(len(frames), 64)
        expected = [400, 200, 507, 409, 200, 503] + [200] * 36
        self.assertEqual(len(expected), len(frames))

        outcome = {}

        def drive_replay():
            outcome['result'] = send_replay(self.gw_a, packet, timeout=8.0)

        sender = Thread(target=drive_replay, daemon=True)
        started = time.monotonic()
        sender.start()

        # While target is still silent, the other gateway must read all 36
        # correct south samples within two seconds of send completion.
        deadline = started + 2.0
        visible_at = None
        while time.monotonic() < deadline:
            try:
                status, view = request(self.gw_b, 'GET', '/channels/south',
                                       timeout=2)
                if status == 200:
                    result = view['result']
                    if all(result.get(f's-bulk-{i:02d}') == 5000 + i
                           for i in range(36)):
                        visible_at = time.monotonic()
                        break
            except OSError:
                pass
            time.sleep(0.05)
        self.assertIsNotNone(visible_at,
                            '36 south samples were not readable within 2s')
        self.assertLess(visible_at - started, 2.0)
        self.assertFalse(self.target_app.gate.is_set(),
                         'target must still be unresponsive at the check')

        # Release the stalled target; the original replay request must finish
        # the ordered north chain and return every per-frame result.
        self.target_app.resume()
        sender.join(timeout=8)
        self.assertFalse(sender.is_alive(), 'replay request did not return')
        status, body, timing = outcome['result']
        self.assertEqual(status, 200, body)
        self.assertEqual(body['frames'], expected, body)
        self.assertLess(timing['responded'] - timing['sent'], 6.0)

        # North's single remaining quota belongs only to the first valid id.
        # The authoritative target store is unfiltered and must hold exactly
        # the 511 migrated events plus the first valid id.
        target_north = request(self.target_ep, 'GET', '/channels/north')[1]
        self.assertEqual(target_north['n-a'], 111)
        self.assertNotIn('n-b', target_north)
        self.assertNotIn('nbad-crc', target_north)
        self.assertEqual(len(target_north), MAX_EVENTS)
        # The source still holds only the pre-cutover north set.
        source_north = request(self.source_ep, 'GET', '/channels/north')[1]
        self.assertEqual(len(source_north), MAX_EVENTS - 1)
        self.assertNotIn('n-a', source_north)

        # The frame that got 200 is immediately readable through an ordinary
        # read on the other gateway; the losing second id is absent.
        self.assertEqual(
            request(self.gw_b, 'GET', '/channels/north/n-a'),
            (200, {'owner': 'target', 'result': 111}))
        self.assertEqual(
            request(self.gw_b, 'GET', '/channels/north/n-b')[0], 404)

        # While the lease-backed contention job is unresolved its north key
        # pre0 stays hidden from gateway list reads by the existing pair
        # visibility rule.  After the reaper settles the expired job the
        # whole channel is visible again through both gateways.
        self._wait_for_pair_job_reaped('replay-contend', timeout=8)
        for gateway in (self.gw_a, self.gw_b):
            view = request(gateway, 'GET', '/channels/north')[1]
            self.assertEqual(view['owner'], 'target')
            north = view['result']
            self.assertEqual(north['n-a'], 111)
            self.assertEqual(north['pre0'], 0)
            self.assertNotIn('n-b', north)
            self.assertNotIn('nbad-crc', north)
            self.assertEqual(len(north), MAX_EVENTS)

        # All 36 south values are correct on the authoritative source and
        # readable through both gateways.
        source_south = request(self.source_ep, 'GET', '/channels/south')[1]
        for i in range(36):
            self.assertEqual(source_south[f's-bulk-{i:02d}'], 5000 + i)
        for gateway in (self.gw_a, self.gw_b):
            view = request(gateway, 'GET', '/channels/south')[1]['result']
            for i in range(36):
                self.assertEqual(view[f's-bulk-{i:02d}'], 5000 + i)

        # The bad-CRC frame and the pair-contention frame wrote nothing.
        self.assertEqual(
            request(self.target_ep, 'GET', '/channels/north/nbad-crc')[0], 404)
        self.assertEqual(
            request(self.source_ep, 'GET', '/channels/south/contend-s')[0], 404)
        self.assertEqual(
            request(self.gw_b, 'GET', '/channels/south/contend-s')[0], 404)

    def _wait_for_pair_job_reaped(self, batch, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            conn = sqlite3.connect(self.routes)
            try:
                row = conn.execute(
                    'SELECT 1 FROM pair_jobs WHERE batch=?', (batch,)).fetchone()
            finally:
                conn.close()
            if row is None:
                return
            time.sleep(0.1)
        self.fail(f'pair job {batch} was not reaped within {timeout}s')


if __name__ == '__main__':
    unittest.main()
