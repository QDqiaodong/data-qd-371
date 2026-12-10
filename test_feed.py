"""Continuous sampling subscription (``/feed/<reader>``) tests.

Covers the full contract from the task statement:

* ``GET /feed/<reader>`` head-of-queue semantics with ``{"item": null}`` when
  empty, continuous one-based ``seq`` values shared by the two fixed reader
  groups ``science`` and ``audit`` (other names are 404), and durable head
  pointers advanced by ``POST /feed/<reader>/ack`` with 200/400/409 rules;
* feed items produced only by post-enrollment ordinary single PUTs,
  ``/pairs`` commits and ``/replay`` frames that create new samples -- never
  by pre-existing samples, intake deliveries, same-value retries or cutover
  copies, with pairs delivered as one item and ``samples`` listing only the
  channels that gained a sample;
* the shared ``CHANNEL_FEED_LIMIT`` backlog (each new sample, including
  in-flight reservations, occupies one slot; releases need both reader
  groups; single PUTs, pair commits and replay frames return 507 atomically
  while same-value retries stay free and different values stay 409);
* readability, cross-gateway delivery and ordering guarantees, plus the
  timed unrelated-write budget while one pair is parked on a stalled station;
* the full crash/reopen acceptance: durable cursors and items, an
  unknown-answer pair retried from the original disks and delivered once,
  and backfill continuing once the reclaimed slots are released.
"""
import json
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
    FEED_LIMIT_DEFAULT,
    FEED_LIMIT_MAX,
    FEED_LIMIT_MIN,
    Node,
    Router,
    build_replay_packet,
    request,
    server,
)

FEED_LIMIT = 4
# Long sweep windows for tests that hold an unknown-answer reservation open
# while a previous router instance's background workers are still alive.
SWEEP_FREE_GRACE = 3600.0
SWEEP_FREE_DELAY = 3600.0


def router_kwargs():
    return dict(feed_limit=FEED_LIMIT,
                feed_orphan_grace=SWEEP_FREE_GRACE,
                feed_startup_grace=SWEEP_FREE_GRACE,
                feed_startup_delay=SWEEP_FREE_DELAY)


def start(app, port=0):
    listener = server(app, port=port)
    thread = Thread(target=listener.serve_forever,
                    kwargs={'poll_interval': 0.02}, daemon=True)
    thread.start()
    return listener, thread, f'127.0.0.1:{listener.server_port}'


def stop(listener, thread):
    listener.shutdown()
    listener.server_close()
    thread.join(timeout=3)


@contextmanager
def running(app):
    listener, thread, endpoint = start(app)
    try:
        yield endpoint
    finally:
        stop(listener, thread)


def post_raw(endpoint, packet, timeout=8.0):
    conn = HTTPConnection(endpoint, timeout=timeout)
    try:
        conn.request('POST', '/replay', body=bytes(packet),
                     headers={'Content-Type': 'application/octet-stream'})
        response = conn.getresponse()
        body = json.loads(response.read().decode('utf-8'))
        return response.status, body
    finally:
        conn.close()


def wait_feed(endpoint, reader, expected_seq=None, timeout=5.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, body = request(endpoint, 'GET', f'/feed/{reader}', timeout=2)
        last = (status, body)
        if status == 200 and isinstance(body, dict):
            item = body.get('item')
            if expected_seq is None:
                if item is not None:
                    return body
            elif item is not None and item['seq'] == expected_seq:
                return body
            # A head at a higher sequence means the expected item was already
            # acknowledged: it can never become the head again.
            if item is not None and expected_seq is not None \
                    and item['seq'] > expected_seq:
                raise AssertionError(
                    f'{reader} already passed seq {expected_seq}: {last}')
        time.sleep(0.02)
    raise AssertionError(f'{reader} never reached seq {expected_seq}: {last}')


def assert_item_seq(testcase, endpoint, reader, seq, samples):
    """Assert a specific sequence exists for a reader without consuming it.

    The head stays at the lowest unacked sequence, so later items are verified
    by acknowledging up to them and checking each head in order.
    """
    status, body = request(endpoint, 'GET', f'/feed/{reader}')
    testcase.assertEqual(status, 200, body)
    testcase.assertIsNotNone(body['item'], f'seq {seq} not yet available')
    testcase.assertEqual(body['item']['seq'], seq)
    testcase.assertEqual(body['item']['samples'], samples)
    return body


def wait_empty(endpoint, reader, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, body = request(endpoint, 'GET', f'/feed/{reader}', timeout=2)
        if status == 200 and body == {'item': None}:
            return
        time.sleep(0.02)
    raise AssertionError(f'{reader} never drained: {body}')


class StallTarget(Node):
    """Target station that holds every request while its gate is closed."""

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


class FeedFixture(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_app = Node(self.root / 'source.sqlite')
        self.source_listener, self.source_thread, self.source_ep = start(
            self.source_app)
        self.target_app = Node(self.root / 'target.sqlite')
        self.target_listener, self.target_thread, self.target_ep = start(
            self.target_app)
        self.routes = self.root / 'routes.sqlite'
        self.gw_a_app = Router(self.source_ep, self.target_ep, self.routes,
                               **self.router_kwargs())
        self.gw_a_listener, self.gw_a_thread, self.gw_a = start(self.gw_a_app)
        self.gw_b_app = Router(self.source_ep, self.target_ep, self.routes,
                               **self.router_kwargs())
        self.gw_b_listener, self.gw_b_thread, self.gw_b = start(self.gw_b_app)

    def router_kwargs(self):
        return router_kwargs()

    def tearDown(self):
        stop(self.gw_a_listener, self.gw_a_thread)
        stop(self.gw_b_listener, self.gw_b_thread)
        stop(self.target_listener, self.target_thread)
        stop(self.source_listener, self.source_thread)

    def ack(self, gateway, reader, seq):
        return request(gateway, 'POST', f'/feed/{reader}/ack', {'seq': seq})

    def feed(self, gateway, reader):
        return request(gateway, 'GET', f'/feed/{reader}')

    def drain(self, seq, readers=('science', 'audit'), gateway=None):
        gateway = gateway or self.gw_a
        for reader in readers:
            self.assertEqual(self.ack(gateway, reader, seq), (200, {}))

    def reopen_gateways(self, feed_limit=FEED_LIMIT, sweep_free=True):
        stop(self.gw_a_listener, self.gw_a_thread)
        stop(self.gw_b_listener, self.gw_b_thread)
        kwargs = self.router_kwargs() if sweep_free else {'feed_limit': feed_limit}
        self.gw_a_app = Router(self.source_ep, self.target_ep, self.routes,
                               **kwargs)
        self.gw_a_listener, self.gw_a_thread, self.gw_a = start(self.gw_a_app)
        self.gw_b_app = Router(self.source_ep, self.target_ep, self.routes,
                               **kwargs)
        self.gw_b_listener, self.gw_b_thread, self.gw_b = start(self.gw_b_app)


class FeedProtocolTests(FeedFixture):
    def test_empty_feed_and_unknown_readers(self):
        self.assertEqual(self.feed(self.gw_a, 'science'),
                         (200, {'item': None}))
        self.assertEqual(self.feed(self.gw_b, 'audit'),
                         (200, {'item': None}))
        for reader in ('other', 'SCIENCE', 'audits', ''):
            status, _ = request(self.gw_a, 'GET', f'/feed/{reader}')
            self.assertEqual(status, 404, reader)
        self.assertEqual(request(self.gw_a, 'POST', '/feed/science', {}),
                         (405, {'error': 'method unsupported'}))
        self.assertEqual(request(self.gw_a, 'GET', '/feed/science/ack'),
                         (405, {'error': 'method unsupported'}))
        self.assertEqual(request(self.gw_b, 'POST', '/feed/other/ack',
                                 {'seq': 1})[0], 404)
        self.assertEqual(request(self.gw_a, 'GET', '/feed/science/extra')[0],
                         404)

    def test_single_put_delivers_one_item_and_acks_advance_the_head(self):
        self.assertEqual(request(self.gw_a, 'PUT',
                                 '/channels/north/n', 11),
                         (200, {'owner': 'source', 'result': 11}))
        expected = {'item': {'seq': 1,
                             'samples': {'north': {'n': 11}}}}
        # Both gateways and both readers see the identical head item.
        self.assertEqual(self.feed(self.gw_a, 'science'), (200, expected))
        self.assertEqual(self.feed(self.gw_b, 'audit'), (200, expected))
        # Repeated reads keep returning the same unacknowledged head.
        self.assertEqual(self.feed(self.gw_b, 'science'), (200, expected))

        for bad in ({}, {'seq': 0}, {'seq': -2}, {'seq': '1'},
                    {'seq': True}, {'seq': 1.0}, {'seq': None},
                    [], 'junk', {'seq': 1, 'extra': 2}):
            self.assertEqual(
                request(self.gw_a, 'POST', '/feed/science/ack', bad)[0],
                400, bad)
        # Skipping the head and unknown high sequences are 409.
        self.assertEqual(self.ack(self.gw_a, 'science', 2)[0], 409)
        self.assertEqual(self.ack(self.gw_a, 'science', 99)[0], 409)
        # Acknowledging the head advances only that group's pointer.
        self.assertEqual(self.ack(self.gw_b, 'science', 1), (200, {}))
        self.assertEqual(self.feed(self.gw_a, 'science'),
                         (200, {'item': None}))
        self.assertEqual(self.feed(self.gw_a, 'audit'), (200, expected))
        # Retrying an already acknowledged sequence is still a 200 no-op.
        self.assertEqual(self.ack(self.gw_a, 'science', 1), (200, {}))
        # The other group then catches up.
        self.assertEqual(self.ack(self.gw_b, 'audit', 1), (200, {}))
        self.assertEqual(self.feed(self.gw_b, 'audit'),
                         (200, {'item': None}))

    def test_sequence_is_continuous_and_shared_across_readers(self):
        request(self.gw_a, 'PUT', '/channels/north/a', 1)
        request(self.gw_b, 'PUT', '/channels/south/b', 2)
        request(self.gw_a, 'PUT', '/channels/north/c', 3)
        for reader in ('science', 'audit'):
            for seq in (1, 2, 3):
                body = wait_feed(self.gw_a, reader, expected_seq=seq)
                self.assertEqual(body['item']['seq'], seq)
                self.ack(self.gw_b, reader, seq)
            wait_empty(self.gw_a, reader)

    def test_same_value_retry_and_conflict_do_not_deliver(self):
        self.assertEqual(request(self.gw_a, 'PUT',
                                 '/channels/north/n', 11)[0], 200)
        # Exact retry reports again but produces no additional item.
        self.assertEqual(request(self.gw_b, 'PUT',
                                 '/channels/north/n', 11)[0], 200)
        body = wait_feed(self.gw_a, 'science', expected_seq=1)
        self.assertEqual(body['item']['samples'], {'north': {'n': 11}})
        self.ack(self.gw_a, 'science', 1)
        self.ack(self.gw_a, 'audit', 1)
        # A different value keeps the ordinary 409 and also delivers nothing.
        self.assertEqual(request(self.gw_a, 'PUT',
                                 '/channels/north/n', 99)[0], 409)
        wait_empty(self.gw_a, 'science')
        # And a same-value retry while the feed is empty stays free.
        self.assertEqual(request(self.gw_b, 'PUT',
                                 '/channels/north/n', 11)[0], 200)
        wait_empty(self.gw_b, 'audit')

    def test_pair_is_one_item_and_no_new_sample_pair_delivers_nothing(self):
        doc = {'north': {'pn': 5}, 'south': {'ps': 6}}
        self.assertEqual(request(self.gw_a, 'PUT', '/pairs/batch-1', doc),
                         (200, doc))
        body = wait_feed(self.gw_a, 'science', expected_seq=1)
        self.assertEqual(body['item'], {
            'seq': 1,
            'samples': {'north': {'pn': 5}, 'south': {'ps': 6}}})
        # Both samples are immediately readable through the ordinary entries.
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/north/pn')[1]['result'], 5)
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/south/ps')[1]['result'], 6)
        self.drain(1)
        # The same content retried is the idempotent pair and adds no item.
        self.assertEqual(request(self.gw_b, 'PUT', '/pairs/batch-1', doc),
                         (200, doc))
        wait_empty(self.gw_a, 'science')
        # A second pair whose legs both join those existing values commits
        # normally but carries no new sample, hence no feed item.
        doc2 = {'north': {'pn': 5}, 'south': {'ps': 6}}
        self.assertEqual(request(self.gw_a, 'PUT', '/pairs/batch-2', doc2),
                         (200, doc2))
        wait_empty(self.gw_b, 'audit')

    def test_pair_with_one_new_leg_lists_only_that_channel(self):
        # Pre-create the north leg through an ordinary write.
        request(self.gw_a, 'PUT', '/channels/north/existing', 4)
        self.drain(1)
        doc = {'north': {'existing': 4}, 'south': {'fresh': 8}}
        self.assertEqual(request(self.gw_b, 'PUT', '/pairs/mixed', doc),
                         (200, doc))
        body = wait_feed(self.gw_a, 'science', expected_seq=2)
        self.assertEqual(body['item']['samples'],
                         {'south': {'fresh': 8}})
        self.assertEqual(body['item']['seq'], 2)

    def test_replay_frames_feed_like_ordinary_reports(self):
        # One pre-existing value so the same-value frame joins it.
        request(self.gw_a, 'PUT', '/channels/north/old', 7)
        self.drain(1)
        packet = build_replay_packet([
            (0, 'r-a', 1),          # new north
            (1, 'r-b', 2),          # new south
            (0, 'old', 7),          # same value: no delivery
        ])
        status, body = post_raw(self.gw_a, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [200, 200, 200])
        # The two channels are concurrent replay lanes, so the two new frames
        # become seq 2 and 3 in an unspecified inter-channel order; each
        # channel's own content and the continuous numbering are what matter.
        delivered = []
        for seq in (2, 3):
            head = self.feed(self.gw_a, 'science')[1]['item']
            self.assertEqual(head['seq'], seq)
            delivered.append(head['samples'])
            self.ack(self.gw_a, 'science', seq)
            self.ack(self.gw_a, 'audit', seq)
        self.assertIn({'north': {'r-a': 1}}, delivered)
        self.assertIn({'south': {'r-b': 2}}, delivered)
        wait_empty(self.gw_a, 'science')

    def test_cutover_copy_and_intake_deliver_nothing(self):
        request(self.gw_a, 'PUT', '/channels/north/early', 3)
        self.drain(1)
        # The cutover copies early=3 to the target without a feed item.
        status, moved = request(self.gw_a, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, moved)
        wait_empty(self.gw_a, 'science')
        # An intake delivery lands and settles but never enters the feed.
        status, body = request(
            self.gw_b, 'PUT', '/intake/tk-1',
            {'channel': 'south', 'event': 'iv', 'value': 42})
        self.assertEqual((status, body), (202, {'state': 'pending'}))
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            status, body = request(self.gw_a, 'GET', '/intake/tk-1')
            if status == 200:
                break
            time.sleep(0.03)
        self.assertEqual(body, {'state': 'stored'})
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/south/iv')[1]['result'], 42)
        wait_empty(self.gw_a, 'audit')
        # A same-value report of the migrated sample also adds nothing.
        self.assertEqual(request(self.gw_a, 'PUT',
                                 '/channels/north/early', 3)[0], 200)
        wait_empty(self.gw_b, 'science')


class FeedBacklogTests(FeedFixture):
    def test_slots_release_only_after_both_groups_ack(self):
        # Fill all four slots with four single samples.
        for i in range(FEED_LIMIT):
            self.assertEqual(
                request(self.gw_a, 'PUT', f'/channels/north/f{i}', i)[0], 200)
        # A fifth new sample is rejected; nothing is written or reserved.
        status, body = request(self.gw_a, 'PUT', '/channels/north/over', 9)
        self.assertEqual((status, body)[0], 507)
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/north/over')[0], 404)
        # Science acks everything; the slots must stay held for audit.
        for seq in range(1, FEED_LIMIT + 1):
            self.assertEqual(self.ack(self.gw_a, 'science', seq), (200, {}))
        self.assertEqual(request(self.gw_b, 'PUT',
                                 '/channels/north/still-full', 1)[0], 507)
        # Audit catches up; the freed capacity accepts again.
        for seq in range(1, FEED_LIMIT + 1):
            self.assertEqual(self.ack(self.gw_b, 'audit', seq), (200, {}))
        self.assertEqual(
            request(self.gw_a, 'PUT', '/channels/north/now-free', 1),
            (200, {'owner': 'source', 'result': 1}))
        body = wait_feed(self.gw_b, 'science', expected_seq=5)
        self.assertEqual(body['item']['samples'],
                         {'north': {'now-free': 1}})

    def test_full_backlog_keeps_same_value_free_and_conflict_409(self):
        for i in range(FEED_LIMIT):
            request(self.gw_a, 'PUT', f'/channels/south/f{i}', i)
        # Same-value retry of an existing identity never needs a slot.
        self.assertEqual(request(self.gw_b, 'PUT',
                                 '/channels/south/f0', 0)[0], 200)
        # A different value for that identity is still the ordinary 409.
        self.assertEqual(request(self.gw_a, 'PUT',
                                 '/channels/south/f0', 99)[0], 409)

    def test_pair_507_is_atomic_and_retriable_after_slots_free(self):
        # Occupy three of four slots with single samples.
        for i in range(3):
            request(self.gw_a, 'PUT', f'/channels/north/hold{i}', i)
        # A two-new-sample pair cannot fit in the remaining one slot: 507 and
        # neither leg may remain written or reserved.
        status, _ = request(self.gw_a, 'PUT', '/pairs/too-big',
                            {'north': {'z-north': 1},
                             'south': {'z-south': 2}})
        self.assertEqual(status, 507)
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/north/z-north')[0], 404)
        self.assertEqual(request(self.gw_a, 'GET',
                                 '/channels/south/z-south')[0], 404)
        self.assertEqual(request(self.gw_a, 'GET',
                                 '/pairs/too-big')[0], 404)
        # Drain the three held items so every slot is free again.
        for seq in range(1, 4):
            self.ack(self.gw_a, 'science', seq)
            self.ack(self.gw_b, 'audit', seq)
        # A one-new-leg pair then fits: the south leg joins a value that
        # already exists, so only the new north leg occupies a slot and the
        # item lists only north.
        request(self.gw_b, 'PUT', '/channels/south/pre', 6)
        self.ack(self.gw_a, 'science', 4)
        self.ack(self.gw_b, 'audit', 4)
        status, doc = request(self.gw_a, 'PUT', '/pairs/fits',
                              {'north': {'new-n': 10},
                               'south': {'pre': 6}})
        self.assertEqual(status, 200, doc)
        body = wait_feed(self.gw_a, 'science', expected_seq=5)
        self.assertEqual(body['item']['samples'],
                         {'north': {'new-n': 10}})

    def test_replay_backfill_first_frame_wins_last_slot(self):
        # Three slots held leaves exactly one.  Two distinct new frames in one
        # packet are serialized by backlog pressure: the first takes the slot,
        # the second receives per-frame 507 and writes nothing.
        for i in range(3):
            request(self.gw_a, 'PUT', f'/channels/north/held{i}', i)
        packet = build_replay_packet([
            (0, 'first', 1),
            (0, 'second', 2),
        ])
        status, body = post_raw(self.gw_a, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [200, 507])
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/north/first')[1]['result'], 1)
        self.assertEqual(request(self.gw_a, 'GET',
                                 '/channels/north/second')[0], 404)
        # Ordering: the delivered frame is seq 4 for both reader groups.  The
        # head still points at seq 1, so acknowledge up to seq 4 in order and
        # verify each item's contents along the way.
        expected_samples = [
            {'north': {'held0': 0}},
            {'north': {'held1': 1}},
            {'north': {'held2': 2}},
            {'north': {'first': 1}},
        ]
        for reader in ('science', 'audit'):
            for seq, samples in enumerate(expected_samples, start=1):
                assert_item_seq(self, self.gw_b, reader, seq, samples)
                self.ack(self.gw_a, reader, seq)
        wait_empty(self.gw_b, 'science')

    def test_replay_packet_position_decides_when_backlog_runs_out(self):
        # Two held items then their release leave four free slots; a five-frame
        # packet must land the first four frames and 507 the fifth in order.
        request(self.gw_a, 'PUT', '/channels/north/m9', 9)
        request(self.gw_a, 'PUT', '/channels/north/m8', 8)
        self.drain(1)
        self.drain(2)
        packet = build_replay_packet([
            (0, 'm1', 1),
            (0, 'm2', 2),
            (0, 'm3', 3),
            (0, 'm4', 4),
            (0, 'm5', 5),
        ])
        status, body = post_raw(self.gw_b, packet)
        self.assertEqual(status, 200)
        # Four free slots: the first four frames land, the fifth gets 507.
        self.assertEqual(body['frames'], [200, 200, 200, 200, 507])
        for event, value in (('m1', 1), ('m2', 2), ('m3', 3), ('m4', 4)):
            self.assertEqual(request(self.gw_a, 'GET',
                                     f'/channels/north/{event}')[1]['result'],
                             value)
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/north/m5')[0], 404)


class FeedTimingAndRecoveryTests(FeedFixture):
    def setUp(self):
        # Swap the plain target for a stallable one before building routers.
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_app = Node(self.root / 'source.sqlite')
        self.source_listener, self.source_thread, self.source_ep = start(
            self.source_app)
        self.target_app = StallTarget(self.root / 'target.sqlite')
        self.target_listener, self.target_thread, self.target_ep = start(
            self.target_app)
        self.routes = self.root / 'routes.sqlite'
        self.gw_a_app = Router(self.source_ep, self.target_ep, self.routes,
                               **router_kwargs())
        self.gw_a_listener, self.gw_a_thread, self.gw_a = start(self.gw_a_app)
        self.gw_b_app = Router(self.source_ep, self.target_ep, self.routes,
                               **router_kwargs())
        self.gw_b_listener, self.gw_b_thread, self.gw_b = start(self.gw_b_app)

    def test_unrelated_put_and_feed_read_meet_budget_beside_parked_pair(self):
        # Put north on the (soon stalled) target.
        status, moved = request(self.gw_a, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, moved)
        # One pair is the single in-flight batch waiting for the target.  Its
        # north leg parks; the reservations for both new legs are held.
        self.target_app.arm()
        pair_outcome = {}

        def drive_pair():
            try:
                with mock.patch.object(channels, 'PAIR_CALL_TIMEOUT', 0.25), \
                        mock.patch.object(channels, 'PAIR_READ_BUDGET', 1.0):
                    pair_outcome['answer'] = request(
                        self.gw_a, 'PUT', '/pairs/parked',
                        {'north': {'pn': 5}, 'south': {'ps': 6}}, timeout=15)
            except BaseException as exc:  # pragma: no cover - surface failures
                pair_outcome['error'] = exc

        thread = Thread(target=drive_pair, daemon=True)
        thread.start()
        self.assertTrue(self.target_app.business_entered.wait(3))
        time.sleep(0.15)
        # The parked pair already reserves two of the four backlog slots.
        # South's authoritative station is healthy: an unrelated PUT and the
        # subsequent feed read must each answer inside 1.5 seconds end to end.
        t0 = time.monotonic()
        status, body = request(self.gw_b, 'PUT',
                               '/channels/south/unrelated', 77)
        put_done = time.monotonic()
        self.assertEqual((status, body),
                         (200, {'owner': 'source', 'result': 77}))
        self.assertLess(put_done - t0, 1.5)
        item = wait_feed(self.gw_b, 'science', expected_seq=1)
        read_done = time.monotonic()
        self.assertEqual(item['item']['samples'],
                         {'south': {'unrelated': 77}})
        self.assertLess(read_done - t0, 1.5)
        # The parked pair has delivered nothing while unresolved.
        self.assertEqual(request(self.gw_a, 'GET',
                                 '/channels/north/pn')[0], 404)
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/pairs/parked')[0], 404)
        # Resume and let the pair commit; its two reserved legs become one
        # item without ever overcommitting the backlog.  Science's head is
        # still seq 1 (the unrelated sample), so acknowledge it and confirm the
        # pair arrives as seq 2; audit observes the same order.
        self.target_app.resume()
        thread.join(timeout=12)
        self.assertNotIn('error', pair_outcome, pair_outcome.get('error'))
        self.assertEqual(pair_outcome['answer'][0], 200)
        self.assertEqual(self.ack(self.gw_a, 'science', 1), (200, {}))
        pair_item = wait_feed(self.gw_a, 'science', expected_seq=2)
        self.assertEqual(pair_item['item']['samples'],
                         {'north': {'pn': 5}, 'south': {'ps': 6}})
        # Audit sees the same order: the unrelated sample then the pair.
        audit_first = wait_feed(self.gw_b, 'audit', expected_seq=1)
        self.assertEqual(audit_first['item']['samples'],
                         {'south': {'unrelated': 77}})
        self.ack(self.gw_b, 'audit', 1)
        audit_pair = wait_feed(self.gw_b, 'audit', expected_seq=2)
        self.assertEqual(audit_pair['item']['samples'],
                         {'north': {'pn': 5}, 'south': {'ps': 6}})

    def _occupied_slots(self):
        import sqlite3
        with sqlite3.connect(self.routes) as conn:
            held = conn.execute(
                'SELECT COALESCE(SUM(slots),0) FROM feed_items fi '
                'WHERE EXISTS (SELECT 1 FROM feed_cursors fc '
                'WHERE fc.frontier <= fi.seq)').fetchone()[0]
            reserved = conn.execute(
                'SELECT COUNT(*) FROM feed_reservations').fetchone()[0]
        return held + reserved

    def _wait_slots_free(self, target_free, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            free = FEED_LIMIT - self._occupied_slots()
            if free >= target_free:
                return free
            time.sleep(0.03)
        self.fail(f'never reached {target_free} free slots; '
                  f'{FEED_LIMIT - self._occupied_slots()} free')

    def test_full_crash_reopen_acceptance(self):
        # 1. One sample already delivered and acknowledged by both groups,
        # then cut north over to target.  No delivery comes from the cutover
        # copy or a same-value re-report.
        request(self.gw_a, 'PUT', '/channels/north/seed', 1)
        self.drain(1)
        status, moved = request(self.gw_a, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, moved)
        wait_empty(self.gw_a, 'science')
        self.assertEqual(request(self.gw_b, 'PUT',
                                 '/channels/north/seed', 1)[0], 200)
        wait_empty(self.gw_a, 'audit')
        self.assertEqual(self._occupied_slots(), 0)

        # 2. Science drains every item as it arrives; audit leaves the backlog
        # accumulated.  Three single samples (seq 2..4) take three slots, so
        # exactly one slot remains.
        request(self.gw_a, 'PUT', '/channels/south/h1', 1)
        request(self.gw_b, 'PUT', '/channels/south/h2', 2)
        request(self.gw_a, 'PUT', '/channels/south/h3', 3)
        for seq in (2, 3, 4):
            self.assertEqual(self.ack(self.gw_a, 'science', seq), (200, {}))
        self.assertEqual(self._occupied_slots(), 3)
        # A two-new-sample pair cannot fit one remaining slot: 507, atomic.
        status, _ = request(self.gw_a, 'PUT', '/pairs/pair-pending',
                            {'north': {'np': 10}, 'south': {'sp': 20}})
        self.assertEqual(status, 507)
        # 3. Two new replay frames: only the first wins the last slot (seq 5);
        # the second receives per-frame 507 and writes nothing.
        packet = build_replay_packet([
            (1, 'bf-first', 30),
            (1, 'bf-second', 31),
        ])
        status, body = post_raw(self.gw_b, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [200, 507])
        self.assertEqual(request(self.gw_a, 'GET',
                                 '/channels/south/bf-first')[1]['result'], 30)
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/south/bf-second')[0], 404)
        # Science's next head is the backfill frame (seq 5); audit's head is
        # still seq 2 because it never acknowledged.
        self.assertEqual(wait_feed(self.gw_b, 'science', 5)['item']['samples'],
                         {'south': {'bf-first': 30}})
        self.assertEqual(self.feed(self.gw_a, 'audit')[1]['item']['seq'], 2)
        self.assertEqual(self._occupied_slots(), 4)

        # 4. Audit acknowledges every backlog item it holds (seq 2..5), which
        # frees those slots once both groups are past them.  Science already
        # advanced through seq 4 but still holds seq 5.
        for seq in (2, 3, 4, 5):
            self.assertEqual(self.ack(self.gw_b, 'audit', seq), (200, {}))
        wait_empty(self.gw_a, 'audit')
        # Only science still holds seq 5, so three slots are free again.
        self._wait_slots_free(3)

        # 5. Retry the pair while only one station keeps the sample.  The
        # target (north owner) is stalled so the saga parks after the healthy
        # south leg commits; nothing is delivered before the full commit.
        self.target_app.arm()
        outcome = {}

        def drive_pending_pair():
            try:
                with mock.patch.object(channels, 'PAIR_CALL_TIMEOUT', 0.25), \
                        mock.patch.object(channels, 'PAIR_READ_BUDGET', 1.0):
                    outcome['answer'] = request(
                        self.gw_a, 'PUT', '/pairs/pair-pending',
                        {'north': {'np': 10}, 'south': {'sp': 20}}, timeout=20)
            except BaseException as exc:  # pragma: no cover - surface failures
                outcome['error'] = exc

        pair_thread = Thread(target=drive_pending_pair, daemon=True)
        pair_thread.start()
        self.assertTrue(self.target_app.business_entered.wait(3))
        time.sleep(0.2)
        # The parked pair's two reservations hold two of the three free slots;
        # no feed item may appear for the unresolved pair.
        self.assertEqual(self.feed(self.gw_b, 'science')[1]['item']['seq'], 5)
        # The healthy, unrelated south PUT takes the last free slot and the
        # cross-gateway feed read still meets the 1.5 second budget.
        t0 = time.monotonic()
        status, put_body = request(self.gw_b, 'PUT',
                                   '/channels/south/unrelated', 77)
        self.assertEqual(status, 200, put_body)
        self.assertLess(time.monotonic() - t0, 1.5)
        self.ack(self.gw_b, 'science', 5)
        item = wait_feed(self.gw_b, 'science', expected_seq=6)
        self.assertEqual(item['item']['samples'],
                         {'south': {'unrelated': 77}})
        self.assertLess(time.monotonic() - t0, 1.5)
        # Backlog is now fully held: seq 6 (both groups) plus the parked
        # pair's two reservations, with one slot still in reserve.
        self.assertEqual(self._occupied_slots(), FEED_LIMIT - 1)

        # 6. Kill both gateways with the pair still unresolved, then reopen on
        # the original three data disks.
        stop(self.gw_a_listener, self.gw_a_thread)
        stop(self.gw_b_listener, self.gw_b_thread)
        self.target_app.resume()
        reopen_started = time.monotonic()
        self.reopen_gateways()
        # Cursors and items survived: science's head is still seq 6 while
        # audit already drained through seq 5 and now sits at seq 6.
        self.assertEqual(self.feed(self.gw_a, 'science')[1]['item']['seq'], 6)
        self.assertEqual(self.feed(self.gw_b, 'audit')[1]['item']['seq'], 6)

        # 7. Retrying the original pair id reaches full success inside 8s.  A
        # retryable 503 while the reopened gateway re-probes liveness is retried
        # exactly as a real collector would.
        deadline = time.monotonic() + 8.0
        while True:
            status, answer = request(
                self.gw_a, 'PUT', '/pairs/pair-pending',
                {'north': {'np': 10}, 'south': {'sp': 20}}, timeout=10)
            if status != 503 or time.monotonic() >= deadline:
                break
            time.sleep(0.1)
        self.assertLess(time.monotonic() - reopen_started, 8.0)
        self.assertEqual(status, 200, answer)
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/north/np')[1]['result'], 10)
        self.assertEqual(request(self.gw_a, 'GET',
                                 '/channels/south/sp')[1]['result'], 20)
        # The complete pair is delivered exactly once (seq 7).  Science's head
        # is still seq 6, so acknowledge it before observing the pair.
        self.assertEqual(self.ack(self.gw_b, 'science', 6), (200, {}))
        pair_item = wait_feed(self.gw_b, 'science', expected_seq=7)
        self.assertEqual(pair_item['item']['samples'],
                         {'north': {'np': 10}, 'south': {'sp': 20}})
        # A second retry of the now-committed id adds no further item.
        self.assertEqual(request(self.gw_a, 'PUT', '/pairs/pair-pending',
                                 {'north': {'np': 10},
                                  'south': {'sp': 20}})[0], 200)
        time.sleep(0.1)
        self.assertEqual(self.feed(self.gw_a, 'science')[1]['item']['seq'], 7)

        # 8. Both groups acknowledge through the pair, releasing its slots; a
        # new backfill frame then succeeds and becomes the next single item.
        # Audit's head is seq 6 after the reopen; walk it through the pair.
        for seq in (6, 7):
            self.assertEqual(self.ack(self.gw_b, 'audit', seq), (200, {}))
        assert_item_seq(self, self.gw_b, 'science', 7,
                        {'north': {'np': 10}, 'south': {'sp': 20}})
        self.ack(self.gw_b, 'science', 7)
        # Confirm science's cursor advanced before relying on the freed slot.
        head_deadline = time.monotonic() + 5
        while time.monotonic() < head_deadline:
            status, body = self.feed(self.gw_b, 'science')
            if status == 200 and (body['item'] is None
                                  or body['item']['seq'] == 8):
                break
            time.sleep(0.03)
        self._wait_slots_free(1)
        packet = build_replay_packet([(1, 'after-crash', 40)])
        status, body = post_raw(self.gw_a, packet)
        self.assertEqual(status, 200)
        self.assertEqual(body['frames'], [200])
        item = wait_feed(self.gw_b, 'science', expected_seq=8)
        self.assertEqual(item['item']['samples'],
                         {'south': {'after-crash': 40}})

    def test_parked_pair_reservations_hold_slots_and_publish_one_item(self):
        status, moved = request(self.gw_a, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, moved)
        self.target_app.arm()
        outcome = {}

        def drive():
            try:
                with mock.patch.object(channels, 'PAIR_CALL_TIMEOUT', 0.25), \
                        mock.patch.object(channels, 'PAIR_READ_BUDGET', 1.0):
                    outcome['answer'] = request(
                        self.gw_a, 'PUT', '/pairs/parked',
                        {'north': {'n1': 1}, 'south': {'s1': 2}}, timeout=12)
            except BaseException as exc:  # pragma: no cover
                outcome['error'] = exc

        thread = Thread(target=drive, daemon=True)
        thread.start()
        self.assertTrue(self.target_app.business_entered.wait(3))
        time.sleep(0.2)
        # Two of four slots are reserved by the unresolved pair.  An unrelated
        # single write takes one of the two free slots; another two-new-sample
        # pair cannot fit the last slot and is rejected atomically.
        self.assertEqual(request(self.gw_b, 'PUT',
                                 '/channels/south/unrelated', 9)[0], 200)
        status, _ = request(self.gw_a, 'PUT', '/pairs/other',
                            {'north': {'n2': 3}, 'south': {'s2': 4}})
        self.assertEqual(status, 507)
        # The quota rejection happens before either leg is written; the south
        # leg's healthy owner can prove the batch left nothing behind even
        # while the north owner is still stalled.
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/south/s2')[0], 404)
        self.target_app.resume()
        thread.join(timeout=12)
        self.assertNotIn('error', outcome, outcome.get('error'))
        self.assertEqual(outcome['answer'][0], 200)
        # The rejected batch's north leg never landed either.
        self.assertEqual(request(self.gw_b, 'GET',
                                 '/channels/north/n2')[0], 404)
        # Nothing is left reserved; the pair is the single item seq 2.
        self.ack(self.gw_a, 'science', 1)
        item = wait_feed(self.gw_a, 'science', expected_seq=2)
        self.assertEqual(item['item']['samples'],
                         {'north': {'n1': 1}, 'south': {'s1': 2}})


class CommitNoAckTarget(Node):
    """Target that commits one marked write and withholds its HTTP answer."""

    def __init__(self, path):
        super().__init__(path)
        self.ack_gate = Event()
        self.ack_gate.set()
        self.committed = Event()
        self.armed = False
        self.channel = 'north'
        self.event = 'lost'
        self.value = 11

    def arm(self, channel, event, value):
        self.committed.clear()
        self.ack_gate.clear()
        self.channel, self.event, self.value = channel, event, value
        self.armed = True

    def release(self):
        self.ack_gate.set()

    def dispatch(self, method, path, data):
        if (self.armed and method == 'PUT'
                and path == f'/channels/{self.channel}/{self.event}'
                and data == self.value):
            result = super().dispatch(method, path, data)
            self.committed.set()
            self.ack_gate.wait()
            return result
        return super().dispatch(method, path, data)


class DropConnectionTarget(Node):
    """Target that commits a marked write then stops serving.

    The node process is replaced right after the durable commit, so the
    gateway's evidence probe finds no reachable station and the feed
    reservation survives as an orphan for the restart sweep.
    """

    def __init__(self, path, on_commit=None):
        super().__init__(path)
        self.armed = False
        self.committed = Event()
        self.channel = 'north'
        self.event = 'orphan'
        self.value = 22
        self.on_commit = on_commit
        self.server_listener = None

    def arm(self, channel, event, value):
        self.committed.clear()
        self.channel, self.event, self.value = channel, event, value
        self.armed = True

    def dispatch(self, method, path, data):
        if (self.armed and method == 'PUT'
                and path == f'/channels/{self.channel}/{self.event}'
                and data == self.value):
            result = super().dispatch(method, path, data)
            self.committed.set()
            if self.on_commit is not None:
                self.on_commit()
            # Close the listening socket immediately so every later connection
            # (including the gateway's evidence probe) is refused, then drop
            # this in-flight connection without an answer.
            if self.server_listener is not None:
                try:
                    self.server_listener.socket.close()
                except OSError:
                    pass
            raise ConnectionResetError('station exited after commit')
        return super().dispatch(method, path, data)


class FeedCrashWindowTests(FeedFixture):
    """Unknown-answer windows and evidence-after-cutover reconciliation."""

    def setUp(self):
        # Replace the plain target with the commit/no-ack fixture in place.
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_app = Node(self.root / 'source.sqlite')
        self.source_listener, self.source_thread, self.source_ep = start(
            self.source_app)
        self.target_app = CommitNoAckTarget(self.root / 'target.sqlite')
        self.target_listener, self.target_thread, self.target_ep = start(
            self.target_app)
        self.routes = self.root / 'routes.sqlite'
        self.gw_a_app = Router(self.source_ep, self.target_ep, self.routes,
                               **router_kwargs())
        self.gw_a_listener, self.gw_a_thread, self.gw_a = start(self.gw_a_app)
        self.gw_b_app = Router(self.source_ep, self.target_ep, self.routes,
                               **router_kwargs())
        self.gw_b_listener, self.gw_b_thread, self.gw_b = start(self.gw_b_app)

    def tearDown(self):
        self.target_app.release()
        super().tearDown()

    def test_unknown_answer_single_write_retry_publishes_once(self):
        # Move north to target, then make the target commit without answering.
        status, moved = request(self.gw_a, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, moved)
        self.target_app.arm('north', 'lost', 11)

        # The client loses the response; the durable reservation remains.
        try:
            request(self.gw_a, 'PUT', '/channels/north/lost', 11, timeout=2)
            self.fail('expected the withheld answer to time out')
        except Exception:
            pass
        self.assertTrue(self.target_app.committed.wait(3))
        # The gateway's station call timed out and left a durable reservation
        # that holds one backlog slot: three more samples fill the other three
        # slots and the fourth new write is rejected while the answer is lost.
        for i in range(3):
            self.assertEqual(
                request(self.gw_a, 'PUT', f'/channels/south/hold{i}', i)[0],
                200)
        self.assertEqual(
            request(self.gw_b, 'PUT', '/channels/south/blocked', 9)[0], 507)
        # Releasing the ack gate and retrying the same write reconciles the
        # reservation and publishes exactly one item from the evidence, which
        # also returns its slot to the backlog accounting.
        self.target_app.release()
        deadline = time.monotonic() + 5
        status = None
        while time.monotonic() < deadline:
            status, _ = request(self.gw_b, 'PUT',
                                '/channels/north/lost', 11, timeout=3)
            if status == 200:
                break
            time.sleep(0.05)
        self.assertEqual(status, 200)
        item = wait_feed(self.gw_a, 'science', expected_seq=1)
        self.assertEqual(item['item']['samples'], {'north': {'lost': 11}})
        # One retry is enough: no duplicate item.
        time.sleep(0.1)
        self.assertEqual(self.feed(self.gw_b, 'audit')[1]['item']['seq'], 1)

    def test_orphan_reservation_reconciles_after_reopen(self):
        # A true orphan: the station durably commits the marked write and then
        # its process disappears before the answer returns, so the gateway
        # cannot consult evidence and must keep the durable reservation until
        # a reopened gateway's startup sweep reconciles it.
        status, moved = request(self.gw_a, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, moved)
        # Swap the healthy target for the crash-once fixture on the same disk.
        stop(self.target_listener, self.target_thread)
        crash_app = DropConnectionTarget(self.root / 'target.sqlite')
        crash_app.arm('north', 'orphan', 22)
        crash_listener, crash_thread, self.target_ep = start(crash_app)
        self.target_listener, self.target_thread = (
            crash_listener, crash_thread)
        # Let the fixture shut its own listener down right after the commit so
        # no post-failure evidence probe can reach the station.
        crash_app.server_listener = crash_listener
        # Point the gateways at the replacement endpoint (same station disk).
        stop(self.gw_a_listener, self.gw_a_thread)
        stop(self.gw_b_listener, self.gw_b_thread)
        self.gw_a_app = Router(self.source_ep, self.target_ep, self.routes,
                               **router_kwargs())
        self.gw_a_listener, self.gw_a_thread, self.gw_a = start(self.gw_a_app)
        self.gw_b_app = Router(self.source_ep, self.target_ep, self.routes,
                               **router_kwargs())
        self.gw_b_listener, self.gw_b_thread, self.gw_b = start(self.gw_b_app)

        status, _ = request(self.gw_a, 'PUT',
                            '/channels/north/orphan', 22, timeout=3)
        self.assertEqual(status, 503)
        self.assertTrue(crash_app.committed.wait(3))
        # Wait for the fixture's self-shutdown so the station is truly gone.
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                request(self.target_ep, 'GET', '/diag/info', timeout=1)
            except Exception:
                break
            time.sleep(0.02)
        import sqlite3
        with sqlite3.connect(self.routes) as conn:
            token_row = conn.execute(
                'SELECT token FROM feed_reservations WHERE batch IS NULL'
            ).fetchall()
        self.assertEqual(len(token_row), 1)
        token = token_row[0][0]
        # Reap the crashed station's listener/thread before replacing it so
        # the temporary directory can be cleaned up deterministically.
        try:
            crash_thread.join(timeout=3)
        except Exception:
            pass
        try:
            crash_listener.server_close()
        except Exception:
            pass
        self.target_app = CommitNoAckTarget(self.root / 'target.sqlite')
        self.target_listener, self.target_thread, self.target_ep = start(
            self.target_app)
        fast = dict(feed_limit=FEED_LIMIT, feed_orphan_grace=3600.0,
                    feed_startup_grace=0.0, feed_startup_delay=0.1,
                    feed_startup_rounds=20)
        self.gw_a_app = Router(self.source_ep, self.target_ep, self.routes,
                               **fast)
        self.gw_a_listener, self.gw_a_thread, self.gw_a = start(self.gw_a_app)
        self.gw_b_app = Router(self.source_ep, self.target_ep, self.routes,
                               **fast)
        self.gw_b_listener, self.gw_b_thread, self.gw_b = start(self.gw_b_app)
        # The startup sweep reconciles the orphan from station evidence and
        # the item becomes collectable without any client retry.
        item = wait_feed(self.gw_b, 'science', expected_seq=1, timeout=8)
        self.assertEqual(item['item']['samples'],
                         {'north': {'orphan': 22}})
        # The reopened gateway may need a beat to refresh station liveness.
        deadline = time.monotonic() + 5
        while True:
            status, body = request(self.gw_a, 'GET',
                                   '/channels/north/orphan')
            if status == 200:
                self.assertEqual(body['result'], 22)
                break
            if time.monotonic() >= deadline:
                self.fail(f'orphan event never became readable: {body}')
            time.sleep(0.05)
        # The reservation was consumed and not duplicated.
        with sqlite3.connect(self.routes) as conn:
            self.assertEqual(
                conn.execute('SELECT COUNT(*) FROM feed_reservations')
                .fetchone()[0], 0)
            self.assertEqual(
                conn.execute('SELECT COUNT(*) FROM feed_items')
                .fetchone()[0], 1)

    def test_feed_evidence_survives_a_further_cutover(self):
        # A tracked sample lands on the source and its item is acknowledged by
        # both groups.  A later cutover drains the event to the target; feed
        # state stays unchanged and the event remains readable.
        request(self.gw_a, 'PUT', '/channels/north/migrated', 5)
        item = wait_feed(self.gw_a, 'science', expected_seq=1)
        self.assertEqual(item['item']['samples'],
                         {'north': {'migrated': 5}})
        self.drain(1)
        status, moved = request(self.gw_b, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, moved)
        self.assertEqual(request(self.gw_a, 'GET',
                                 '/channels/north/migrated')[1]['result'], 5)
        wait_empty(self.gw_b, 'audit')


class FeedSettingTests(unittest.TestCase):
    def test_environment_setting_bounds_and_persistence(self):
        self.assertEqual(FEED_LIMIT_DEFAULT, 128)
        self.assertEqual((FEED_LIMIT_MIN, FEED_LIMIT_MAX), (1, 1024))
        with TemporaryDirectory() as d:
            root = Path(d)
            with running(Node(root / 's.sqlite')) as src, \
                    running(Node(root / 't.sqlite')) as tgt:
                routes = root / 'r.sqlite'
                with mock.patch.dict(channels.os.environ,
                                     {'CHANNEL_FEED_LIMIT': '4'}):
                    app = Router(src, tgt, routes)
                self.assertEqual(app.feed_limit, 4)
                listener, thread, endpoint = start(app)
                try:
                    for i in range(4):
                        self.assertEqual(request(
                            endpoint, 'PUT', f'/channels/north/e{i}', i)[0],
                            200)
                    self.assertEqual(request(
                        endpoint, 'PUT', '/channels/north/full', 1)[0], 507)
                finally:
                    stop(listener, thread)
                # Reopening with a different env value must keep the persisted
                # deployment setting rather than silently change the quota.
                with mock.patch.dict(channels.os.environ,
                                     {'CHANNEL_FEED_LIMIT': '128'}):
                    reopened = Router(src, tgt, routes)
                self.assertEqual(reopened.feed_limit, 4)
                listener, thread, _ = start(reopened)
                stop(listener, thread)

    def test_invalid_environment_setting_fails_fast(self):
        with TemporaryDirectory() as d:
            root = Path(d)
            with running(Node(root / 's.sqlite')) as src, \
                    running(Node(root / 't.sqlite')) as tgt:
                for bad in ('0', '1025', 'nope', '-1'):
                    with mock.patch.dict(channels.os.environ,
                                         {'CHANNEL_FEED_LIMIT': bad}):
                        with self.assertRaises(RuntimeError):
                            Router(src, tgt,
                                   root / f'routes-{bad}.sqlite')


if __name__ == '__main__':
    unittest.main()
