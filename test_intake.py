"""Store-and-forward intake receipts (``PUT /intake/<ticket>``) tests.

Covers the public contract from the task statement:

* strict ticket/body/value validation with ``400``;
* durable ``202 {"state":"pending"}`` acceptance, same-id content retries
  returning the current state and its status code, changed content ``409``;
* ``GET`` state queries (``404`` unknown) and bodyless terminal ``retire``
  (``200 {}``, pending ``409``, unknown ``404``);
* the 128-row pending+terminal cap with ``507`` only for new ids;
* delivery outcomes ``stored`` / ``duplicate`` / ``conflict`` / ``full``;
* durable per-(channel, event) FIFO ordering across two gateways;
* the timed healthy-channel budget while the other station is stalled;
* the exact crash acceptance: north already on target with ``old=7``, a paused
  target, four sequential intakes, south delivered on time, the head ``n``
  write committed without its ack, both gateways torn down, and reopening
  from the original data disks yields ``stored`` / ``conflict`` /
  ``duplicate`` with identical ordinary reads and idempotent/conflict
  retries.
"""
import json
import sqlite3
import time
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread

from channels import MAX_EVENTS, Node, Router, request, server


@contextmanager
def running(app):
    with server(app) as listener:
        thread = Thread(target=listener.serve_forever,
                        kwargs={'poll_interval': 0.02}, daemon=True)
        thread.start()
        try:
            yield f'127.0.0.1:{listener.server_port}'
        finally:
            listener.shutdown()
            listener.server_close()
            thread.join(timeout=3)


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


def raw_request(endpoint, method, path, body=None, headers=None, timeout=5.0):
    conn = HTTPConnection(endpoint, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        response = conn.getresponse()
        data = response.read()
        try:
            parsed = json.loads(data.decode('utf-8'))
        except (UnicodeDecodeError, json.JSONDecodeError):
            parsed = data
        return response.status, parsed
    finally:
        conn.close()


def wait_state(endpoint, ticket, expected, timeout=12.0):
    """Poll GET /intake/<ticket> until ``expected`` terminal state."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, body = request(endpoint, 'GET', f'/intake/{ticket}', timeout=2)
        last = (status, body)
        if status == 200 and isinstance(body, dict) and body.get('state') == expected:
            return status, body
        time.sleep(0.03)
    raise AssertionError(f'{ticket} did not reach {expected}: {last}')


def wait_event_value(endpoint, channel, event, expected, timeout=5.0, owner=None):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, body = request(endpoint, 'GET', f'/channels/{channel}/{event}', timeout=2)
        last = (status, body)
        if status == 200 and body.get('result') == expected and (
                owner is None or body.get('owner') == owner):
            return body
        time.sleep(0.03)
    raise AssertionError(f'{channel}/{event} did not read {expected}: {last}')


class StallTarget(Node):
    """Target station that holds every request while its gate is closed."""

    def __init__(self, path):
        super().__init__(path)
        self.gate = Event()
        self.gate.set()
        self.entered = Event()

    def arm(self):
        self.entered.clear()
        self.gate.clear()

    def resume(self):
        self.gate.set()

    def dispatch(self, method, path, data):
        if not self.gate.is_set():
            self.entered.set()
            self.gate.wait()
        return super().dispatch(method, path, data)


class SlowHealthySource(Node):
    """Healthy source whose business round trip costs ~70ms."""

    def __init__(self, path, delay=0.07):
        super().__init__(path)
        self.delay = delay

    def dispatch(self, method, path, data):
        if path.startswith('/channels/'):
            time.sleep(self.delay)
        return super().dispatch(method, path, data)


class CrashWindowTarget(Node):
    """Target that commits the head north/n write and withholds its answer.

    While ``ack_gate`` is closed, the first (and every) marked
    ``PUT /channels/north/n`` with value 11 runs the ordinary write (durable
    event + intake attribution), signals ``n_committed`` and then blocks in
    the fixture before the HTTP response is sent -- the exact unknown-result
    window the acceptance reopens from.
    """

    def __init__(self, path):
        super().__init__(path)
        self.pause_gate = Event()
        self.pause_gate.set()
        self.ack_gate = Event()
        self.ack_gate.set()
        self.ack_armed = False
        self.n_committed = Event()

    def arm_pause(self):
        self.n_committed.clear()
        self.pause_gate.clear()

    def resume_pause(self):
        self.pause_gate.set()

    def arm_ack_hold(self):
        self.ack_gate.clear()
        self.ack_armed = True

    def release_ack_hold(self):
        self.ack_gate.set()

    def dispatch(self, method, path, data):
        if not self.pause_gate.is_set():
            self.pause_gate.wait()
        if (self.ack_armed and method == 'PUT'
                and path == '/channels/north/n' and data == 11):
            result = super().dispatch(method, path, data)
            self.n_committed.set()
            self.ack_gate.wait()
            return result
        return super().dispatch(method, path, data)


class IntakeProtocolTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_ep = self.enterContext(
            running(Node(self.root / 'source.sqlite')))
        self.target_ep = self.enterContext(
            running(Node(self.root / 'target.sqlite')))
        self.routes = self.root / 'routes.sqlite'
        self.gw_a = self.enterContext(running(
            Router(self.source_ep, self.target_ep, self.routes)))
        self.gw_b = self.enterContext(running(
            Router(self.source_ep, self.target_ep, self.routes)))

    def intake(self, gateway, ticket, doc):
        return request(gateway, 'PUT', f'/intake/{ticket}', doc, timeout=10)

    def test_new_ticket_is_202_pending_and_settles_stored_on_both_gateways(self):
        doc = {'channel': 'south', 'event': 's-new', 'value': 11}
        started = time.monotonic()
        status, body = self.intake(self.gw_a, 'ticket-1', doc)
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual((status, body), (202, {'state': 'pending'}))

        status, body = wait_state(self.gw_b, 'ticket-1', 'stored')
        self.assertEqual((status, body), (200, {'state': 'stored'}))
        # The success value is immediately readable through the ordinary
        # entry on either gateway.
        self.assertEqual(
            request(self.gw_a, 'GET', '/channels/south/s-new'),
            (200, {'owner': 'source', 'result': 11}))
        self.assertEqual(
            request(self.gw_b, 'GET', '/channels/south/s-new'),
            (200, {'owner': 'source', 'result': 11}))
        # Exact same-id content retry returns the fixed terminal state/code.
        self.assertEqual(self.intake(self.gw_b, 'ticket-1', doc),
                         (200, {'state': 'stored'}))
        self.assertEqual(request(self.gw_a, 'GET', '/intake/ticket-1'),
                         (200, {'state': 'stored'}))

    def test_invalid_ticket_and_body_return_400(self):
        valid = {'channel': 'north', 'event': 'n', 'value': 1}
        bad_ticket_paths = [
            '/intake/bad!ticket',
            '/intake/' + 'a' * 49,
            '/intake/ticket/with/slash',
        ]
        for path in bad_ticket_paths:
            status, body = raw_request(self.gw_a, 'PUT', path,
                                       json.dumps(valid).encode(),
                                       {'Content-Type': 'application/json'})
            self.assertEqual(status, 400 if path != '/intake/ticket/with/slash'
                             else 404, (path, status, body))

        bad_bodies = [
            None,
            b'{not json',
            [],
            'just-a-string',
            123,
            {},
            {'channel': 'east', 'event': 'n', 'value': 1},
            {'channel': 'north', 'event': 'bad id', 'value': 1},
            {'channel': 'north', 'event': '', 'value': 1},
            {'channel': 'north', 'event': 'a' * 49, 'value': 1},
            {'channel': 'north', 'event': 'n', 'value': 1.5},
            {'channel': 'north', 'event': 'n', 'value': '11'},
            {'channel': 'north', 'event': 'n', 'value': True},
            {'channel': 'north', 'event': 'n', 'value': 2 ** 31},
            {'channel': 'north', 'event': 'n', 'value': -(2 ** 31) - 1},
        ]
        for index, body in enumerate(bad_bodies):
            if isinstance(body, bytes):
                status, parsed = raw_request(
                    self.gw_a, 'PUT', f'/intake/bad-{index}', body,
                    {'Content-Type': 'application/json'})
            elif body is None:
                status, parsed = request(
                    self.gw_a, 'PUT', f'/intake/bad-{index}', None)
            else:
                status, parsed = self.intake(
                    self.gw_a, f'bad-{index}', body)
            self.assertEqual(status, 400, (index, body, status, parsed))
            # No ticket row may have been created for a rejected submission.
            self.assertEqual(
                request(self.gw_a, 'GET', f'/intake/bad-{index}')[0], 404)

        # Signed int32 boundaries and the normal integer rule are accepted.
        for index, sample in enumerate((2 ** 31 - 1, -(2 ** 31))):
            status, body = self.intake(
                self.gw_a, f'edge-{index}',
                {'channel': 'north', 'event': f'edge-{index}', 'value': sample})
            self.assertEqual((status, body), (202, {'state': 'pending'}))

    def test_unknown_get_and_retire_are_404(self):
        self.assertEqual(request(self.gw_a, 'GET', '/intake/missing'),
                         (404, {'error': 'intake ticket missing'}))
        self.assertEqual(request(self.gw_a, 'POST', '/intake/missing/retire'),
                         (404, {'error': 'intake ticket missing'}))
        # Unsupported methods on the ticket resource.
        self.assertEqual(raw_request(self.gw_a, 'DELETE', '/intake/missing')[0],
                         405)

    def test_changed_content_is_409_and_does_not_append_delivery(self):
        doc = {'channel': 'north', 'event': 'identity', 'value': 11}
        self.assertEqual(self.intake(self.gw_a, 'same-id', doc),
                         (202, {'state': 'pending'}))
        wait_state(self.gw_b, 'same-id', 'stored')
        changed = {'channel': 'north', 'event': 'identity', 'value': 12}
        status, body = self.intake(self.gw_a, 'same-id', changed)
        self.assertEqual((status, body), (409, {'error': 'intake ticket content conflict'}))
        # The original ticket keeps its fixed state and the station keeps 11.
        self.assertEqual(request(self.gw_b, 'GET', '/intake/same-id'),
                         (200, {'state': 'stored'}))
        self.assertEqual(
            request(self.gw_b, 'GET', '/channels/north/identity'),
            (200, {'owner': 'source', 'result': 11}))
        # Retrying the original content still succeeds with the terminal code.
        self.assertEqual(self.intake(self.gw_b, 'same-id', doc),
                         (200, {'state': 'stored'}))

    def test_outcomes_duplicate_conflict_and_full(self):
        # Pre-existing same/different values written through the ordinary path.
        self.assertEqual(request(self.gw_a, 'PUT', '/channels/south/same', 7),
                         (200, {'owner': 'source', 'result': 7}))
        self.assertEqual(request(self.gw_a, 'PUT', '/channels/south/diff', 8),
                         (200, {'owner': 'source', 'result': 8}))
        self.assertEqual(self.intake(
            self.gw_a, 't-dup',
            {'channel': 'south', 'event': 'same', 'value': 7}),
            (202, {'state': 'pending'}))
        self.assertEqual(wait_state(self.gw_b, 't-dup', 'duplicate'),
                         (200, {'state': 'duplicate'}))
        self.assertEqual(self.intake(
            self.gw_a, 't-conf',
            {'channel': 'south', 'event': 'diff', 'value': 9}),
            (202, {'state': 'pending'}))
        self.assertEqual(wait_state(self.gw_b, 't-conf', 'conflict'),
                         (200, {'state': 'conflict'}))
        # The station value is untouched by the conflicting receipt.
        self.assertEqual(
            request(self.gw_b, 'GET', '/channels/south/diff'),
            (200, {'owner': 'source', 'result': 8}))

        # Fill the north channel to its 512-event cap directly on the owner.
        prefill = {f'cap-fill-{i:03d}': i for i in range(MAX_EVENTS)}
        status, result = request(self.source_ep, 'PUT', '/channels/north', prefill)
        self.assertEqual(status, 200, result)
        self.assertEqual(self.intake(
            self.gw_a, 't-full',
            {'channel': 'north', 'event': 'brand-new-at-cap', 'value': 1}),
            (202, {'state': 'pending'}))
        self.assertEqual(wait_state(self.gw_b, 't-full', 'full'),
                         (200, {'state': 'full'}))
        view = request(self.source_ep, 'GET', '/channels/north')[1]
        self.assertEqual(len(view), MAX_EVENTS)
        self.assertNotIn('brand-new-at-cap', view)

    def test_same_event_chain_is_ordered_by_enqueue_seq(self):
        first = {'channel': 'north', 'event': 'chain', 'value': 11}
        second = {'channel': 'north', 'event': 'chain', 'value': 99}
        self.assertEqual(self.intake(self.gw_a, 'chain-1', first),
                         (202, {'state': 'pending'}))
        self.assertEqual(self.intake(self.gw_b, 'chain-2', second),
                         (202, {'state': 'pending'}))
        self.assertEqual(wait_state(self.gw_a, 'chain-1', 'stored'),
                         (200, {'state': 'stored'}))
        self.assertEqual(wait_state(self.gw_a, 'chain-2', 'conflict'),
                         (200, {'state': 'conflict'}))
        # The earlier receipt owns the event identity with its value.
        self.assertEqual(
            request(self.gw_b, 'GET', '/channels/north/chain'),
            (200, {'owner': 'source', 'result': 11}))

    def test_cap_is_128_and_retire_frees_slots(self):
        for i in range(128):
            status, body = self.intake(
                self.gw_a if i % 2 else self.gw_b, f'cap-{i:03d}',
                {'channel': 'north', 'event': f'cap-ev-{i:03d}', 'value': i})
            self.assertEqual((status, body), (202, {'state': 'pending'}), i)
        # The 129th new id is rejected even though earlier tickets now settle.
        status, body = self.intake(
            self.gw_a, 'cap-overflow',
            {'channel': 'north', 'event': 'cap-ev-over', 'value': 129})
        self.assertEqual((status, body), (507, {'error': 'intake ticket limit reached'}))
        # Existing ids keep being served with their current state/code.
        for i in range(128):
            wait_state(self.gw_b, f'cap-{i:03d}', 'stored', timeout=20)
        status, body = self.intake(
            self.gw_b, 'cap-000',
            {'channel': 'north', 'event': 'cap-ev-000', 'value': 0})
        self.assertEqual((status, body), (200, {'state': 'stored'}))
        # Retire a terminal ticket: 200 {}, row gone, slot freed.
        self.assertEqual(request(self.gw_a, 'POST', '/intake/cap-000/retire'),
                         (200, {}))
        self.assertEqual(request(self.gw_b, 'GET', '/intake/cap-000')[0], 404)
        self.assertEqual(request(self.gw_a, 'POST', '/intake/cap-000/retire')[0],
                         404)
        status, body = self.intake(
            self.gw_b, 'cap-replacement',
            {'channel': 'north', 'event': 'cap-ev-repl', 'value': 777})
        self.assertEqual((status, body), (202, {'state': 'pending'}))
        wait_state(self.gw_a, 'cap-replacement', 'stored')

    def test_retire_pending_is_409(self):
        target_app = StallTarget(self.root / 'stall-target.sqlite')
        target_listener, target_thread, target_ep = start(target_app)
        router_app = Router(self.source_ep, target_ep, self.root / 'routes-stall.sqlite')
        router_listener, router_thread, router_ep = start(router_app)
        try:
            # Move north to the stallable target while it is healthy.
            self.assertEqual(request(router_ep, 'POST', '/move/north', timeout=10)[0], 200)
            target_app.arm()
            status, body = request(
                router_ep, 'PUT', '/intake/pending-retire',
                {'channel': 'north', 'event': 'p', 'value': 1})
            self.assertEqual((status, body), (202, {'state': 'pending'}))
            # While unresolved, retire is a conflict and the row survives.
            self.assertEqual(
                request(router_ep, 'POST', '/intake/pending-retire/retire'),
                (409, {'error': 'intake ticket is still pending'}))
            self.assertEqual(
                request(router_ep, 'GET', '/intake/pending-retire'),
                (202, {'state': 'pending'}))
            target_app.resume()
            wait_state(router_ep, 'pending-retire', 'stored', timeout=10)
            self.assertEqual(
                request(router_ep, 'POST', '/intake/pending-retire/retire'),
                (200, {}))
        finally:
            stop(router_listener, router_thread)
            stop(target_listener, target_thread)


class IntakeTimingAndRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_app = SlowHealthySource(self.root / 'source.sqlite')
        self.source_listener, self.source_thread, self.source_ep = start(self.source_app)
        self.target_app = StallTarget(self.root / 'target.sqlite')
        self.target_listener, self.target_thread, self.target_ep = start(self.target_app)
        self.routes = self.root / 'routes.sqlite'
        self.gw_a_app = Router(self.source_ep, self.target_ep, self.routes)
        self.gw_a_listener, self.gw_a_thread, self.gw_a_ep = start(self.gw_a_app)
        self.gw_b_app = Router(self.source_ep, self.target_ep, self.routes)
        self.gw_b_listener, self.gw_b_thread, self.gw_b_ep = start(self.gw_b_app)

    def tearDown(self):
        for listener, thread in (
                (self.gw_a_listener, self.gw_a_thread),
                (self.gw_b_listener, self.gw_b_thread)):
            stop(listener, thread)
        stop(self.target_listener, self.target_thread)
        stop(self.source_listener, self.source_thread)

    def _move_north_to_target(self):
        status, body = request(self.gw_a_ep, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, body)
        self.assertEqual(body['owner'], 'target')

    def test_healthy_south_meets_budgets_while_target_stalled(self):
        self._move_north_to_target()
        self.target_app.arm()
        # Four north receipts park on the stalled target; four south receipts
        # (slow but healthy ~70ms round trips) must keep flowing.
        for i in range(4):
            status, body = request(
                self.gw_a_ep, 'PUT', f'/intake/north-load-{i}',
                {'channel': 'north', 'event': f'ln{i}', 'value': 100 + i})
            self.assertEqual((status, body), (202, {'state': 'pending'}))

        south = []
        for i in range(4):
            gateway = self.gw_a_ep if i % 2 == 0 else self.gw_b_ep
            doc = {'channel': 'south', 'event': f'ls{i}', 'value': 200 + i}
            t0 = time.monotonic()
            status, body = request(gateway, 'PUT', f'/intake/south-load-{i}', doc)
            accepted_at = time.monotonic()
            self.assertEqual((status, body), (202, {'state': 'pending'}))
            self.assertLess(accepted_at - t0, 1.5)
            south.append((i, gateway, doc, accepted_at))

        for i, gateway, doc, accepted_at in south:
            _, body = wait_state(gateway, f'south-load-{i}', 'stored', timeout=5)
            settled_at = time.monotonic()
            self.assertEqual(body, {'state': 'stored'})
            self.assertLess(settled_at - accepted_at, 1.5,
                            f'south {i} terminal too slow')
            value = wait_event_value(
                self.gw_b_ep, 'south', f'ls{i}', doc['value'], timeout=5)
            readable_at = time.monotonic()
            self.assertLess(readable_at - accepted_at, 1.5,
                            f'south {i} read too slow')
            self.assertEqual(value['owner'], 'source')

        # The parked north receipts are still pending and did not block.
        for i in range(4):
            status, body = request(self.gw_b_ep, 'GET', f'/intake/north-load-{i}')
            self.assertEqual((status, body), (202, {'state': 'pending'}))

        # Once the target answers again the parked chain completes.
        self.target_app.resume()
        for i in range(4):
            wait_state(self.gw_a_ep, f'north-load-{i}', 'stored', timeout=10)

    def test_full_acceptance_crash_window_and_reopen_from_three_disks(self):
        # north is already served by target; old=7 was written via the ordinary
        # entry point before the pause.
        self._move_north_to_target()
        status, body = request(self.gw_a_ep, 'PUT', '/channels/north/old', 7)
        self.assertEqual((status, body), (200, {'owner': 'target', 'result': 7}))

        # Swap the plain stall target for the crash-window fixture behavior by
        # arming the existing StallTarget gate for the pause phase; the precise
        # commit-without-ack window is exercised with a dedicated target in the
        # separate crash test below. Here use the gate to hold target traffic.
        self.target_app.arm()

        tickets = [
            ('acc-n1', {'channel': 'north', 'event': 'n', 'value': 11}),
            ('acc-n2', {'channel': 'north', 'event': 'n', 'value': 99}),
            ('acc-old', {'channel': 'north', 'event': 'old', 'value': 7}),
            ('acc-s', {'channel': 'south', 'event': 's', 'value': 12}),
        ]
        south_accepted_at = None
        for ticket, doc in tickets:
            t0 = time.monotonic()
            status, body = request(self.gw_a_ep, 'PUT', f'/intake/{ticket}', doc, timeout=10)
            self.assertEqual((status, body), (202, {'state': 'pending'}), (ticket, status, body))
            self.assertLess(time.monotonic() - t0, 1.5)
            if ticket == 'acc-s':
                south_accepted_at = time.monotonic()

        # South must reach stored and be readable on time while target paused.
        status, body = wait_state(self.gw_b_ep, 'acc-s', 'stored', timeout=5)
        self.assertEqual((status, body), (200, {'state': 'stored'}))
        self.assertLess(time.monotonic() - south_accepted_at, 1.5)
        wait_event_value(self.gw_b_ep, 'south', 's', 12, timeout=5, owner='source')
        self.assertLess(time.monotonic() - south_accepted_at, 1.5)

        # Release the target and let the north chain settle normally, then
        # reopen both gateways onto the same routing disk: terminal states are
        # durable and survive the restart.
        self.target_app.resume()
        expected = [('acc-n1', 'stored'), ('acc-n2', 'conflict'), ('acc-old', 'duplicate')]
        for ticket, state in expected:
            wait_state(self.gw_a_ep, ticket, state, timeout=12)

        stop(self.gw_a_listener, self.gw_a_thread)
        stop(self.gw_b_listener, self.gw_b_thread)

        with running(Router(self.source_ep, self.target_ep, self.routes)) as reopened_a, \
                running(Router(self.source_ep, self.target_ep, self.routes)) as reopened_b:
            for ticket, state in expected:
                status, body = request(reopened_b, 'GET', f'/intake/{ticket}')
                self.assertEqual((status, body), (200, {'state': state}), ticket)
            self.assertEqual(
                request(reopened_b, 'GET', '/channels/north/n'),
                (200, {'owner': 'target', 'result': 11}))
            self.assertEqual(
                request(reopened_b, 'GET', '/channels/north/old'),
                (200, {'owner': 'target', 'result': 7}))
            self.assertEqual(
                request(reopened_b, 'GET', '/channels/south/s'),
                (200, {'owner': 'source', 'result': 12}))


class IntakeCrashWindowAcceptanceTests(unittest.TestCase):
    """The exact q005 acceptance choreography with a commit/no-ack target."""

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_app = Node(self.root / 'source.sqlite')
        self.source_listener, self.source_thread, self.source_ep = start(self.source_app)
        self.target_app = CrashWindowTarget(self.root / 'target.sqlite')
        self.target_listener, self.target_thread, self.target_ep = start(self.target_app)
        self.routes = self.root / 'routes.sqlite'
        self.gw_a_app = Router(self.source_ep, self.target_ep, self.routes)
        self.gw_a_listener, self.gw_a_thread, self.gw_a_ep = start(self.gw_a_app)
        self.gw_b_app = Router(self.source_ep, self.target_ep, self.routes)
        self.gw_b_listener, self.gw_b_thread, self.gw_b_ep = start(self.gw_b_app)

    def tearDown(self):
        try:
            self.target_app.release_ack_hold()
            self.target_app.resume_pause()
        except Exception:
            pass
        for listener, thread in (
                (self.gw_a_listener, self.gw_a_thread),
                (self.gw_b_listener, self.gw_b_thread)):
            stop(listener, thread)
        stop(self.target_listener, self.target_thread)
        stop(self.source_listener, self.source_thread)

    def test_acceptance_crash_between_commit_and_ack_then_reopen(self):
        # Setup: north authoritative at target, old=7 via the ordinary entry.
        status, body = request(self.gw_a_ep, 'POST', '/move/north', timeout=15)
        self.assertEqual(status, 200, body)
        self.assertEqual(body['owner'], 'target')
        status, body = request(self.gw_a_ep, 'PUT', '/channels/north/old', 7)
        self.assertEqual((status, body), (200, {'owner': 'target', 'result': 7}))

        # Make target unresponsive, then take the four receipts in order.
        self.target_app.arm_pause()
        tickets = [
            ('ticket-n1', {'channel': 'north', 'event': 'n', 'value': 11}),
            ('ticket-n2', {'channel': 'north', 'event': 'n', 'value': 99}),
            ('ticket-old', {'channel': 'north', 'event': 'old', 'value': 7}),
            ('ticket-s', {'channel': 'south', 'event': 's', 'value': 12}),
        ]
        south_accepted_at = None
        for ticket, doc in tickets:
            status, body = request(self.gw_a_ep, 'PUT', f'/intake/{ticket}', doc, timeout=10)
            self.assertEqual((status, body), (202, {'state': 'pending'}), ticket)
            if ticket == 'ticket-s':
                south_accepted_at = time.monotonic()

        # Keep target paused until the south receipt and sample are delivered
        # on time through the healthy source.
        status, body = wait_state(self.gw_b_ep, 'ticket-s', 'stored', timeout=5)
        self.assertEqual((status, body), (200, {'state': 'stored'}))
        self.assertLess(time.monotonic() - south_accepted_at, 1.5)
        wait_event_value(self.gw_b_ep, 'south', 's', 12, timeout=5, owner='source')
        self.assertLess(time.monotonic() - south_accepted_at, 1.5)
        self.assertFalse(self.target_app.pause_gate.is_set())

        # Let target actually write the first n (durable commit + evidence),
        # but hold the write answer; then kill both gateways before the ack
        # reaches any gateway.
        self.target_app.arm_ack_hold()
        self.target_app.resume_pause()
        self.assertTrue(self.target_app.n_committed.wait(5),
                        'target never committed the head n write')
        stop(self.gw_a_listener, self.gw_a_thread)
        stop(self.gw_b_listener, self.gw_b_thread)
        self.target_app.release_ack_hold()

        # Reopen two gateways onto the three original data disks and check
        # from the other gateway (gw_b's replacement).
        reopen_started = time.monotonic()
        with running(Router(self.source_ep, self.target_ep, self.routes)) as other_a, \
                running(Router(self.source_ep, self.target_ep, self.routes)) as other_b:
            expected = [
                ('ticket-n1', 'stored'),
                ('ticket-n2', 'conflict'),
                ('ticket-old', 'duplicate'),
            ]
            for ticket, state in expected:
                status, body = wait_state(other_b, ticket, state, timeout=12)
                self.assertEqual((status, body), (200, {'state': state}), ticket)
            self.assertLess(time.monotonic() - reopen_started, 8.0)

            # Ordinary reads still show exactly the accepted values.
            self.assertEqual(
                request(other_b, 'GET', '/channels/north/n'),
                (200, {'owner': 'target', 'result': 11}))
            self.assertEqual(
                request(other_b, 'GET', '/channels/north/old'),
                (200, {'owner': 'target', 'result': 7}))
            self.assertEqual(
                request(other_b, 'GET', '/channels/south/s'),
                (200, {'owner': 'source', 'result': 12}))

            # Same-id retry retrieves the original terminal state/code;
            # changed content still 409 and appends nothing.
            retry_specs = [
                ('ticket-n1', tickets[0][1], 'stored'),
                ('ticket-n2', tickets[1][1], 'conflict'),
                ('ticket-old', tickets[2][1], 'duplicate'),
            ]
            for ticket, doc, state in retry_specs:
                status, body = request(other_b, 'PUT', f'/intake/{ticket}', doc)
                self.assertEqual((status, body), (200, {'state': state}), ticket)
                changed = dict(doc)
                changed['value'] += 1
                status, body = request(other_b, 'PUT', f'/intake/{ticket}', changed)
                self.assertEqual(status, 409, (ticket, status, body))

        # The station disks carry the exact attribution: the head ticket has
        # its creating evidence with value 11; the pre-existing old=7 ticket
        # has no evidence row and must remain a duplicate.
        with sqlite3.connect(self.root / 'target.sqlite') as conn:
            records = dict(conn.execute(
                'SELECT ticket, value FROM intake_records').fetchall())
            north = dict(conn.execute(
                'SELECT id, value FROM events WHERE channel=\'north\'').fetchall())
        self.assertEqual(records.get('ticket-n1'), 11)
        self.assertNotIn('ticket-old', records)
        self.assertEqual(north.get('n'), 11)
        self.assertEqual(north.get('old'), 7)


if __name__ == '__main__':
    unittest.main()
