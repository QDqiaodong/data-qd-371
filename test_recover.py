"""Disaster-recovery acceptance tests for a lost shared routing database.

The scenario mirrors the operator runbook:

* ``north`` has cut over to the target while ``south`` stays on the source.
* Samples exist on both sides of the cutover and a pair batch has committed.
* A second pair leaves a durable leg on only one station before the target
  stalls and the saga aborts, and the shared routing disk is replaced.
* Recovery first runs with the target unreachable, then again once it returns.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
import time
import unittest

from channels import Node, Router, request, server


def start(app, port=0):
    listener = server(app, port=port)
    thread = Thread(target=listener.serve_forever, kwargs={'poll_interval': 0.02})
    thread.start()
    return listener, thread, f'127.0.0.1:{listener.server_port}'


def stop(listener, thread):
    listener.shutdown()
    listener.server_close()
    thread.join(timeout=3)


class StallingNode(Node):
    """Station that holds one request open until released."""

    def __init__(self, path):
        super().__init__(path)
        self.blocked_path = None
        self.entered = Event()
        self.release = Event()
        self.release.set()

    def arm(self, path):
        self.blocked_path = path
        self.entered.clear()
        self.release.clear()

    def dispatch(self, method, path, data):
        if path == self.blocked_path and not self.release.is_set():
            self.entered.set()
            self.release.wait()
            raise OSError('station restarting before an answer was sent')
        return super().dispatch(method, path, data)


class CrashAfterCommitRouter(Router):
    """A gateway that dies after a pair durably commits but before answering.

    Both legs and their evidence are already on the stations, the job row is
    still leased, and no success body is ever returned: the precise unknown-
    result case recovery must be able to rebuild as a committed batch.
    """

    def __init__(self, *args, crash_batches=(), **kwargs):
        super().__init__(*args, **kwargs)
        self.crash_batches = tuple(crash_batches)

    def put_pair(self, batch, data):
        result = super().put_pair(batch, data)
        if batch in self.crash_batches:
            raise OSError('gateway killed after commit, before response')
        return result


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_path = self.root / 'source.sqlite'
        self.target_path = self.root / 'target.sqlite'
        self.route_path = self.root / 'routes.sqlite'

        self.source_app = StallingNode(self.source_path)
        self.source_listener, self.source_thread, self.source_ep = start(
            self.source_app)
        self.target_app = StallingNode(self.target_path)
        self.target_listener, self.target_thread, self.target_ep = start(
            self.target_app)
        self.target_port = self.target_listener.server_port

        self._routers = []
        self.gateway_a = self._start_router()
        self.gateway_b = self._start_router()

    @contextmanager
    def router_context(self, route_path=None, router_cls=Router, **kwargs):
        app = router_cls(self.source_ep, self.target_ep,
                         route_path or self.route_path, **kwargs)
        listener, thread, endpoint = start(app)
        try:
            yield endpoint
        finally:
            stop(listener, thread)

    def _start_router(self, router_cls=Router, **kwargs):
        app = router_cls(self.source_ep, self.target_ep, self.route_path, **kwargs)
        listener, thread, endpoint = start(app)
        self._routers.append((listener, thread))
        return endpoint

    def _stop_routers(self):
        for listener, thread in self._routers:
            stop(listener, thread)
        self._routers.clear()

    def tearDown(self):
        self._stop_routers()
        stop(self.target_listener, self.target_thread)
        stop(self.source_listener, self.source_thread)

    def _replace_route_disk(self):
        for suffix in ('', '-wal', '-shm'):
            sidecar = Path(str(self.route_path) + suffix)
            if sidecar.exists():
                sidecar.unlink()
        self.assertFalse(self.route_path.exists())

    def _kill_target(self):
        stop(self.target_listener, self.target_thread)
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            try:
                request(self.target_ep, 'GET', '/diag/info', timeout=0.2)
            except OSError:
                return
            time.sleep(0.02)

    def _restart_target(self):
        listener = thread = None
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                listener, thread, _ = start(StallingNode(self.target_path),
                                            port=self.target_port)
                break
            except OSError:
                time.sleep(0.05)
        if listener is None:
            self.fail('target port did not free up')
        self.target_listener, self.target_thread = listener, thread
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                if request(self.target_ep, 'GET', '/diag/info', timeout=0.2)[0] == 200:
                    return
            except OSError:
                time.sleep(0.05)
        self.fail('target did not come back')

    # ------------------------------------------------------------------ runbook

    def test_full_recovery_runbook(self):
        # Samples on both sides of the north cutover.
        self.assertEqual(request(self.gateway_a, 'PUT', '/channels/north/pre', 1)[0], 200)
        self.assertEqual(request(self.gateway_a, 'POST', '/move/north')[1]['owner'], 'target')
        self.assertEqual(request(self.gateway_b, 'PUT', '/channels/north/post', 2),
                         (200, {'owner': 'target', 'result': 2}))
        # South never moves.
        self.assertEqual(request(self.gateway_a, 'PUT', '/channels/south/s0', 9),
                         (200, {'owner': 'source', 'result': 9}))

        # A fully committed pair, one leg per station after the cutover.
        pair_one = {'north': {'p1n': 101}, 'south': {'p1s': 201}}
        self.assertEqual(request(self.gateway_a, 'PUT', '/pairs/pair-one', pair_one),
                         (200, pair_one))

        # A pre-existing same-value north sample that the half batch will join.
        self.assertEqual(request(self.gateway_b, 'PUT', '/channels/north/shared', 7),
                         (200, {'owner': 'target', 'result': 7}))

        # The second pair durably commits its north leg (to the target), then
        # its south leg stalls on the source.  The saga exhausts its retry
        # budget and answers 503 without ever writing the south leg.  The
        # target station then goes fully offline, leaving only its north leg.
        pair_two = {'north': {'shared': 7}, 'south': {'p2s': 202}}
        self.source_app.arm('/channels/south/p2s')
        status, _ = request(self.gateway_a, 'PUT', '/pairs/pair-two', pair_two)
        self.assertEqual(status, 503)
        self.source_app.entered.wait(2)
        self.source_app.release.set()
        self._kill_target()

        # Both gateway processes reopen later onto a replacement routing disk.
        self._stop_routers()
        self._replace_route_disk()

        with self.router_context() as gw_a, self.router_context() as gw_b:
            # Before recovery the replacement disk must not guess authority.
            self.assertEqual(request(gw_a, 'GET', '/channels/south/s0')[0], 503)

            status, ownership = request(gw_a, 'POST', '/recover')
            self.assertEqual(status, 200)
            self.assertEqual(ownership, {'north': None, 'south': 'source'})
            # Idempotent and identical from either gateway.
            self.assertEqual(request(gw_b, 'POST', '/recover'), (200, ownership))

            # North's owner cannot be confirmed while the target is silent,
            # even though the source holds a full old copy.
            self.assertEqual(request(gw_a, 'GET', '/channels/north/pre')[0], 503)
            self.assertEqual(request(gw_b, 'GET', '/channels/north')[0], 503)
            self.assertEqual(request(gw_a, 'PUT', '/channels/north/never', 3)[0], 503)
            # Pair and migration traffic needs both stations.
            self.assertEqual(request(gw_a, 'GET', '/pairs/pair-one')[0], 503)
            self.assertEqual(request(gw_a, 'POST', '/move/south')[0], 503)

            # The healthy south owner keeps full single-event semantics.
            self.assertEqual(request(gw_b, 'GET', '/channels/south/s0'),
                             (200, {'owner': 'source', 'result': 9}))
            self.assertEqual(request(gw_b, 'PUT', '/channels/south/s0', 9),
                             (200, {'owner': 'source', 'result': 9}))
            self.assertEqual(request(gw_b, 'PUT', '/channels/south/s0', 10)[0], 409)

            # Eight concurrent healthy-channel PUTs inside the 1.5s budget,
            # each timed from request issue to a fully read response body.
            def write_one(index):
                started = time.monotonic()
                answer = request(gw_a if index % 2 else gw_b, 'PUT',
                                 f'/channels/south/h{index}', 300 + index)
                return answer, time.monotonic() - started

            with ThreadPoolExecutor(8) as pool:
                outcomes = [pool.submit(write_one, i) for i in range(8)]
                observed = [future.result(timeout=3) for future in outcomes]
            for answer, _ in observed:
                status, body = answer
                self.assertEqual(status, 200)
                self.assertEqual(body['owner'], 'source')
            self.assertLess(max(elapsed for _, elapsed in observed), 1.5)

            # Bring the target back and recover again.
            self._restart_target()
            started = time.monotonic()
            status, ownership = request(gw_b, 'POST', '/recover')
            self.assertEqual(status, 200)
            self.assertLess(time.monotonic() - started, 5.0)
            self.assertEqual(ownership, {'north': 'target', 'south': 'source'})
            self.assertEqual(request(gw_a, 'POST', '/recover'), (200, ownership))

            for gateway in (gw_a, gw_b):
                # Authority on both gateways.
                self.assertEqual(request(gateway, 'GET', '/channels/north')[1]['owner'],
                                 'target')
                self.assertEqual(request(gateway, 'GET', '/channels/south')[1]['owner'],
                                 'source')
                # Samples from both sides of the cutover, via original entries.
                self.assertEqual(request(gateway, 'GET', '/channels/north/pre'),
                                 (200, {'owner': 'target', 'result': 1}))
                self.assertEqual(request(gateway, 'GET', '/channels/north/post'),
                                 (200, {'owner': 'target', 'result': 2}))
                self.assertEqual(request(gateway, 'GET', '/channels/south/s0'),
                                 (200, {'owner': 'source', 'result': 9}))
                # Healthy-channel writes made during the outage survived.
                for index in range(8):
                    self.assertEqual(request(gateway, 'GET', f'/channels/south/h{index}'),
                                     (200, {'owner': 'source', 'result': 300 + index}))
                # The committed pair is readable from its original entry point.
                self.assertEqual(request(gateway, 'GET', '/pairs/pair-one'),
                                 (200, pair_one))

            # Pair idempotency and conflict rules after recovery.
            self.assertEqual(request(gw_a, 'PUT', '/pairs/pair-one', pair_one),
                             (200, pair_one))
            changed = {'north': {'p1n': 102}, 'south': {'p1s': 201}}
            self.assertEqual(request(gw_b, 'PUT', '/pairs/pair-one', changed)[0], 409)

            # The half batch never committed: 404, its new sample is not
            # gateway-readable and no longer occupies event capacity.
            self.assertEqual(request(gw_a, 'GET', '/pairs/pair-two')[0], 404)
            self.assertEqual(request(gw_a, 'GET', '/channels/south/p2s')[0], 404)
            # The pre-existing same-value sample the half batch joined is safe.
            self.assertEqual(request(gw_a, 'GET', '/channels/north/shared'),
                             (200, {'owner': 'target', 'result': 7}))

            # Resubmitting the half batch with its original ID now commits.
            self.assertEqual(request(gw_b, 'PUT', '/pairs/pair-two', pair_two),
                             (200, pair_two))
            self.assertEqual(request(gw_a, 'GET', '/pairs/pair-two'), (200, pair_two))
            self.assertEqual(request(gw_a, 'GET', '/channels/south/p2s'),
                             (200, {'owner': 'source', 'result': 202}))

            north = request(gw_a, 'GET', '/channels/north')[1]['result']
            south = request(gw_a, 'GET', '/channels/south')[1]['result']
            self.assertLessEqual(len(north), 512)
            self.assertLessEqual(len(south), 512)

    def test_unknown_result_batch_that_actually_committed_is_rebuilt(self):
        # Both legs durably commit, then the gateway dies before returning the
        # success body.  Recovery must rebuild it as a committed two-leg batch.
        pair = {'north': {'qn': 55}, 'south': {'qs': 66}}
        gateway = self._start_router(CrashAfterCommitRouter, crash_batches=('quiet',))
        status, body = request(gateway, 'PUT', '/pairs/quiet', pair)
        self.assertEqual(status, 503)
        self.assertIn('unavailable', body['error'])
        # No answer was ever delivered, yet both legs and their evidence
        # persisted.  Without a cutover both channels are source-owned, so the
        # two legs live on the source station.
        records = request(self.source_ep, 'GET', '/pair-records')[1]
        self.assertEqual(set(records['quiet']), {'north', 'south'})
        self.assertEqual(records['quiet']['south'],
                         {'channel': 'south', 'event': 'qs', 'value': 66,
                          'doc': '{"north":{"qn":55},"south":{"qs":66}}'})
        self.assertEqual(request(self.source_ep, 'GET', '/channels/north/qn'),
                         (200, 55))
        self.assertEqual(request(self.source_ep, 'GET', '/channels/south/qs'),
                         (200, 66))

        self._stop_routers()
        self._replace_route_disk()
        with self.router_context() as gw:
            self.assertEqual(request(gw, 'POST', '/recover'),
                             (200, {'north': 'source', 'south': 'source'}))
            self.assertEqual(request(gw, 'GET', '/pairs/quiet'), (200, pair))
            # Retrying the same batch is the idempotent success, not a duplicate.
            self.assertEqual(request(gw, 'PUT', '/pairs/quiet', pair), (200, pair))

    def test_nonempty_station_and_new_route_disk_gate_until_recover(self):
        self.assertEqual(request(self.gateway_a, 'PUT', '/channels/south/kept', 4)[0], 200)
        self._stop_routers()
        self._replace_route_disk()
        with self.router_context() as gw_a, self.router_context() as gw_b:
            self.assertEqual(request(gw_a, 'GET', '/channels/south/kept')[0], 503)
            status, ownership = request(gw_b, 'POST', '/recover')
            self.assertEqual((status, ownership),
                             (200, {'north': 'source', 'south': 'source'}))
            self.assertEqual(request(gw_a, 'GET', '/channels/south/kept'),
                             (200, {'owner': 'source', 'result': 4}))

    def test_divergent_channel_stays_undecided_and_unserveable(self):
        # The same event with different values cannot be reconciled.
        request(self.source_ep, 'PUT', '/channels/north/x', 1)
        request(self.target_ep, 'PUT', '/channels/north/x', 2)
        self._stop_routers()
        self._replace_route_disk()
        with self.router_context() as gw:
            status, ownership = request(gw, 'POST', '/recover')
            self.assertEqual(status, 200)
            self.assertIsNone(ownership['north'])
            self.assertEqual(ownership['south'], 'source')
            # Even with both stations reachable, the divergent channel is 503.
            self.assertEqual(request(gw, 'GET', '/channels/north/x')[0], 503)
            self.assertEqual(request(gw, 'PUT', '/channels/north/y', 3)[0], 503)
            # The healthy other channel is unaffected.
            self.assertEqual(request(gw, 'GET', '/channels/south')[1]['owner'],
                             'source')

    def test_recovery_with_both_stations_down_reports_null(self):
        self.assertEqual(request(self.gateway_a, 'PUT', '/channels/south/kept', 4)[0], 200)
        self._stop_routers()
        self._replace_route_disk()
        stop(self.source_listener, self.source_thread)
        stop(self.target_listener, self.target_thread)
        try:
            with self.router_context() as gw:
                status, ownership = request(gw, 'POST', '/recover')
                self.assertEqual(status, 200)
                self.assertEqual(ownership, {'north': None, 'south': None})
                self.assertEqual(request(gw, 'GET', '/channels/south/kept')[0], 503)
        finally:
            # Rebind stations so tearDown can close them cleanly.
            self.source_listener, self.source_thread, self.source_ep = start(
                StallingNode(self.source_path))
            self.target_listener, self.target_thread, self.target_ep = start(
                StallingNode(self.target_path), port=self.target_port)


if __name__ == '__main__':
    unittest.main()
