"""Two-gateway online cutover acceptance tests over loopback HTTP."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
import time
import unittest

from channels import Node, Router, request, server


@contextmanager
def running(app):
    with server(app) as listener:
        t = Thread(target=listener.serve_forever, kwargs={'poll_interval': 0.02})
        t.start()
        try:
            yield f'127.0.0.1:{listener.server_port}'
        finally:
            listener.shutdown()
            t.join(timeout=3)


class FlakyTarget(Node):
    """Target node that can stop responding and later simulate an outage."""

    def __init__(self, path):
        super().__init__(path)
        self.entered = Event()
        self.release = Event()
        self.release.set()       # an open gate means traffic flows
        self.dead = False

    def arm(self):
        """Close the gate, starting a fresh stall window."""
        self.entered.clear()
        self.release.clear()

    def resume(self):
        """Open the gate so held requests complete and the move can commit."""
        self.release.set()

    def dispatch(self, method, path, data):
        # While paused, every north contact blocks: the copying probe and each
        # drain attempt.  The handoff therefore cannot commit until resume().
        if path == '/channels/north' and not self.release.is_set():
            self.entered.set()
            self.release.wait()
        if self.dead and not path.startswith(('/fence/', '/unfence/')):
            raise OSError('target restarting')
        return super().dispatch(method, path, data)


class TwoGatewayTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source_ep = self.enterContext(running(Node(self.root / 'source.sqlite')))
        self.target_app = FlakyTarget(self.root / 'target.sqlite')
        self.target_ep = self.enterContext(running(self.target_app))
        self.routes = self.root / 'routes.sqlite'
        self.gateway_a = self.enterContext(
            running(Router(self.source_ep, self.target_ep, self.routes)))
        self.gateway_b = self.enterContext(
            running(Router(self.source_ep, self.target_ep, self.routes)))

    def move(self, gateway, channel):
        return request(gateway, 'POST', f'/move/{channel}')

    # The end-to-end acceptance scenario from the specification.
    def test_stalled_target_cutover_with_two_gateways(self):
        # early=3 before the migration starts.
        status, body = request(self.gateway_a, 'PUT', '/channels/north/early', 3)
        self.assertEqual((status, body), (200, {'owner': 'source', 'result': 3}))

        # Gateway A starts the migration while the target holds every response.
        self.target_app.arm()
        with ThreadPoolExecutor(1) as pool:
            moving = pool.submit(self.move, self.gateway_a, 'north')
            self.assertTrue(self.target_app.entered.wait(2))

            confirmed = {'early': (3, 'source')}
            timings = []

            def timed_put(gateway, path, sample):
                started = time.monotonic()
                answer = request(gateway, 'PUT', path, sample)
                timings.append(time.monotonic() - started)
                return answer

            with ThreadPoolExecutor(8) as writers:
                # New events through different gateways while target is silent.
                futures = {
                    'a': writers.submit(timed_put, self.gateway_a, '/channels/north/a', 11),
                    'b': writers.submit(timed_put, self.gateway_b, '/channels/north/b', 12),
                    # Exact retry and conflicting retry of an existing identity.
                    'retry-ok': writers.submit(timed_put, self.gateway_b,
                                               '/channels/north/early', 3),
                    'retry-bad': writers.submit(timed_put, self.gateway_a,
                                                '/channels/north/early', 999),
                    # South keeps ingesting independently of the north move.
                    'south-1': writers.submit(timed_put, self.gateway_a,
                                              '/channels/south/s1', 30),
                    'south-2': writers.submit(timed_put, self.gateway_b,
                                              '/channels/south/s2', 31),
                }
                # While the target is still silent these must all be served by
                # the source; the handoff cannot commit until the target reads.
                self.assertEqual(futures['a'].result(timeout=2),
                                 (200, {'owner': 'source', 'result': 11}))
                self.assertEqual(futures['b'].result(timeout=2),
                                 (200, {'owner': 'source', 'result': 12}))
                self.assertEqual(futures['retry-ok'].result(timeout=2),
                                 (200, {'owner': 'source', 'result': 3}))
                self.assertEqual(futures['retry-bad'].result(timeout=2)[0], 409)

                # More concurrent traffic still while the target is silent.
                burst = [writers.submit(timed_put, self.gateway_a if i % 2 else self.gateway_b,
                                        f'/channels/north/burst-{i}', 100 + i) for i in range(4)]
                for i, future in enumerate(burst):
                    self.assertEqual(future.result(timeout=2),
                                     (200, {'owner': 'source', 'result': 100 + i}))
                    confirmed[f'burst-{i}'] = (100 + i, 'source')

                # The target only starts answering after every held write.
                self.target_app.resume()

            status, south_one = futures['south-1'].result(timeout=2)
            status_two, south_two = futures['south-2'].result(timeout=2)
            self.assertEqual(status, 200)
            self.assertEqual(south_one['owner'], 'source')
            self.assertEqual(status_two, 200)
            self.assertEqual(south_two['owner'], 'source')

            # Every single-event PUT must finish inside the 1.5s budget.
            self.assertTrue(timings)
            self.assertLess(max(timings), 1.5, max(timings))

            status, changed = moving.result(timeout=8)
            self.assertEqual(status, 200)
            self.assertEqual(changed['owner'], 'target')
            confirmed.update({'a': (11, None), 'b': (12, None)})

            # New traffic straddling the completed handoff goes to the target.
            status, late = request(self.gateway_a, 'PUT', '/channels/north/recovered', 40)
            self.assertEqual((status, late), (200, {'owner': 'target', 'result': 40}))
            confirmed['recovered'] = (40, 'target')

        # Both entry points now read the channel from the target, including
        # every event confirmed during the target's silent window.
        for gateway in (self.gateway_a, self.gateway_b):
            status, view = request(gateway, 'GET', '/channels/north')
            self.assertEqual(status, 200)
            self.assertEqual(view['owner'], 'target')
            for event, (sample, _) in confirmed.items():
                self.assertEqual(view['result'][event], sample)

        # A brand-new event written through the gateway that did not start the
        # migration lands on the target and never reaches the source.
        status, body = request(self.gateway_b, 'PUT', '/channels/north/after', 21)
        self.assertEqual((status, body), (200, {'owner': 'target', 'result': 21}))
        confirmed['after'] = (21, 'target')

        status, target_view = request(self.target_ep, 'GET', '/channels/north')
        self.assertEqual(status, 200)
        status, source_view = request(self.source_ep, 'GET', '/channels/north')
        self.assertEqual(status, 200)
        self.assertNotIn('after', source_view)
        # Item-by-item equality with every confirmed event.
        self.assertEqual(set(target_view), set(confirmed))
        for event, (sample, _) in confirmed.items():
            self.assertEqual(target_view[event], sample)

        # South never moved: full data on source, nothing on target.
        self.assertEqual(request(self.gateway_a, 'GET', '/channels/south')[1]['owner'], 'source')
        self.assertEqual(request(self.gateway_b, 'GET', '/channels/south')[1]['owner'], 'source')
        south_rows = request(self.source_ep, 'GET', '/channels/south')[1]
        self.assertEqual(set(south_rows), {'s1', 's2'})
        self.assertEqual(request(self.target_ep, 'GET', '/channels/south')[1], {})

        # Repeating a finished migration keeps reporting the target.
        self.assertEqual(self.move(self.gateway_b, 'north'),
                         (200, {'owner': 'target'}))

    def test_south_conflict_keeps_source_and_leaves_north_intact(self):
        # North already lives on the target from a prior cutover.
        request(self.gateway_a, 'PUT', '/channels/north/kept', 5)
        self.target_app.resume()
        self.assertEqual(self.move(self.gateway_a, 'north')[1]['owner'], 'target')

        request(self.gateway_b, 'PUT', '/channels/south/k', 1)
        request(self.target_ep, 'PUT', '/channels/south/k', 2)
        # Either gateway can initiate; the conflict must be visible on both.
        status, error = self.move(self.gateway_b, 'south')
        self.assertEqual(status, 409)
        self.assertEqual(error, {'error': 'target has divergent events'})

        for gateway in (self.gateway_a, self.gateway_b):
            status, body = request(gateway, 'GET', '/channels/south/k')
            self.assertEqual((status, body), (200, {'owner': 'source', 'result': 1}))
            status, body = request(gateway, 'PUT', '/channels/south/k', 1)
            self.assertEqual((status, body), (200, {'owner': 'source', 'result': 1}))
            self.assertEqual(request(gateway, 'PUT', '/channels/south/k', 9)[0], 409)
            self.assertEqual(request(gateway, 'GET', '/channels/north/kept'),
                             (200, {'owner': 'target', 'result': 5}))
        self.assertEqual(request(self.source_ep, 'GET', '/channels/south')[1], {'k': 1})

    def test_extra_target_event_is_a_conflict(self):
        self.target_app.resume()
        request(self.gateway_a, 'PUT', '/channels/south/only-source', 4)
        request(self.target_ep, 'PUT', '/channels/south/only-target', 4)
        self.assertEqual(self.move(self.gateway_a, 'south')[0], 409)
        self.assertEqual(request(self.gateway_b, 'GET', '/channels/south')[1]['owner'], 'source')

    def test_persistent_outage_returns_503_and_retry_covers_confirmed_writes(self):
        self.target_app.resume()
        request(self.gateway_a, 'PUT', '/channels/north/early', 3)
        self.target_app.dead = True
        status, error = self.move(self.gateway_a, 'north')
        self.assertEqual(status, 503)
        self.assertIn('unavailable', error['error'])
        # Ownership stays with the source on every gateway.
        for gateway in (self.gateway_a, self.gateway_b):
            self.assertEqual(request(gateway, 'GET', '/channels/north/early'),
                             (200, {'owner': 'source', 'result': 3}))
        # Writes confirmed during the failed attempt must survive the retry.
        self.assertEqual(request(self.gateway_b, 'PUT', '/channels/north/during-outage', 8),
                         (200, {'owner': 'source', 'result': 8}))
        self.target_app.dead = False
        status, changed = self.move(self.gateway_b, 'north')
        self.assertEqual(status, 200)
        self.assertEqual(changed['owner'], 'target')
        self.assertEqual(changed['copied'], 2)
        self.assertEqual(request(self.target_ep, 'GET', '/channels/north')[1],
                         {'early': 3, 'during-outage': 8})

    def test_eight_concurrent_puts_meet_latency_budget_while_copying(self):
        self.target_app.arm()
        moving = Thread(target=self.move, args=(self.gateway_a, 'north'))
        moving.start()
        self.assertTrue(self.target_app.entered.wait(2))
        try:
            def writer(index):
                started = time.monotonic()
                status, _ = request(self.gateway_a if index % 2 else self.gateway_b,
                                    'PUT', f'/channels/north/e{index}', index)
                return status, time.monotonic() - started

            with ThreadPoolExecutor(8) as pool:
                results = [pool.submit(writer, i) for i in range(8)]
                observed = [future.result(timeout=3) for future in results]
            self.assertTrue(all(status == 200 for status, _ in observed))
            self.assertLess(max(elapsed for _, elapsed in observed), 1.5)
        finally:
            self.target_app.resume()
            moving.join(timeout=8)

    def test_no_loss_or_duplication_under_concurrent_cross_gateway_load(self):
        self.target_app.resume()

        def writer(gateway, base):
            accepted = {}
            for i in range(25):
                event, sample = f'w{base}-{i}', base * 1000 + i
                status, body = request(gateway, 'PUT', f'/channels/north/{event}', sample)
                if status == 200:
                    accepted[event] = (sample, body['owner'])
            return accepted

        with ThreadPoolExecutor(4) as pool:
            loads = [pool.submit(writer, self.gateway_a if i % 2 else self.gateway_b, i)
                     for i in range(4)]
            time.sleep(0.02)
            moved = pool.submit(self.move, self.gateway_b, 'north')
            accepted = {}
            for task in loads:
                accepted.update(task.result(timeout=10))
            self.assertEqual(moved.result(timeout=8)[0], 200)

        # Every confirmed event is present at the target with the exact value;
        # the source must contain only the subset it owned at handoff.
        target_rows = request(self.target_ep, 'GET', '/channels/north')[1]
        source_rows = request(self.source_ep, 'GET', '/channels/north')[1]
        for event, (sample, _) in accepted.items():
            self.assertEqual(target_rows.get(event), sample)
        self.assertEqual(set(source_rows),
                         {event for event, (_, owner) in accepted.items() if owner == 'source'})
        # A distinct event ID is a single row, never duplicated.
        self.assertEqual(len(target_rows), len(set(target_rows)))

    def test_route_reopen_uses_committed_owner(self):
        self.target_app.resume()
        request(self.gateway_a, 'PUT', '/channels/north/a', 10)
        self.assertEqual(self.move(self.gateway_a, 'north')[0], 200)
        with running(Router(self.source_ep, self.target_ep, self.routes)) as reopened:
            self.assertEqual(request(reopened, 'PUT', '/channels/north/a', 10),
                             (200, {'owner': 'target', 'result': 10}))
            self.assertEqual(request(reopened, 'PUT', '/channels/north/a', 11)[0], 409)


if __name__ == '__main__':
    unittest.main()
