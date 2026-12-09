from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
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


class HeldTarget(Node):
    """Target whose channel snapshot push blocks, while reads stay available."""

    def __init__(self, path, entered, release):
        super().__init__(path)
        self.entered, self.release = entered, release

    def dispatch(self, method, path, data):
        if (method, path) == ('PUT', '/channels/north'):
            self.entered.set()
            if not self.release.wait(3):
                raise TimeoutError('fixture did not release drain push')
        return super().dispatch(method, path, data)


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.entered, self.release = Event(), Event()
        self.source = self.enterContext(running(Node(self.root / 'source.sqlite')))
        self.target = self.enterContext(running(HeldTarget(self.root / 'target.sqlite', self.entered, self.release)))
        self.routes = self.root / 'routes.sqlite'
        self.router = self.enterContext(running(Router(self.source, self.target, self.routes)))

    def test_writes_continue_while_drain_is_blocked(self):
        self.assertEqual(request(self.router, 'PUT', '/channels/north/early', 3)[0], 200)
        with ThreadPoolExecutor(1) as pool:
            result = pool.submit(request, self.router, 'POST', '/move/north')
            try:
                self.assertTrue(self.entered.wait(2))
                # The other channel never participates in the handoff.
                self.assertEqual(request(self.router, 'PUT', '/channels/south/parallel', 7),
                                 (200, {'owner': 'source', 'result': 7}))
            finally:
                self.release.set()
            self.assertEqual(result.result(timeout=4), (200, {'owner': 'target', 'copied': 1}))
        self.assertEqual(request(self.router, 'PUT', '/channels/north/late', 8), (200, {'owner': 'target', 'result': 8}))
        self.assertEqual(request(self.source, 'GET', '/channels/north'), (200, {'early': 3}))

    def test_target_conflict_keeps_channel_on_source(self):
        self.release.set()
        request(self.router, 'PUT', '/channels/north/same', 5)
        request(self.target, 'PUT', '/channels/north/same', 7)
        self.assertEqual(request(self.router, 'POST', '/move/north'), (409, {'error': 'target has divergent events'}))
        self.assertEqual(request(self.router, 'GET', '/channels/north/same'), (200, {'owner': 'source', 'result': 5}))

    def test_route_persists_and_exact_retries_remain_idempotent(self):
        self.release.set()
        request(self.router, 'PUT', '/channels/north/a', 10)
        self.assertEqual(request(self.router, 'POST', '/move/north')[0], 200)
        with running(Router(self.source, self.target, self.routes)) as reopened:
            self.assertEqual(request(reopened, 'PUT', '/channels/north/a', 10), (200, {'owner': 'target', 'result': 10}))
            self.assertEqual(request(reopened, 'PUT', '/channels/north/a', 11)[0], 409)
            self.assertEqual(request(reopened, 'POST', '/move/north'), (200, {'owner': 'target'}))
