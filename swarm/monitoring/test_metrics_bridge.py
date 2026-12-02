import http.client
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import metrics_bridge as bridge


class Upstream(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200 if self.path == '/metrics' else 404)
        self.send_header('Content-Type', 'text/plain; version=0.0.4')
        self.end_headers()
        self.wfile.write(b'metricflow_events_processed_total 42\n')


class BridgeTests(unittest.TestCase):
    def setUp(self):
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), bridge.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def get(self, path):
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        try:
            conn.request('GET', path)
            res = conn.getresponse()
            return res.status, res.read()
        finally:
            conn.close()

    @patch.object(bridge, 'task_ips', return_value=['10.0.0.2', '10.0.0.3'])
    def test_discovery(self, _):
        code, body = self.get('/discovery')
        self.assertEqual(code, 200)
        groups = json.loads(body)
        self.assertEqual([g['targets'] for g in groups], [['10.0.0.2:8080'], ['10.0.0.3:8080']])
        self.assertEqual(groups[1]['labels']['__meta_metricflow_path'], '/task/10.0.0.3/metrics')

    @patch.object(bridge, 'task_ips', return_value=[])
    def test_empty_discovery(self, _):
        self.assertEqual(self.get('/discovery'), (200, b'[]'))

    @patch.object(bridge, 'task_ips', return_value=['10.0.0.2'])
    def test_forbidden_target(self, _):
        self.assertEqual(self.get('/task/169.254.169.254/metrics')[0], 404)
        self.assertEqual(self.get('/task/10.0.0.2/admin')[0], 404)

    def test_health(self):
        self.assertEqual(self.get('/healthz'), (200, b'ok\n'))

    @patch.object(bridge, 'task_ips', side_effect=OSError('DNS failed'))
    def test_dns_failure(self, _):
        self.assertEqual(self.get('/discovery')[0], 503)

    def test_proxy(self):
        upstream = ThreadingHTTPServer(('127.0.0.1', 0), Upstream)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        self.addCleanup(upstream.server_close)
        self.addCleanup(upstream.shutdown)
        original = bridge.Handler.proxy
        def local_proxy(handler, host, port):
            self.assertEqual((host, port), ('10.0.0.2', 8080))
            original(handler, '127.0.0.1', upstream.server_port)
        with patch.object(bridge, 'task_ips', return_value=['10.0.0.2']), patch.object(bridge.Handler, 'proxy', local_proxy):
            self.assertEqual(self.get('/task/10.0.0.2/metrics'), (200, b'metricflow_events_processed_total 42\n'))


if __name__ == '__main__':
    unittest.main()
