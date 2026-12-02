"""Discover Swarm tasks by DNS; expose their metrics to external Prometheus."""
import http.client
import json
import re
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def task_ips():
    try:
        return sorted({item[4][0] for item in socket.getaddrinfo(
            'tasks.metricflow_metricflow', 8080, socket.AF_INET, socket.SOCK_STREAM)})
    except socket.gaierror as exc:
        if exc.errno == socket.EAI_NONAME:
            return []
        raise


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body, content_type='text/plain; charset=utf-8'):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def proxy(self, host, port):
        conn = http.client.HTTPConnection(host, port, timeout=4)
        try:
            # Force the Prometheus text format and avoid compressed upstream data.
            conn.request('GET', '/metrics', headers={'Accept': 'text/plain; version=0.0.4'})
            res = conn.getresponse()
            body = res.read(8 * 1024 * 1024 + 1)
            if res.status != 200 or len(body) > 8 * 1024 * 1024:
                self.reply(502, b'upstream metrics unavailable\n')
                return
            self.reply(200, body, res.getheader('Content-Type', 'text/plain; version=0.0.4'))
        except (OSError, http.client.HTTPException):
            self.reply(502, b'upstream metrics unavailable\n')
        finally:
            conn.close()

    def do_GET(self):
        if self.path == '/healthz':
            self.reply(200, b'ok\n')
        elif self.path == '/discovery':
            try:
                groups = [{'targets': [f'{ip}:8080'], 'labels': {
                    '__meta_metricflow_path': f'/task/{ip}/metrics'}} for ip in task_ips()]
            except OSError:
                self.reply(503, b'DNS unavailable\n')
                return
            self.reply(200, json.dumps(groups).encode(), 'application/json')
        elif self.path == '/redis/metrics':
            self.proxy('redis-exporter', 9121)
        else:
            match = re.fullmatch(r'/task/([0-9.]+)/metrics', self.path)
            try:
                allowed = bool(match and match.group(1) in task_ips())
            except OSError:
                self.reply(503, b'DNS unavailable\n')
                return
            if allowed:
                self.proxy(match.group(1), 8080)
            else:
                self.reply(404, b'not found\n')


if __name__ == '__main__':
    ThreadingHTTPServer(('0.0.0.0', 9095), Handler).serve_forever()
