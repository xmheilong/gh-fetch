#!/usr/bin/env python3
"""docker_stream_server.py 离线回归测试（假 docker / 假 tunnel / 本地 HTTP，不触网）。"""

import hashlib
import http.server
import importlib.util
import json
import os
import stat
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parent / "docker_stream_server.py"
SPEC = importlib.util.spec_from_file_location("docker_stream_server", MODULE_PATH)
module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)

TOKEN = "a" * 32
TOPIC = "cfdb-test-topic"
IMAGE_ID = "sha256:" + "b" * 64

FAKE_DOCKER = """#!/usr/bin/env python3
import sys
mode = sys.argv[1] if len(sys.argv) > 1 else ""
if mode == "pull":
    if "bad" in sys.argv[2]:
        print("pull denied", file=sys.stderr)
        sys.exit(1)
    sys.exit(0)
if mode == "image" and len(sys.argv) >= 3 and sys.argv[2] == "inspect":
    if "noinspect" in sys.argv[-1]:
        sys.exit(1)
    print(%r)
    sys.exit(0)
if mode == "save":
    image = sys.argv[2]
    size = 300000 if "big" in image else 200000
    sys.stdout.buffer.write(b"Z" * size)
    sys.stdout.buffer.flush()
    if "savefail" in image:
        print("save failed", file=sys.stderr)
        sys.exit(3)
    sys.exit(0)
sys.exit(2)
""" % (IMAGE_ID,)


def write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


class FakeTunnel:
    def __init__(self):
        self.terminated = False

    def terminate(self):
        self.terminated = True


class DockerStreamServerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="gh-docker-stream-")
        self.dir = Path(self.tmp.name)
        self.docker = self.dir / "fake-docker"
        write_executable(self.docker, FAKE_DOCKER)
        self.token = TOKEN
        self.topic = TOPIC

    def tearDown(self):
        self.tmp.cleanup()

    def test_validate_inputs(self):
        self.assertEqual(module.validate_inputs("nginx:latest", self.topic, self.token, "30", "1000"), (30, 1000))
        for bad in (
            ("--bad", self.topic, self.token, 30, 100),
            ("a b", self.topic, self.token, 30, 100),
            ("nginx", "short", self.token, 30, 100),
            ("nginx", self.topic, "short", 30, 100),
            ("nginx", self.topic, self.token, 0, 100),
            ("nginx", self.topic, self.token, 30, 0),
        ):
            with self.assertRaises(module.StreamError):
                module.validate_inputs(*bad)

    def test_single_use_http_stream(self):
        state = module.StreamState(self.token, "okimage", str(self.docker), 1_000_000)
        server = module.make_stream_server(state)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{port}/{self.token}/image.tar"
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/wrong/image.tar", timeout=5)
            self.assertEqual(ctx.exception.code, 404)
            with urllib.request.urlopen(url, timeout=10) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.headers.get("Content-Type"), "application/x-tar")
                self.assertEqual(resp.headers.get("Transfer-Encoding"), "chunked")
                data = resp.read()
            expected = b"Z" * 200000
            self.assertEqual(data, expected)
            self.assertTrue(state.done.wait(timeout=5))
            self.assertEqual(state.result["bytes"], len(expected))
            self.assertEqual(state.result["sha256"], hashlib.sha256(expected).hexdigest())
            self.assertTrue(state.result["ok"])
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(url, timeout=5)
            self.assertEqual(ctx.exception.code, 410)
        finally:
            server.shutdown()
            server.server_close()

    def test_publish_ntfy_posts_json_message(self):
        captured = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                captured.append((self.path, self.rfile.read(length)))
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *_args):
                pass

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            module.publish_ntfy(f"http://127.0.0.1:{port}", self.topic, {"kind": "ready", "n": 1})
            self.assertEqual(captured[0][0], f"/{self.topic}")
            self.assertEqual(json.loads(captured[0][1]), {"kind": "ready", "n": 1})
        finally:
            srv.shutdown()
            srv.server_close()

    def test_start_tunnel_parses_url_and_times_out(self):
        cf = self.dir / "fake-cloudflared"
        write_executable(
            cf,
            "#!/usr/bin/env python3\n"
            "import sys, time\n"
            "print('INF starting tunnel', flush=True)\n"
            "print('INF https://demo-abc-123.trycloudflare.com', flush=True)\n"
            "time.sleep(30)\n",
        )
        tunnel, base = module.start_tunnel(str(cf), 12345, timeout=5)
        try:
            self.assertEqual(base, "https://demo-abc-123.trycloudflare.com")
        finally:
            tunnel.terminate()

        silent = self.dir / "silent-cloudflared"
        write_executable(silent, "#!/usr/bin/env python3\nimport time\ntime.sleep(30)\n")
        t0 = time.monotonic()
        with self.assertRaises(module.StreamError):
            module.start_tunnel(str(silent), 12345, timeout=0.8)
        self.assertLess(time.monotonic() - t0, 5)

    def test_run_stream_success(self):
        messages = []
        tunnel = FakeTunnel()
        result = {}

        def run():
            result["rc"] = module.run_stream(
                "okimage:latest",
                self.topic,
                self.token,
                hold_sec=20,
                max_bytes=1_000_000,
                docker_bin=str(self.docker),
                tunnel_factory=lambda _bin, port, _timeout: (tunnel, f"http://127.0.0.1:{port}"),
                publish=lambda _base, _topic, payload: messages.append(payload),
            )

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        deadline = time.monotonic() + 10
        while not messages and time.monotonic() < deadline:
            time.sleep(0.05)
        ready = [m for m in messages if m.get("kind") == "ready"]
        self.assertTrue(ready, "应发布 ready 消息")
        self.assertEqual(ready[0]["imageId"], IMAGE_ID)
        with urllib.request.urlopen(ready[0]["url"], timeout=10) as resp:
            data = resp.read()
        thread.join(timeout=10)
        expected = b"Z" * 200000
        self.assertEqual(data, expected)
        self.assertEqual(result.get("rc"), 0)
        done = [m for m in messages if m.get("kind") == "done"]
        self.assertEqual(len(done), 1)
        self.assertEqual(done[0]["bytes"], len(expected))
        self.assertEqual(done[0]["sha256"], hashlib.sha256(expected).hexdigest())
        self.assertEqual(done[0]["imageId"], IMAGE_ID)
        self.assertTrue(tunnel.terminated)

    def test_run_stream_timeout_publishes_error(self):
        messages = []
        tunnel = FakeTunnel()
        rc = module.run_stream(
            "okimage:latest",
            self.topic,
            self.token,
            hold_sec=1,
            max_bytes=1_000_000,
            docker_bin=str(self.docker),
            tunnel_factory=lambda _bin, port, _timeout: (tunnel, f"http://127.0.0.1:{port}"),
            publish=lambda _base, _topic, payload: messages.append(payload),
        )
        self.assertEqual(rc, 1)
        errors = [m for m in messages if m.get("kind") == "error"]
        self.assertEqual(len(errors), 1)
        self.assertIn("超时", errors[0]["error"])
        self.assertTrue(tunnel.terminated)

    def test_run_stream_pull_failure_publishes_error(self):
        messages = []
        rc = module.run_stream(
            "badimage:latest",
            self.topic,
            self.token,
            hold_sec=10,
            max_bytes=1_000_000,
            docker_bin=str(self.docker),
            tunnel_factory=lambda _bin, port, _timeout: (FakeTunnel(), f"http://127.0.0.1:{port}"),
            publish=lambda _base, _topic, payload: messages.append(payload),
        )
        self.assertEqual(rc, 1)
        errors = [m for m in messages if m.get("kind") == "error"]
        self.assertEqual(len(errors), 1)
        self.assertIn("docker pull", errors[0]["error"])

    def test_run_stream_max_bytes_aborts_and_reports(self):
        messages = []
        tunnel = FakeTunnel()

        def run():
            rc = module.run_stream(
                "bigimage:latest",
                self.topic,
                self.token,
                hold_sec=10,
                max_bytes=100_000,
                docker_bin=str(self.docker),
                tunnel_factory=lambda _bin, port, _timeout: (tunnel, f"http://127.0.0.1:{port}"),
                publish=lambda _base, _topic, payload: messages.append(payload),
            )
            messages.append({"kind": "_rc", "rc": rc})

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        deadline = time.monotonic() + 10
        while not messages and time.monotonic() < deadline:
            time.sleep(0.05)
        ready = [m for m in messages if m.get("kind") == "ready"]
        self.assertTrue(ready)
        try:
            with urllib.request.urlopen(ready[0]["url"], timeout=10) as resp:
                resp.read()
        except Exception:  # noqa: BLE001
            pass
        thread.join(timeout=10)
        errors = [m for m in messages if m.get("kind") == "error"]
        self.assertEqual(len(errors), 1)
        self.assertIn("max_bytes", errors[0]["error"])
        rc = [m for m in messages if m.get("kind") == "_rc"]
        self.assertEqual(rc[0]["rc"], 1)


if __name__ == "__main__":
    unittest.main()
