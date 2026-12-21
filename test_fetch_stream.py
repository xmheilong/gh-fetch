#!/usr/bin/env python3
"""fetch_stream_server.py 离线回归测试（假 fetch_runner / 假 tunnel / 本地 HTTP，不触网）。"""

import hashlib
import io
import json
import tarfile
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import fetch_stream_server as module

TOKEN = "a" * 32
TOPIC = "cfgh-test-topic"


class FakeTunnel:
    def __init__(self):
        self.terminated = False

    def terminate(self):
        self.terminated = True


def _prepare_out_dir(out_dir: Path, rc: int = 0):
    out_dir.mkdir(parents=True, exist_ok=True)
    payload = b"streamed-file-content" * 100
    target = out_dir / "files" / "snap" / "repo-main.zip"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(payload)
    sha = hashlib.sha256(payload).hexdigest()
    result = {
        "generatedAt": "2026-12-21T00:00:00+00:00",
        "runner": {"GITHUB_RUN_ID": "20"},
        "inputs": {"timeoutSec": 300, "maxBytes": 1000000},
        "results": [{
            "id": "snap",
            "type": "snapshot",
            "ok": True,
            "repo": "o/r",
            "ref": "main",
            "bytes": len(payload),
            "sha256": sha,
            "url": None,
            "files": [{
                "path": "files/snap/repo-main.zip",
                "bytes": len(payload),
                "sha256": sha,
                "url": None,
            }],
            "error": None,
        }],
        "summary": {"attempted": 1, "ok": 1, "failed": 0},
        "error": None,
    }
    (out_dir / "fetch-result.json").write_text(
        json.dumps(result, ensure_ascii=False), encoding="utf-8"
    )
    return payload


class FetchStreamServerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="gh-fetch-stream-")
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_validate_inputs(self):
        hold, limit, timeout = module.validate_inputs(
            '[{"id":"a"}]', TOPIC, TOKEN, "30", "1000", "60"
        )
        self.assertEqual((hold, limit, timeout), (30, 1000, 60))
        for bad in (
            ("", TOPIC, TOKEN, 30, 100, 60),
            ("[]", "short", TOKEN, 30, 100, 60),
            ("[]", TOPIC, "short", 30, 100, 60),
            ("[]", TOPIC, TOKEN, 0, 100, 60),
            ("[]", TOPIC, TOKEN, 30, 0, 60),
            ("[]", TOPIC, TOKEN, 30, 100, 0),
        ):
            with self.assertRaises(module.StreamError):
                module.validate_inputs(*bad)

    def test_single_use_http_stream(self):
        out_dir = self.dir / "fetch-out"
        payload = _prepare_out_dir(out_dir)
        state = module.StreamState(TOKEN, out_dir, 10_000_000)
        server = module.make_stream_server(state)
        port = server.server_address[1]
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        thread.start()
        try:
            url = f"http://127.0.0.1:{port}/{TOKEN}/archive.tar"
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/wrong/archive.tar", timeout=5)
            self.assertEqual(ctx.exception.code, 404)
            with urllib.request.urlopen(url, timeout=10) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.headers.get("Content-Type"), "application/x-tar")
                self.assertEqual(resp.headers.get("Transfer-Encoding"), "chunked")
                data = resp.read()
            self.assertTrue(state.done.wait(timeout=5))
            self.assertTrue(state.result["ok"])
            self.assertEqual(state.result["bytes"], len(data))
            self.assertEqual(state.result["sha256"], hashlib.sha256(data).hexdigest())
            with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
                names = archive.getnames()
                self.assertIn("fetch-result.json", names)
                self.assertIn("files/snap/repo-main.zip", names)
                self.assertEqual(
                    archive.extractfile("files/snap/repo-main.zip").read(), payload
                )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(url, timeout=5)
            self.assertEqual(ctx.exception.code, 410)
        finally:
            server.shutdown()
            server.server_close()

    def test_run_stream_success_publishes_ready_done(self):
        messages = []
        tunnel = FakeTunnel()
        result = {}

        def fake_fetch(_jobs_json, out_dir, _timeout, _max_bytes):
            _prepare_out_dir(out_dir)
            return 0

        def run():
            result["rc"] = module.run_stream(
                '[{"id":"snap"}]',
                TOPIC,
                TOKEN,
                hold_sec=20,
                max_bytes=1_000_000,
                timeout_sec=60,
                tunnel_factory=lambda _bin, port, _timeout: (tunnel, f"http://127.0.0.1:{port}"),
                publish=lambda _base, _topic, payload: messages.append(payload),
                fetch_runner=fake_fetch,
            )

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        deadline = time.monotonic() + 10
        while not messages and time.monotonic() < deadline:
            time.sleep(0.05)
        ready = [m for m in messages if m.get("kind") == "ready"]
        self.assertTrue(ready, "应发布 ready 消息")
        with urllib.request.urlopen(ready[0]["url"], timeout=10) as resp:
            data = resp.read()
        thread.join(timeout=10)
        self.assertEqual(result.get("rc"), 0)
        done = [m for m in messages if m.get("kind") == "done"]
        self.assertEqual(len(done), 1)
        self.assertEqual(done[0]["bytes"], len(data))
        self.assertEqual(done[0]["sha256"], hashlib.sha256(data).hexdigest())
        self.assertEqual(done[0]["summary"], {"attempted": 1, "ok": 1, "failed": 0})
        self.assertTrue(tunnel.terminated)

    def test_run_stream_timeout_publishes_error(self):
        messages = []
        tunnel = FakeTunnel()

        def fake_fetch(_jobs_json, out_dir, _timeout, _max_bytes):
            _prepare_out_dir(out_dir)
            return 0

        rc = module.run_stream(
            '[{"id":"snap"}]',
            TOPIC,
            TOKEN,
            hold_sec=1,
            max_bytes=1_000_000,
            timeout_sec=60,
            tunnel_factory=lambda _bin, port, _timeout: (tunnel, f"http://127.0.0.1:{port}"),
            publish=lambda _base, _topic, payload: messages.append(payload),
            fetch_runner=fake_fetch,
        )
        self.assertEqual(rc, 1)
        errors = [m for m in messages if m.get("kind") == "error"]
        self.assertEqual(len(errors), 1)
        self.assertIn("超时", errors[0]["error"])
        self.assertTrue(tunnel.terminated)

    def test_run_stream_fetch_failure_without_result_publishes_error(self):
        messages = []
        rc = module.run_stream(
            '[{"id":"snap"}]',
            TOPIC,
            TOKEN,
            hold_sec=5,
            max_bytes=1_000_000,
            timeout_sec=60,
            tunnel_factory=lambda _bin, port, _timeout: (FakeTunnel(), f"http://127.0.0.1:{port}"),
            publish=lambda _base, _topic, payload: messages.append(payload),
            fetch_runner=lambda _jobs, _out, _timeout, _max: 1,
        )
        self.assertEqual(rc, 1)
        errors = [m for m in messages if m.get("kind") == "error"]
        self.assertEqual(len(errors), 1)
        self.assertIn("fetch-result.json", errors[0]["error"])

    def test_chunked_writer_rejects_over_limit(self):
        class Sink:
            def __init__(self):
                self.data = b""

            def write(self, data):
                self.data += data

            def flush(self):
                pass

        writer = module._ChunkedHashWriter(Sink(), 100)
        writer.write(b"x" * 60)
        with self.assertRaises(module.StreamError):
            writer.write(b"y" * 60)


if __name__ == "__main__":
    unittest.main()
