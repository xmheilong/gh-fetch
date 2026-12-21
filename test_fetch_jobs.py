#!/usr/bin/env python3
"""fetch_jobs.py 本地离线单测（本地 HTTP 假服务，不联网）。"""

import gzip
import hashlib
import http.server
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPT = HERE / "fetch_jobs.py"

SNAPSHOT_ZIP = b"PK\x03\x04fake-snapshot-zip"
SNAPSHOT_TGZ = gzip.compress(b"fake-snapshot-tar")
RAW_FILE = b"hello raw file\n"
RELEASE_ASSET = b"release-binary-bytes" * 4


def _zip_bytes(entries):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in entries.items():
            archive.writestr(name, content)
    return buf.getvalue()


class FakeServer:
    def __init__(self):
        self.paths = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                outer.paths.append(self.path)
                status, headers, body = outer._handle(self.path)
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if body:
                    try:
                        self.wfile.write(body)
                    except (BrokenPipeError, ConnectionResetError):
                        pass

            def log_message(self, *_args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def base(self):
        return f"http://127.0.0.1:{self.port}"

    def _handle(self, path):
        decoded = urllib.parse.unquote(path)
        if decoded == "/codeload/o/r/zip/refs/heads/main":
            return 200, {"Content-Type": "application/zip"}, SNAPSHOT_ZIP
        if decoded == "/codeload/o/r/tar.gz/refs/tags/v1":
            return 200, {"Content-Type": "application/gzip"}, SNAPSHOT_TGZ
        if decoded.startswith("/raw/o/r/main/"):
            rel = decoded[len("/raw/o/r/main/"):]
            if rel == "dir/a b.txt":
                return 200, {"Content-Type": "text/plain"}, RAW_FILE
            if rel == "missing.txt":
                return 404, {}, b"not found"
            return 404, {}, b"unknown raw path"
        if decoded == "/api/repos/o/r/releases/latest":
            body = {
                "tag_name": "v2",
                "assets": [
                    {
                        "name": "app.zip",
                        "size": len(RELEASE_ASSET),
                        "browser_download_url": self.base + "/dl/app.zip",
                        "digest": "sha256:" + hashlib.sha256(RELEASE_ASSET).hexdigest(),
                    },
                    {
                        "name": "notes.txt",
                        "size": 3,
                        "browser_download_url": self.base + "/dl/notes.txt",
                    },
                ],
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(body).encode()
        if decoded == "/api/repos/o/bad/releases/latest":
            body = {
                "tag_name": "v1",
                "assets": [{
                    "name": "app.zip",
                    "size": len(RELEASE_ASSET),
                    "browser_download_url": self.base + "/dl/app.zip",
                    "digest": "sha256:" + "0" * 64,
                }],
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(body).encode()
        if decoded == "/dl/app.zip":
            return 200, {"Content-Type": "application/zip"}, RELEASE_ASSET
        if decoded == "/dl/notes.txt":
            return 200, {"Content-Type": "text/plain"}, b"ok!"
        return 404, {}, b"not found"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_exc):
        self.server.shutdown()
        self.server.server_close()


class FetchJobsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

    def _run(self, srv, jobs, *extra, max_bytes=None):
        out = self.tmp / "fetch-out"
        summary = self.tmp / "summary.md"
        jobs_json = jobs if isinstance(jobs, str) else json.dumps(jobs)
        env = os.environ.copy()
        env.update({
            "GH_FETCH_CODELOAD_BASE": srv.base + "/codeload",
            "GH_FETCH_RAW_BASE": srv.base + "/raw",
            "GH_FETCH_API_BASE": srv.base + "/api",
            "GITHUB_STEP_SUMMARY": str(summary),
        })
        env.pop("GH_FETCH_TOKEN", None)
        cmd = [
            sys.executable, str(SCRIPT),
            "--jobs-json", jobs_json,
            "--out", str(out),
            "--timeout-sec", "10",
            "--max-bytes", str(max_bytes if max_bytes is not None else 10 * 1024 * 1024),
            *map(str, extra),
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=60)
        return proc, out, summary

    def test_snapshot_file_release_all_ok(self):
        jobs = [
            {"id": "snap", "type": "snapshot", "repo": "o/r", "ref": "main", "format": "zip"},
            {"id": "tagged", "type": "snapshot", "repo": "o/r", "ref": "v1", "format": "tar.gz"},
            {"id": "files", "type": "file", "repo": "o/r", "ref": "main", "paths": ["dir/a b.txt"]},
            {"id": "rel", "type": "release", "repo": "o/r", "assets": ["*.zip"]},
        ]
        with FakeServer() as srv:
            proc, out, summary = self._run(srv, jobs)
            raw_requested = [p for p in srv.paths if "/raw/" in p]
        self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
        result = json.loads((out / "fetch-result.json").read_text(encoding="utf-8"))
        self.assertEqual(result["summary"], {"attempted": 4, "ok": 4, "failed": 0})
        by_id = {item["id"]: item for item in result["results"]}
        self.assertTrue(by_id["snap"]["ok"])
        snap_file = out / "files" / "snap" / "r-main.zip"
        self.assertEqual(snap_file.read_bytes(), SNAPSHOT_ZIP)
        self.assertEqual(by_id["snap"]["sha256"], hashlib.sha256(SNAPSHOT_ZIP).hexdigest())
        self.assertTrue(by_id["tagged"]["ok"])
        self.assertEqual((out / "files" / "tagged" / "r-v1.tar.gz").read_bytes(), SNAPSHOT_TGZ)
        self.assertTrue(by_id["files"]["ok"])
        self.assertEqual((out / "files" / "files" / "dir" / "a b.txt").read_bytes(), RAW_FILE)
        self.assertTrue(any("a%20b.txt" in p for p in raw_requested))
        self.assertTrue(by_id["rel"]["ok"])
        self.assertEqual(
            (out / "files" / "rel" / "app.zip").read_bytes(), RELEASE_ASSET
        )
        self.assertEqual(by_id["rel"]["sha256"], hashlib.sha256(RELEASE_ASSET).hexdigest())
        text = summary.read_text(encoding="utf-8")
        self.assertIn("## gh-fetch", text)
        self.assertIn("attempted=4 ok=4 failed=0", text)

    def test_partial_failure_records_error_and_keeps_ok_jobs(self):
        jobs = [
            {"id": "good", "type": "snapshot", "repo": "o/r", "ref": "main"},
            {"id": "missing", "type": "file", "repo": "o/r", "ref": "main", "paths": ["missing.txt"]},
            {"id": "badrel", "type": "release", "repo": "o/bad", "assets": ["app.zip"]},
        ]
        with FakeServer() as srv:
            proc, out, _summary = self._run(srv, jobs)
        self.assertEqual(proc.returncode, 1)
        result = json.loads((out / "fetch-result.json").read_text(encoding="utf-8"))
        self.assertEqual(result["summary"], {"attempted": 3, "ok": 1, "failed": 2})
        by_id = {item["id"]: item for item in result["results"]}
        self.assertTrue(by_id["good"]["ok"])
        self.assertFalse(by_id["missing"]["ok"])
        self.assertIn("404", by_id["missing"]["error"])
        self.assertFalse(by_id["badrel"]["ok"])
        self.assertIn("sha256", by_id["badrel"]["error"])
        self.assertFalse((out / "files" / "missing").exists())
        self.assertFalse((out / "files" / "badrel").exists())

    def test_rejects_traversal_duplicate_and_oversize(self):
        jobs = [
            {"id": "evil", "type": "file", "repo": "o/r", "ref": "main", "paths": ["../escape.txt"]},
            {"id": "dup", "type": "snapshot", "repo": "o/r", "ref": "main"},
            {"id": "dup", "type": "snapshot", "repo": "o/r", "ref": "main"},
            {"id": "big", "type": "snapshot", "repo": "o/r", "ref": "main"},
        ]
        with FakeServer() as srv:
            proc, out, _summary = self._run(srv, jobs, max_bytes=8)
        self.assertEqual(proc.returncode, 1)
        result = json.loads((out / "fetch-result.json").read_text(encoding="utf-8"))
        by_index = result["results"]
        self.assertIn("非法路径", by_index[0]["error"])
        self.assertEqual(by_index[1]["id"], "dup")
        self.assertTrue(by_index[1]["ok"] is False)  # max_bytes=8 也会让它超限
        self.assertIn("重复", by_index[2]["error"])
        self.assertIn("上限", by_index[3]["error"])
        self.assertFalse((self.tmp / "escape.txt").exists())

    def test_invalid_jobs_json(self):
        with FakeServer() as srv:
            proc, out, _summary = self._run(srv, "not-json")
        self.assertEqual(proc.returncode, 1)
        result = json.loads((out / "fetch-result.json").read_text(encoding="utf-8"))
        self.assertIn("jobs_json", result["error"])
        self.assertEqual(result["results"], [])

    def test_missing_release_asset_pattern(self):
        jobs = [{"id": "rel", "type": "release", "repo": "o/r", "assets": ["*.nope"]}]
        with FakeServer() as srv:
            proc, out, _summary = self._run(srv, jobs)
        self.assertEqual(proc.returncode, 1)
        result = json.loads((out / "fetch-result.json").read_text(encoding="utf-8"))
        self.assertIn("未匹配到 release 资产", result["results"][0]["error"])


if __name__ == "__main__":
    unittest.main()
