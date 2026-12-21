#!/usr/bin/env python3
"""gh-fetch Runner 侧通用拉取流式反代服务（总图 GHA 节点 GitHub 路）。

流程：
  1. 在 Runner 侧执行 fetch_jobs.py 拉取 github.com 内容（snapshot / file / release / batch）
     到临时目录（fetch-result.json + files/）——不再打包 artifact；
  2. 起 127.0.0.1 HTTP 服务，把临时目录打成 tar 流按 HTTP chunked写出（一次性 token 路径）；
  3. cloudflared Quick Tunnel 暴露 HTTPS，经 ntfy.sh 随机 topic 发布 ready（url / runId）；
  4. 本机流式解包 + 校验落盘；Runner 流完后发布 done（tar 的 bytes / sha256）供本机核对。

不写 artifact、不使用自定义 secret；依赖第三方 Quick Tunnel 与 ntfy.sh。
"""

import argparse
import hashlib
import hmac
import http.server
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from pathlib import Path

from stream_common import (
    DEFAULT_NTFY_BASE,
    TOPIC_RE,
    TOKEN_RE,
    StreamError,
    publish_ntfy,
    start_tunnel,
)

DEFAULT_HOLD_SEC = 900
DEFAULT_MAX_BYTES = 4 * 1024 * 1024 * 1024
DEFAULT_TIMEOUT_SEC = 1800


def validate_inputs(jobs_json, topic, token, hold_sec, max_bytes, timeout_sec):
    if not isinstance(jobs_json, str) or not jobs_json.strip():
        raise StreamError("jobs_json 不能为空")
    if not isinstance(topic, str) or not TOPIC_RE.match(topic):
        raise StreamError("topic 格式非法（8~64 位字母数字 / _ / -）")
    if not isinstance(token, str) or not TOKEN_RE.match(token):
        raise StreamError("token 格式非法（16~64 位字母数字 / _ / -）")
    try:
        hold = int(hold_sec)
        limit = int(max_bytes)
        timeout = int(timeout_sec)
    except (TypeError, ValueError) as exc:
        raise StreamError("hold_sec / max_bytes / timeout_sec 必须是整数") from exc
    if not (1 <= hold <= 3600):
        raise StreamError("hold_sec 超出范围（1~3600）")
    if not (1 <= limit <= 64 * 1024 * 1024 * 1024):
        raise StreamError("max_bytes 超出范围（1~64GiB）")
    if not (1 <= timeout <= 7200):
        raise StreamError("timeout_sec 超出范围（1~7200）")
    return hold, limit, timeout


def _job_count(jobs_json):
    try:
        parsed = json.loads(jobs_json)
        if isinstance(parsed, list) and parsed:
            return len(parsed)
    except (ValueError, TypeError):
        pass
    return 1


def run_fetch_jobs(jobs_json, out_dir, timeout_sec, max_bytes):
    """调用 fetch_jobs.py 拉取到 out_dir；返回其退出码（部分失败时仍会写 fetch-result.json）。"""
    script = Path(__file__).with_name("fetch_jobs.py")
    env = os.environ.copy()
    proc = subprocess.run(
        [
            sys.executable,
            str(script),
            "--jobs-json",
            jobs_json,
            "--out",
            str(out_dir),
            "--timeout-sec",
            str(timeout_sec),
            "--max-bytes",
            str(max_bytes),
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.stdout:
        sys.stdout.write(proc.stdout)
        sys.stdout.flush()
    if proc.stderr:
        sys.stderr.write(proc.stderr)
        sys.stderr.flush()
    return proc.returncode


class _ChunkedHashWriter:
    """把写入数据按 HTTP chunked 发给客户端，同时统计总字节数与 sha256。"""

    def __init__(self, wfile, limit):
        self.wfile = wfile
        self.limit = limit
        self.digest = hashlib.sha256()
        self.total = 0
        self.finished = False

    def write(self, data):
        if not data:
            return 0
        if isinstance(data, memoryview):
            data = data.tobytes()
        self.total += len(data)
        if self.total > self.limit:
            raise StreamError(f"流式 tar 超过上限（{self.limit} bytes）")
        self.digest.update(data)
        self.wfile.write(f"{len(data):X}\r\n".encode("ascii") + data + b"\r\n")
        self.wfile.flush()
        return len(data)

    def flush(self):
        try:
            self.wfile.flush()
        except OSError:
            pass

    def finish(self):
        if self.finished:
            return
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()
        self.finished = True


class StreamState:
    def __init__(self, token, out_dir, tar_limit):
        self.token = token
        self.out_dir = Path(out_dir)
        self.tar_limit = tar_limit
        self.lock = threading.Lock()
        self.served = False
        self.done = threading.Event()
        self.result = None


def _stream_tar(out_dir, writer):
    files = sorted(
        (item for item in Path(out_dir).rglob("*") if item.is_file()),
        key=lambda item: item.relative_to(out_dir).as_posix(),
    )
    if not files:
        raise StreamError("没有可流式发送的文件")
    with tarfile.open(fileobj=writer, mode="w|", format=tarfile.PAX_FORMAT) as archive:
        for item in files:
            arcname = item.relative_to(out_dir).as_posix()
            archive.add(str(item), arcname=arcname, recursive=False)


def make_stream_server(state):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _empty(self, code, reason=""):
            body = reason.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def do_GET(self):
            expected = f"/{state.token}/archive.tar"
            if not hmac.compare_digest(self.path, expected):
                self._empty(404, "not found")
                return
            with state.lock:
                if state.served:
                    self._empty(410, "already used")
                    return
                state.served = True

            self.send_response(200)
            self.send_header("Content-Type", "application/x-tar")
            self.send_header("Transfer-Encoding", "chunked")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()

            result = {"ok": False, "bytes": 0, "sha256": None, "error": None}
            writer = _ChunkedHashWriter(self.wfile, state.tar_limit)
            try:
                _stream_tar(state.out_dir, writer)
                writer.finish()
                result.update(ok=True, bytes=writer.total, sha256=writer.digest.hexdigest())
            except (BrokenPipeError, ConnectionResetError):
                result["error"] = f"客户端中途断开（已发送 {writer.total} bytes）"
            except StreamError as exc:
                result["error"] = str(exc)
            except Exception as exc:  # noqa: BLE001
                result["error"] = f"流式发送失败: {exc}"
            finally:
                with state.lock:
                    state.result = result
                state.done.set()

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    return server


def _read_summary(out_dir):
    try:
        data = json.loads((Path(out_dir) / "fetch-result.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data.get("summary") if isinstance(data, dict) else None


def run_stream(
    jobs_json,
    topic,
    token,
    hold_sec=DEFAULT_HOLD_SEC,
    max_bytes=DEFAULT_MAX_BYTES,
    timeout_sec=DEFAULT_TIMEOUT_SEC,
    cloudflared_bin="cloudflared",
    ntfy_base=DEFAULT_NTFY_BASE,
    tunnel_factory=start_tunnel,
    publish=publish_ntfy,
    fetch_runner=run_fetch_jobs,
    tunnel_timeout=40,
):
    try:
        hold_sec, max_bytes, timeout_sec = validate_inputs(
            jobs_json, topic, token, hold_sec, max_bytes, timeout_sec
        )
    except StreamError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 2

    run_id = os.environ.get("GITHUB_RUN_ID")
    repo_env = os.environ.get("GITHUB_REPOSITORY")
    run_url = (
        f"https://github.com/{repo_env}/actions/runs/{run_id}"
        if repo_env and run_id
        else None
    )
    try:
        run_id_value = int(run_id) if run_id and str(run_id).isdigit() else None
    except (TypeError, ValueError):
        run_id_value = None

    tmp_dir = None
    server = None
    tunnel = None
    try:
        tmp_dir = tempfile.mkdtemp(prefix="gh-fetch-stream-")
        out_dir = Path(tmp_dir) / "fetch-out"
        out_dir.mkdir(parents=True, exist_ok=True)

        print(f"→ Runner 侧开始拉取 {_job_count(jobs_json)} 个 job（不打包 artifact）")
        fetch_rc = fetch_runner(jobs_json, out_dir, timeout_sec, max_bytes)
        if not (out_dir / "fetch-result.json").is_file():
            raise StreamError("Runner 未产出 fetch-result.json")

        tar_limit = max_bytes * max(1, _job_count(jobs_json)) + 64 * 1024 * 1024
        state = StreamState(token, out_dir, tar_limit)
        server = make_stream_server(state)
        port = server.server_address[1]
        threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.2}, daemon=True
        ).start()
        print(f"→ 启动 cloudflared Quick Tunnel（本地流式端口 {port}）")
        tunnel, base = tunnel_factory(cloudflared_bin, port, tunnel_timeout)
        url = f"{base.rstrip('/')}/{token}/archive.tar"
        publish(
            ntfy_base,
            topic,
            {
                "kind": "ready",
                "url": url,
                "runId": run_id_value,
                "runUrl": run_url,
            },
        )
        print(f"→ 已发布流式地址，等待本机读取（hold_sec={hold_sec}）")
        if not state.done.wait(timeout=hold_sec):
            raise StreamError(f"等待本机下载超时（hold_sec={hold_sec}）")
        result = state.result or {}
        if not result.get("ok"):
            raise StreamError(result.get("error") or "流式发送失败")
        done_payload = {
            "kind": "done",
            "bytes": result["bytes"],
            "sha256": result["sha256"],
            "runId": run_id_value,
            "runUrl": run_url,
        }
        summary = _read_summary(out_dir)
        if summary is not None:
            done_payload["summary"] = summary
        publish(ntfy_base, topic, done_payload)
        print(
            f"✓ 流式发送完成: bytes={result['bytes']} sha256={result['sha256']} "
            f"fetch_rc={fetch_rc}"
        )
        return fetch_rc
    except StreamError as exc:
        try:
            publish(ntfy_base, topic, {"kind": "error", "error": str(exc)})
        except Exception:  # noqa: BLE001
            pass
        print(f"✗ {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001
        try:
            publish(ntfy_base, topic, {"kind": "error", "error": f"内部错误: {exc}"})
        except Exception:  # noqa: BLE001
            pass
        print(f"✗ 内部错误: {exc}", file=sys.stderr)
        return 1
    finally:
        if server is not None:
            try:
                server.shutdown()
            except Exception:  # noqa: BLE001
                pass
            try:
                server.server_close()
            except Exception:  # noqa: BLE001
                pass
        if tunnel is not None:
            try:
                tunnel.terminate()
            except Exception:  # noqa: BLE001
                try:
                    tunnel.kill()
                except Exception:  # noqa: BLE001
                    pass
        if tmp_dir is not None:
            shutil.rmtree(tmp_dir, ignore_errors=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Runner 侧 GitHub 内容流式反代服务")
    parser.add_argument("--jobs-json", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--hold-sec", type=int, default=DEFAULT_HOLD_SEC)
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES)
    parser.add_argument("--timeout-sec", type=int, default=DEFAULT_TIMEOUT_SEC)
    parser.add_argument("--cloudflared-bin", default="cloudflared")
    parser.add_argument("--ntfy-base", default=DEFAULT_NTFY_BASE)
    args = parser.parse_args(argv)
    return run_stream(
        args.jobs_json,
        args.topic,
        args.token,
        args.hold_sec,
        args.max_bytes,
        args.timeout_sec,
        cloudflared_bin=args.cloudflared_bin,
        ntfy_base=args.ntfy_base,
    )


if __name__ == "__main__":
    sys.exit(main())
