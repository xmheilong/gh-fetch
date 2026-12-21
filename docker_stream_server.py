#!/usr/bin/env python3
"""gh-fetch Runner 侧 Docker 镜像流式反代服务（总图 Docker 分支 n1_3 → GHA 兜底）。

流程：docker pull → 127.0.0.1 HTTP 服务（一次性 token 路径，docker save stdout 按 HTTP chunked 写出）
→ cloudflared Quick Tunnel 暴露 HTTPS → ntfy.sh 随机 topic 发布 ready（url / imageId）
→ 本机流式读取并写入 docker load → Runner 发布 done（sha256 / bytes / imageId）供本机核对。

仅内部按需单镜像兜底：不写 artifact、不使用自定义 secret；依赖第三方 Quick Tunnel 与 ntfy.sh。
"""

import argparse
import hashlib
import hmac
import http.server
import json
import queue
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

from stream_common import (  # noqa: E402
    DEFAULT_NTFY_BASE,
    TOPIC_RE,
    TOKEN_RE,
    StreamError,
    _TunnelProc,
    start_tunnel,
)
from stream_common import publish_ntfy as _publish_ntfy

UA = "gh-fetch-docker-stream/1.0"
DEFAULT_HOLD_SEC = 900
DEFAULT_MAX_BYTES = 4 * 1024 * 1024 * 1024
CHUNK = 1 << 16
IMAGE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/@:-]{0,199}$")


def publish_ntfy(ntfy_base, topic, payload, timeout=10, retries=2):
    return _publish_ntfy(ntfy_base, topic, payload, timeout, retries, user_agent=UA)


def validate_inputs(image, topic, token, hold_sec, max_bytes):
    if not isinstance(image, str) or not IMAGE_RE.match(image) or ".." in image or "::" in image:
        raise StreamError("镜像名格式非法（只支持 Docker Hub 镜像名，如 nginx:latest / owner/repo:tag）")
    if not isinstance(topic, str) or not TOPIC_RE.match(topic):
        raise StreamError("topic 格式非法（8~64 位字母数字 / _ / -）")
    if not isinstance(token, str) or not TOKEN_RE.match(token):
        raise StreamError("token 格式非法（16~64 位字母数字 / _ / -）")
    try:
        hold = int(hold_sec)
        limit = int(max_bytes)
    except (TypeError, ValueError) as exc:
        raise StreamError("hold_sec / max_bytes 必须是整数") from exc
    if not (1 <= hold <= 3600):
        raise StreamError("hold_sec 超出范围（1~3600）")
    if not (1 <= limit <= 64 * 1024 * 1024 * 1024):
        raise StreamError("max_bytes 超出范围（1~64GiB）")
    return hold, limit


def run_cmd(args, timeout, label):
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise StreamError(f"{label}失败: {exc}") from exc
    if proc.returncode != 0:
        detail = " | ".join((proc.stderr or proc.stdout or "").strip().splitlines()[-3:])
        raise StreamError(f"{label}退出码 {proc.returncode}: {detail[:400]}")
    return proc


def pull_image(docker_bin, image, timeout=600):
    run_cmd([docker_bin, "pull", image], timeout, f"docker pull {image} ")


def inspect_image_id(docker_bin, image):
    proc = run_cmd(
        [docker_bin, "image", "inspect", "--format", "{{.Id}}", image], 60, "docker image inspect "
    )
    image_id = proc.stdout.strip()
    if not image_id:
        raise StreamError("docker image inspect 未返回 Image ID")
    return image_id


class StreamState:
    def __init__(self, token, image, docker_bin, max_bytes):
        self.token = token
        self.image = image
        self.docker_bin = docker_bin
        self.max_bytes = max_bytes
        self.lock = threading.Lock()
        self.served = False
        self.done = threading.Event()
        self.result = None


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
            expected = f"/{state.token}/image.tar"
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
            digest = hashlib.sha256()
            total = 0
            proc = None
            try:
                proc = subprocess.Popen(
                    [state.docker_bin, "save", state.image],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                while True:
                    chunk = proc.stdout.read(CHUNK)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > state.max_bytes:
                        raise StreamError(f"镜像 tar 超过 max_bytes 上限（{state.max_bytes}）")
                    digest.update(chunk)
                    self.wfile.write(f"{len(chunk):X}\r\n".encode("ascii") + chunk + b"\r\n")
                    self.wfile.flush()
                err = proc.stderr.read().decode("utf-8", "replace") if proc.stderr else ""
                rc = proc.wait(timeout=60)
                if rc != 0:
                    raise StreamError(f"docker save 退出码 {rc}: {err.strip()[-300:]}")
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()
                result.update(ok=True, bytes=total, sha256=digest.hexdigest())
            except (BrokenPipeError, ConnectionResetError):
                result["error"] = f"客户端中途断开（已发送 {total} bytes）"
                if proc and proc.poll() is None:
                    proc.kill()
            except StreamError as exc:
                result["error"] = str(exc)
                if proc and proc.poll() is None:
                    proc.kill()
            except Exception as exc:  # noqa: BLE001
                result["error"] = f"流式发送失败: {exc}"
                if proc and proc.poll() is None:
                    proc.kill()
            finally:
                if proc:
                    try:
                        if proc.poll() is None:
                            proc.kill()
                        proc.wait(timeout=5)
                    except Exception:  # noqa: BLE001
                        pass
                with state.lock:
                    state.result = result
                state.done.set()

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    return server


def run_stream(
    image,
    topic,
    token,
    hold_sec=DEFAULT_HOLD_SEC,
    max_bytes=DEFAULT_MAX_BYTES,
    docker_bin="docker",
    cloudflared_bin="cloudflared",
    ntfy_base=DEFAULT_NTFY_BASE,
    tunnel_factory=start_tunnel,
    publish=publish_ntfy,
    tunnel_timeout=40,
):
    try:
        hold_sec, max_bytes = validate_inputs(image, topic, token, hold_sec, max_bytes)
    except StreamError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 2

    server = None
    tunnel = None
    try:
        print(f"→ docker pull {image}")
        pull_image(docker_bin, image)
        image_id = inspect_image_id(docker_bin, image)
        state = StreamState(token, image, docker_bin, max_bytes)
        server = make_stream_server(state)
        port = server.server_address[1]
        threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.2}, daemon=True
        ).start()
        print(f"→ 启动 cloudflared Quick Tunnel（本地流式端口 {port}）")
        tunnel, base = tunnel_factory(cloudflared_bin, port, tunnel_timeout)
        url = f"{base.rstrip('/')}/{token}/image.tar"
        publish(
            ntfy_base,
            topic,
            {"kind": "ready", "url": url, "imageId": image_id, "image": image},
        )
        print(f"→ 已发布流式地址，等待本机读取（hold_sec={hold_sec}）")
        if not state.done.wait(timeout=hold_sec):
            raise StreamError(f"等待本机下载超时（hold_sec={hold_sec}）")
        result = state.result or {}
        if not result.get("ok"):
            raise StreamError(result.get("error") or "流式发送失败")
        publish(
            ntfy_base,
            topic,
            {
                "kind": "done",
                "imageId": image_id,
                "bytes": result["bytes"],
                "sha256": result["sha256"],
            },
        )
        print(f"✓ {image}: bytes={result['bytes']} sha256={result['sha256']} imageId={image_id}")
        return 0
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


def main(argv=None):
    parser = argparse.ArgumentParser(description="Runner 侧 Docker 镜像流式反代服务")
    parser.add_argument("--image", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--hold-sec", type=int, default=DEFAULT_HOLD_SEC)
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES)
    parser.add_argument("--docker-bin", default="docker")
    parser.add_argument("--cloudflared-bin", default="cloudflared")
    parser.add_argument("--ntfy-base", default=DEFAULT_NTFY_BASE)
    args = parser.parse_args(argv)
    return run_stream(
        args.image,
        args.topic,
        args.token,
        args.hold_sec,
        args.max_bytes,
        docker_bin=args.docker_bin,
        cloudflared_bin=args.cloudflared_bin,
        ntfy_base=args.ntfy_base,
    )


if __name__ == "__main__":
    sys.exit(main())
