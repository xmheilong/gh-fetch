#!/usr/bin/env python3
"""Runner 侧流式反代公共逻辑（ntfy 回传 + cloudflared Quick Tunnel）。

被 docker_stream_server.py（docker-stream.yml）与 fetch_stream_server.py（gh-fetch.yml）复用：
不写 artifact、不使用自定义 secret；依赖第三方 Quick Tunnel 与 ntfy.sh。
"""

import json
import queue
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request

DEFAULT_NTFY_BASE = "https://ntfy.sh"
TOPIC_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")
TUNNEL_RE = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com")


class StreamError(RuntimeError):
    pass


def publish_ntfy(ntfy_base, topic, payload, timeout=10, retries=2, user_agent="gh-fetch-stream/1.0"):
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    url = f"{ntfy_base.rstrip('/')}/{topic}"
    last = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={"User-Agent": user_agent, "Content-Type": "text/plain; charset=utf-8"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                resp.read(1024)
                return
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last = exc
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
    raise StreamError(f"ntfy 发布失败（已重试 {retries} 次）: {last}")


class _TunnelProc:
    def __init__(self, proc):
        self.proc = proc

    def terminate(self):
        proc = self.proc
        if proc is None or proc.poll() is not None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass


def start_tunnel(cloudflared_bin, port, timeout=40):
    """启动 cloudflared Quick Tunnel，返回 (_TunnelProc, https://xxx.trycloudflare.com)。"""
    try:
        proc = subprocess.Popen(
            [
                cloudflared_bin,
                "tunnel",
                "--url",
                f"http://127.0.0.1:{port}",
                "--no-autoupdate",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
    except OSError as exc:
        raise StreamError(f"无法启动 cloudflared: {exc}") from exc

    lines = queue.Queue()

    def drain():
        try:
            for line in proc.stdout:
                lines.put(line)
        except Exception:  # noqa: BLE001
            pass
        finally:
            lines.put(None)

    threading.Thread(target=drain, daemon=True).start()
    deadline = time.monotonic() + timeout
    tail = []
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            _TunnelProc(proc).terminate()
            raise StreamError(
                f"cloudflared 提前退出（code {proc.returncode}）: {''.join(tail[-2:]).strip()[:300]}"
            )
        remaining = max(0.1, deadline - time.monotonic())
        try:
            line = lines.get(timeout=min(1.0, remaining))
        except queue.Empty:
            continue
        if line is None:
            _TunnelProc(proc).terminate()
            raise StreamError("cloudflared 输出结束但未获得 trycloudflare 地址")
        tail.append(line)
        match = TUNNEL_RE.search(line)
        if match:
            return _TunnelProc(proc), match.group(0)
    _TunnelProc(proc).terminate()
    raise StreamError(f"等待 cloudflared 地址超时（{timeout}s）")
