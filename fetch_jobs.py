#!/usr/bin/env python3
"""GitHub Actions Runner 通用拉取脚本（snapshot / file / release）。

由 .github/workflows/gh-fetch.yml 在 workflow_dispatch 时调用：读取 jobs_json，
在 Runner 侧下载并写入 --out/files/<jobId>/...，结构化结果写入
--out/fetch-result.json（同时追加到 GITHUB_STEP_SUMMARY）。

仅使用 Python 标准库；不读取、不写入任何自定义 secret。
"""

import argparse
import fnmatch
import hashlib
import json
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

UA = "gh-fetch-runner/1.0"
ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
SHA_RE = re.compile(r"^[0-9a-fA-F]{7,40}$")
CHUNK = 1 << 16
DEFAULT_TIMEOUT = 300
DEFAULT_MAX_BYTES = 200 * 1024 * 1024


class FetchError(RuntimeError):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


def _base(env_name, default):
    return os.environ.get(env_name, default).rstrip("/")


def _validate_repo(repo):
    if not isinstance(repo, str):
        raise FetchError("repo 必须是 OWNER/REPO 字符串")
    parts = repo.strip().split("/")
    if len(parts) != 2 or not all(parts) or any(
        p in (".", "..") or any(c in p for c in " \t\r\n?#") for p in parts
    ):
        raise FetchError(f"仓库格式应为 OWNER/REPO: {repo}")
    return repo.strip()


def _validate_ref(ref, label="ref"):
    if not isinstance(ref, str) or not ref.strip():
        raise FetchError(f"{label} 不能为空")
    ref = ref.strip()
    if ".." in ref or ref.startswith("/") or any(c in ref for c in " \t\r\n?#"):
        raise FetchError(f"非法 {label}: {ref}")
    return ref


def _validate_rel_path(path):
    if not isinstance(path, str) or not path.strip():
        raise FetchError("path 不能为空")
    path = path.strip()
    norm = os.path.normpath(path).replace("\\", "/")
    if (
        path.startswith("/")
        or norm in (".", "..")
        or norm.startswith("../")
        or "/../" in norm
        or "\\" in path
    ):
        raise FetchError(f"非法路径（不得越界）: {path}")
    return norm


def _safe_filename(name):
    if not isinstance(name, str) or not name or "/" in name or "\\" in name or name in (".", ".."):
        raise FetchError(f"非法文件名: {name!r}")
    if any(c in name for c in "\r\n\t"):
        raise FetchError(f"非法文件名: {name!r}")
    return name


def _sanitize(text):
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", text).strip("._")
    return cleaned or "ref"


def _download(url, dest, timeout, max_bytes, headers=None):
    """流式下载到 dest（先写 .part 再原子替换），返回 (bytes, sha256)。"""
    req = urllib.request.Request(url, headers={"User-Agent": UA, **(headers or {})})
    deadline = time.monotonic() + timeout
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(dest.name + ".part")
    digest = hashlib.sha256()
    total = 0
    try:
        with urllib.request.urlopen(req, timeout=max(1.0, timeout)) as resp:
            content_length = resp.headers.get("Content-Length")
            if content_length and content_length.isdigit() and int(content_length) > max_bytes:
                raise FetchError(
                    f"体积 {content_length} 超过上限 {max_bytes} bytes",
                    status=getattr(resp, "status", None),
                )
            with open(part, "wb") as handle:
                while True:
                    if time.monotonic() > deadline:
                        raise FetchError(f"下载超时（>{timeout:g}s）")
                    chunk = resp.read(CHUNK)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_bytes:
                        raise FetchError(f"体积超过上限 {max_bytes} bytes")
                    digest.update(chunk)
                    handle.write(chunk)
        os.replace(part, dest)
        return total, digest.hexdigest()
    except urllib.error.HTTPError as exc:
        _cleanup(part)
        raise FetchError(f"HTTP {exc.code} {exc.reason}: {url}", status=exc.code) from exc
    except FetchError:
        _cleanup(part)
        raise
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        _cleanup(part)
        raise FetchError(f"下载失败: {exc}") from exc


def _cleanup(path):
    try:
        path.unlink()
    except OSError:
        pass


def _api_get_json(url, timeout, token):
    """请求 GitHub API；带 token 被拒（403/404）时回退匿名重试一次。"""
    attempts = [True, False] if token else [False]
    last = None
    for use_token in attempts:
        headers = {"User-Agent": UA, "Accept": "application/vnd.github+json"}
        if use_token:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=max(1.0, timeout)) as resp:
                raw = resp.read()
            return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            last = exc
            if use_token and exc.code in (401, 403, 404):
                continue
            raise FetchError(f"GitHub API HTTP {exc.code}: {url}", status=exc.code) from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise FetchError(f"访问 GitHub API 失败: {exc}") from exc
        except (ValueError, UnicodeDecodeError) as exc:
            raise FetchError(f"GitHub API 返回非 JSON: {url}") from exc
    raise FetchError(f"GitHub API 失败: {last}", status=getattr(last, "code", None))


def fetch_snapshot(job, files_root, timeout, max_bytes):
    repo = _validate_repo(job.get("repo"))
    ref = _validate_ref(job.get("ref") or "main")
    fmt = job.get("format") or "zip"
    if fmt not in ("zip", "tar.gz"):
        raise FetchError(f"snapshot format 只支持 zip / tar.gz: {fmt}")
    codeload = _base("GH_FETCH_CODELOAD_BASE", "https://codeload.github.com")
    encoded_ref = urllib.parse.quote(ref, safe="/")
    if SHA_RE.match(ref):
        candidates = [f"{codeload}/{repo}/{fmt}/{encoded_ref}"]
    else:
        candidates = [
            f"{codeload}/{repo}/{fmt}/refs/heads/{encoded_ref}",
            f"{codeload}/{repo}/{fmt}/refs/tags/{encoded_ref}",
        ]
    filename = f"{_sanitize(repo.split('/')[1])}-{_sanitize(ref)}.{fmt}"
    dest = files_root / filename
    last_error = None
    for url in candidates:
        try:
            size, sha = _download(url, dest, timeout, max_bytes)
            return {
                "url": url,
                "files": [{
                    "path": f"files/{job['id']}/{filename}",
                    "bytes": size,
                    "sha256": sha,
                    "url": url,
                }],
            }
        except FetchError as exc:
            last_error = exc
            if exc.status != 404:
                raise
    raise FetchError(f"codeload 未找到 ref {ref}: {last_error}")


def fetch_file(job, files_root, timeout, max_bytes):
    repo = _validate_repo(job.get("repo"))
    ref = _validate_ref(job.get("ref") or "main")
    paths = job.get("paths")
    if not isinstance(paths, list) or not paths:
        raise FetchError("file 类型需要非空 paths 数组")
    raw_base = _base("GH_FETCH_RAW_BASE", "https://raw.githubusercontent.com")
    entries = []
    seen = set()
    for raw_path in paths:
        rel = _validate_rel_path(raw_path)
        if rel in seen:
            continue
        seen.add(rel)
        quoted = urllib.parse.quote(rel, safe="/")
        url = f"{raw_base}/{repo}/{urllib.parse.quote(ref, safe='/')}/{quoted}"
        dest = files_root / rel
        size, sha = _download(url, dest, timeout, max_bytes)
        entries.append({
            "path": f"files/{job['id']}/{rel}",
            "bytes": size,
            "sha256": sha,
            "url": url,
        })
    return {"url": None, "files": entries}


def fetch_release(job, files_root, timeout, max_bytes, token):
    repo = _validate_repo(job.get("repo"))
    tag = job.get("tag") or "latest"
    tag = _validate_ref(tag, "tag")
    api_base = _base("GH_FETCH_API_BASE", "https://api.github.com")
    if tag == "latest":
        url = f"{api_base}/repos/{repo}/releases/latest"
    else:
        url = f"{api_base}/repos/{repo}/releases/tags/{urllib.parse.quote(tag, safe='')}"
    data = _api_get_json(url, timeout, token)
    assets = [a for a in data.get("assets", []) if isinstance(a, dict)]
    patterns = job.get("assets") or []
    if not isinstance(patterns, list) or any(not isinstance(p, str) or not p for p in patterns):
        raise FetchError("release assets 必须是非空字符串数组（支持 glob）")
    selected = []
    for asset in assets:
        name = asset.get("name") or ""
        if not patterns or any(fnmatch.fnmatch(name, pattern) for pattern in patterns):
            selected.append(asset)
    if not selected:
        available = ", ".join(str(a.get("name")) for a in assets) or "无"
        raise FetchError(f"未匹配到 release 资产（现有: {available}）")
    entries = []
    for asset in selected:
        name = _safe_filename(asset.get("name"))
        download_url = asset.get("browser_download_url")
        if not download_url:
            raise FetchError(f"release 资产缺少 browser_download_url: {name}")
        expected_size = asset.get("size")
        if isinstance(expected_size, int) and expected_size > max_bytes:
            raise FetchError(f"资产 {name} 体积 {expected_size} 超过上限 {max_bytes} bytes")
        dest = files_root / name
        size, sha = _download(download_url, dest, timeout, max_bytes)
        if isinstance(expected_size, int) and size != expected_size:
            raise FetchError(f"资产 {name} 大小不符: {size} != {expected_size}")
        digest = asset.get("digest") or ""
        if isinstance(digest, str) and digest.startswith("sha256:"):
            expected_sha = digest.split(":", 1)[1].strip().lower()
            if expected_sha and expected_sha != sha:
                raise FetchError(f"资产 {name} sha256 不符: {sha} != {expected_sha}")
        entries.append({
            "path": f"files/{job['id']}/{name}",
            "bytes": size,
            "sha256": sha,
            "url": download_url,
        })
    return {"url": None, "files": entries}


def run_jobs(jobs, out_dir, timeout, max_bytes):
    files_dir = out_dir / "files"
    results = []
    seen_ids = set()
    for raw in jobs:
        started = time.perf_counter()
        entry = {
            "id": None,
            "type": None,
            "ok": False,
            "repo": None,
            "ref": None,
            "bytes": 0,
            "sha256": None,
            "url": None,
            "files": [],
            "elapsedMs": None,
            "error": None,
        }
        job_id = raw.get("id") if isinstance(raw, dict) else None
        try:
            if not isinstance(raw, dict):
                raise FetchError("job 必须是 JSON 对象")
            if not isinstance(job_id, str) or not ID_RE.match(job_id):
                raise FetchError(f"非法 job id（仅字母数字 . _ -，1~64 位）: {job_id!r}")
            if job_id in seen_ids:
                raise FetchError(f"job id 重复: {job_id}")
            seen_ids.add(job_id)
            entry["id"] = job_id
            job_type = raw.get("type")
            entry["type"] = job_type
            job_dir = files_dir / job_id
            if job_dir.exists():
                shutil.rmtree(job_dir)
            job_dir.mkdir(parents=True, exist_ok=True)
            repo = _validate_repo(raw.get("repo"))
            entry["repo"] = repo
            if job_type == "snapshot":
                entry["ref"] = (raw.get("ref") or "main").strip()
                outcome = fetch_snapshot(raw, job_dir, timeout, max_bytes)
            elif job_type == "file":
                entry["ref"] = (raw.get("ref") or "main").strip()
                outcome = fetch_file(raw, job_dir, timeout, max_bytes)
            elif job_type == "release":
                entry["ref"] = (raw.get("tag") or "latest").strip()
                token = (os.environ.get("GH_FETCH_TOKEN") or "").strip()
                outcome = fetch_release(raw, job_dir, timeout, max_bytes, token)
            else:
                raise FetchError(f"不支持的 job type: {job_type!r}（支持 snapshot / file / release）")
            entry["files"] = outcome["files"]
            entry["url"] = outcome.get("url")
            entry["bytes"] = sum(int(f.get("bytes") or 0) for f in outcome["files"])
            entry["sha256"] = (
                outcome["files"][0].get("sha256") if len(outcome["files"]) == 1 else None
            )
            entry["ok"] = True
        except FetchError as exc:
            entry["error"] = str(exc)
        except Exception as exc:  # noqa: BLE001
            entry["error"] = f"未预期错误: {type(exc).__name__}: {exc}"
        if not entry["ok"] and job_id and ID_RE.match(str(job_id)):
            shutil.rmtree(files_dir / job_id, ignore_errors=True)
        entry["elapsedMs"] = round((time.perf_counter() - started) * 1000, 1)
        results.append(entry)
    return results


def write_summary(result, summary_path):
    lines = [
        "## gh-fetch",
        "",
        "| id | type | repo | ref/tag | ok | bytes | error |",
        "|---|---|---|---|---|---|---|",
    ]
    for item in result["results"]:
        err = (item.get("error") or "").replace("|", "/").replace("\n", " ")[:120]
        lines.append(
            "| {} | {} | {} | {} | {} | {} | {} |".format(
                item.get("id") or "-",
                item.get("type") or "-",
                item.get("repo") or "-",
                item.get("ref") or "-",
                "ok" if item.get("ok") else "fail",
                item.get("bytes") or 0,
                err or "-",
            )
        )
    lines.append("")
    summary = result.get("summary", {})
    lines.append(
        "attempted={attempted} ok={ok} failed={failed}".format(
            attempted=summary.get("attempted", 0),
            ok=summary.get("ok", 0),
            failed=summary.get("failed", 0),
        )
    )
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="GitHub Actions Runner 通用拉取")
    parser.add_argument("--jobs-json", default=None, help="job 数组 JSON（缺省读环境变量 GH_FETCH_JOBS）")
    parser.add_argument("--out", default="fetch-out", help="输出目录（默认 fetch-out）")
    parser.add_argument("--timeout-sec", type=int, default=DEFAULT_TIMEOUT, help="单 job 超时（秒）")
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES, help="单 job 体积上限")
    parser.add_argument("--summary", default=os.environ.get("GITHUB_STEP_SUMMARY", ""))
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    raw_jobs = args.jobs_json if args.jobs_json is not None else os.environ.get("GH_FETCH_JOBS", "")
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    error = None
    jobs = []
    try:
        parsed = json.loads(raw_jobs)
        if not isinstance(parsed, list) or not parsed:
            raise FetchError("jobs_json 必须是非空 JSON 数组")
        jobs = parsed
    except (ValueError, FetchError) as exc:
        error = f"jobs_json 非法: {exc}"
    timeout = max(1, int(args.timeout_sec))
    max_bytes = max(1, int(args.max_bytes))
    results = [] if error else run_jobs(jobs, out_dir, timeout, max_bytes)
    ok_count = sum(1 for item in results if item.get("ok"))
    result = {
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "runner": {
            "GITHUB_RUN_ID": os.environ.get("GITHUB_RUN_ID"),
            "GITHUB_RUN_ATTEMPT": os.environ.get("GITHUB_RUN_ATTEMPT"),
            "GITHUB_REF": os.environ.get("GITHUB_REF"),
            "GITHUB_SHA": os.environ.get("GITHUB_SHA"),
            "python": sys.version.split()[0],
        },
        "inputs": {"timeoutSec": timeout, "maxBytes": max_bytes},
        "results": results,
        "summary": {
            "attempted": len(results),
            "ok": ok_count,
            "failed": len(results) - ok_count,
        },
        "error": error,
    }
    result_path = out_dir / "fetch-result.json"
    tmp_path = result_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp_path, result_path)
    try:
        write_summary(result, args.summary)
    except OSError as exc:
        print(f"写 step summary 失败: {exc}", file=sys.stderr)
    if error:
        print(f"✗ {error}", file=sys.stderr)
        return 1
    for item in results:
        if item["ok"]:
            print(f"✓ {item['id']} ({item['type']}): bytes={item['bytes']} files={len(item['files'])}")
        else:
            print(f"✗ {item['id']} ({item['type']}): {item['error']}")
    return 0 if ok_count == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
