# gh-fetch

GitHub Actions Runner 通用拉取通道：在公开仓库的托管 Runner（GitHub 网络内）按 `workflow_dispatch` 拉取 github.com 内容（仓库源码快照 / 指定文件 / Release 资产），通过一次性 cloudflared Quick Tunnel 以反代流式（tar chunked）回传本机校验落盘；不写 artifact（避免 artifact 500MB 额度限制，可覆盖大文件）。

用途：本机到 `github.com` / `release-assets.githubusercontent.com` 直连不稳定或不可达时，作为内部按需下载 github.com 内容的第一方主力回源通道。**不是**对外下载服务 / CDN，不做定时调度或批量镜像。

配套本地脚本：`cf-download-bridge` 技能仓库的 `skills/cf-download-bridge/scripts/gh_fetch.py`（通用拉取）与 `scripts/gh_docker_stream.py`（Docker 流式反代兜底）。

## 输入（`workflow_dispatch`）

| 输入 | 默认 | 说明 |
|---|---|---|
| `jobs_json` | 必填 | JSON 数组，每项一个 job（见下） |
| `timeout_sec` | `300` | 单 job 超时（秒） |
| `max_bytes` | `4294967296` | 单 job 体积上限（4GiB），超限该 job 失败不截断 |
| `topic` | 必填 | ntfy.sh 随机 topic（本机生成，发布 ready/done/error） |
| `token` | 必填 | 一次性路径 token（流式 URL `https://xxx.trycloudflare.com/<token>/archive.tar`，只允许下载一次） |
| `hold_sec` | `900` | 等待本机读取的最长秒数（1~3600） |

job 形态：

```json
[
  {"id": "snap-1", "type": "snapshot", "repo": "owner/repo", "ref": "main", "format": "zip"},
  {"id": "file-1", "type": "file", "repo": "owner/repo", "ref": "main", "paths": ["a/b.py"]},
  {"id": "rel-1", "type": "release", "repo": "owner/repo", "tag": "latest", "assets": ["*.zip"]}
]
```

- `snapshot`：`codeload.github.com` 下载源码包（`format` 为 `zip` / `tar.gz`；`ref` 依次尝试 branch、tag，40 位/短 sha 直接按 commit）。
- `file`：`raw.githubusercontent.com` 下载指定 ref 下的若干相对路径文件。
- `release`：经 API 取 `latest` 或指定 `tag` 的 release，按 `assets`（精确名或 glob，留空=全部）下载，核对 `size` 与 `digest`（`sha256:` 存在时）。

## 输出（反代流式，不写 artifact）

- Runner 侧先把 job 拉取到临时目录（`fetch-result.json` + `files/<jobId>/...`），再通过一次性 token 路径 `/archive.tar` 以 HTTP chunked 把临时目录打成 tar 流发给本机；`cloudflared` Quick Tunnel 暴露 HTTPS，`ntfy.sh` 随机 topic 发布 `ready`（url / runId）→ `done`（tar 的 `bytes` / `sha256` / summary）。
- 本机流式解包 tar 到临时目录，复算每个文件 sha256 / 字节数并与 `fetch-result.json` 对账，通过后才原子落盘到目标目录。
- `fetch-result.json`：`results[]` 每项含 `id/type/ok/repo/ref/bytes/sha256/url/files[]/elapsedMs/error`；`summary` 含 `attempted/ok/failed`；失败项如实落盘。
- 运行摘要写入 Actions Step Summary。
- 限制：依赖第三方 Cloudflare Quick Tunnel（实测约 0.6MB/s、无 SLA）与 `ntfy.sh`；随机路径 token 鉴权，仅内部低量按需。

## Docker 镜像流式反代（`docker-stream.yml`）

镜像源全挂或 `docker pull` 失败时的内部按需单镜像兜底；不写 artifact，直接流式回传到本机 `docker load`。脚本：`docker_stream_server.py`（Runner 侧），配套本机 `cf-download-bridge` 的 `scripts/gh_docker_stream.py`。

输入（`workflow_dispatch`）：

| 输入 | 默认 | 说明 |
|---|---|---|
| `image` | 必填 | Docker Hub 镜像名（`nginx:latest` / `pytorch/pytorch:2.5.1`） |
| `topic` | 必填 | ntfy.sh 随机 topic（本机生成，发布 ready/done/error 消息） |
| `token` | 必填 | 一次性路径 token（流式 URL `https://xxx.trycloudflare.com/<token>/image.tar`，只允许下载一次） |
| `hold_sec` | `900` | 等待本机读取的最长秒数（1~3600） |
| `max_bytes` | `4294967296`（4GiB） | 镜像 tar 体积上限，超限中止并回报失败 |

流程：`docker pull` → 127.0.0.1 随机端口 HTTP 服务（`docker save` stdout 按 HTTP chunked 写出，单次 token 路径）→ cloudflared Quick Tunnel 暴露 HTTPS → ntfy.sh 发布 `{"kind":"ready","url":...,"imageId":...}` → 本机流式写 `docker load` 并计算 sha256/bytes → Runner 发布 `{"kind":"done","imageId":...,"bytes":...,"sha256":...}` → 本机核对一致才算成功；失败发布 `{"kind":"error","error":...}`。

限制：依赖第三方 Cloudflare Quick Tunnel（实测约 0.6MB/s、无 SLA）与 `ntfy.sh`；随机路径 token 鉴权，仅内部低量按需；Docker Hub 匿名限额 `100;w=3600`（共享 Runner IP）；每 job 仅单镜像。

## 安全与边界

- `permissions: contents: read`，不使用任何自定义 secret；`github.token` 仅用于读取 release 元数据（跨仓被拒时自动匿名回退）。
- 仅下载公开仓库公开内容；run 日志公开，不打印私有内容。
- 体积护栏：单 job `max_bytes`（默认 4GiB）；不再受 artifact 500MB 存储额度限制，但受 Runner 30~60 分钟 job 超时、Quick Tunnel 吞吐与本地磁盘限制。

## 本地自检

```bash
python3 -m unittest -v test_fetch_jobs.py test_fetch_stream.py test_docker_stream.py
```

工作流触发后，本地取回方式见 `cf-download-bridge` 技能 `references/github-actions-fetch.md`。
