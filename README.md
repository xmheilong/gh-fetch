# gh-fetch

GitHub Actions Runner 通用拉取通道：在公开仓库的托管 Runner（GitHub 网络内）按 `workflow_dispatch` 拉取 github.com 内容（仓库源码快照 / 指定文件 / Release 资产），打包为 artifact，供本机按需取回校验。

用途：本机到 `github.com` / `release-assets.githubusercontent.com` 直连不稳定或不可达时，作为内部按需下载 github.com 内容的第一方主力回源通道。**不是**对外下载服务 / CDN，不做定时调度或批量镜像。

配套本地脚本：`cf-download-bridge` 技能仓库的 `skills/cf-download-bridge/scripts/gh_fetch.py`。

## 输入（`workflow_dispatch`）

| 输入 | 默认 | 说明 |
|---|---|---|
| `jobs_json` | 必填 | JSON 数组，每项一个 job（见下） |
| `timeout_sec` | `300` | 单 job 超时（秒） |
| `max_bytes` | `209715200` | 单 job 体积上限（200MB），超限该 job 失败不截断 |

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

## 输出

- artifact `gh-fetch-result`（保留 14 天）：`fetch-result.json` + `files/<jobId>/...`
- `fetch-result.json`：`results[]` 每项含 `id/type/ok/repo/ref/bytes/sha256/url/files[]/elapsedMs/error`；`summary` 含 `attempted/ok/failed`；失败项如实落盘。
- 运行摘要写入 Actions Step Summary。

## 安全与边界

- `permissions: contents: read`，不使用任何自定义 secret；`github.token` 仅用于读取 release 元数据（跨仓被拒时自动匿名回退）。
- 仅下载公开仓库公开内容；run 日志公开，不打印私有内容。
- 体积护栏：单 job `max_bytes`；Free 计划 artifact 存储额度 500MB，超大文件不适合走本通道。

## 本地自检

```bash
python3 -m unittest -v test_fetch_jobs.py
```

工作流触发后，本地取回方式见 `cf-download-bridge` 技能 `references/github-actions-fetch.md`。
