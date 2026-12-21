# AGENTS.md · gh-fetch

公开 GitHub Actions workflow 仓库：为内部按需下载提供 github.com 内容的 Runner 侧通用拉取（snapshot / file / release，经反代流式回传，不写 artifact）与 Docker 镜像流式反代兜底（docker-stream）。

## 必守约定

1. 仅 `workflow_dispatch` 手动触发；`permissions: contents: read`；**禁止**在 workflow 或脚本中写入任何自定义 token/secret（仅用内置 `GITHUB_*` 环境变量与 `github.token`）。
2. 仅下载公开仓库公开内容；**不是**对外下载服务 / CDN，不做定时调度、批量镜像或对外代理。
3. 失败项必须如实写入 `fetch-result.json`（`ok=false` + `error`）并随 tar 流回传，不得静默吞掉或截断超大文件（超 `max_bytes` 直接报错）。
4. 本地必须先跑 `python3 -m unittest -v test_fetch_jobs.py test_fetch_stream.py test_docker_stream.py` 通过（退出码 0），再推送/触发 workflow。
5. 改变输入输出契约（`jobs_json` 结构、`fetch-result.json` 字段、`gh-fetch.yml` / `docker-stream.yml` 的 inputs/ntfy 消息字段/流式路径）必须同步 `README.md` 与 `cf-download-bridge` 技能仓库的 `references/github-actions-fetch.md` / `docker.md`。
6. GitHub 内容与 Docker 流式反代均不得写 artifact、不得使用自定义 secret；不得打印 `topic` / `token` / 一次性流式 URL；`gh-fetch.yml` 与 `docker-stream.yml` 只允许 `workflow_dispatch`。
