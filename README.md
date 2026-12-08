# Plinth taskd（磐台异步任务与定时调度引擎）

**简体中文** | [English](./README.en.md)

> **专为 PHP、脚本与 HTTP 服务打造的零 Swoole 单二进制 Go 异步任务队列与 Cron 调度引擎（MIT License）**
>
> Single-binary Go async job queue & Cron scheduler for PHP, HTTP & script workers — zero Swoole, optional zero Redis (`file` / `mysql` / `redis`), PGID process-group timeout kill, deduplication, partition serialization & retry backoff.

[![License: MIT](https://img.shields.io/badge/License-MIT-amber.svg)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8.svg)](https://go.dev/)

- **官网与在线文档**：https://plinth-lab.com/
- **全栈实机后台演示**：https://demo.plinth-lab.com/
- **开源全家桶**：[deckcore-community](https://github.com/plinth-lab/deckcore-community) · [deckcore-ui](https://github.com/plinth-lab/deckcore-ui) · [deckcore-grid](https://github.com/plinth-lab/deckcore-grid) · [taskd](https://github.com/plinth-lab/taskd)
- **技术交流 QQ 群**：`1134554599` · **商务邮箱**：`contact@plinth-lab.com`

---

## 为什么选择 taskd？

大量 PHP / 脚本类中小研发团队并不想为了跑异步导出、Webhook 回调和定时任务去维护 Redis + Supervisor + RabbitMQ + XXL-Job 整套重型设施：

- **开箱零外部依赖**：默认 `-driver=file` 单二进制直接启动；集群/生产环境可无缝切换 `mysql` 或 `redis` 存储驱动（内置分布式 Lua 锁与租约崩溃自动回收）。
- **进程组（`PGID`）级超时强杀**：任务超时或终止时自动连带清理子进程树，彻底杜绝 PHP/Shell 孤儿进程。
- **生产级防重与保序原语**：原生支持 `unique_key` 幂等防重、`partition_key` 同租户/同业务严格串行且跨分区并行、`delay_sec` 延迟投递、以及自定义 `retry_delays` 退避重试。
- **框架无关的多执行器**：支持 `php-cli`（可配置 `php_entry` 与 `php_command`，兼容 Laravel `artisan`、ThinkPHP `think`、Symfony `bin/console` 或任意 PHP 脚本）、`http`（带 `X-Taskd-Token` 签名的 POST 回调）、`shell` 以及多步编排 `pipeline`。
- **简洁 REST API**：可与 **磐台 DeckCore** 任务中心 UI 及 `TaskdClient` PHP SDK 直接对接，也可被任意语言通过 HTTP JSON 调用。

---

## 快速上手

```bash
# 1. 本地编译
go build -o bin/taskd ./cmd/taskd

# 2. 复制并修改配置
cp config.example.json config.local.json

# 3. 启动引擎
./bin/taskd -config config.local.json
```

### 通过 HTTP 派发异步任务

```bash
curl -X POST http://127.0.0.1:8090/api/jobs \
  -H "Content-Type: application/json" \
  -H "X-Taskd-Token: change-me-in-production" \
  -d '{
    "queue": "parallel_default",
    "executor": "http",
    "handler": "https://api.example.com/internal/exports/run",
    "args": ["export-2026-12-08"],
    "unique_key": "export:tenant-42:2026-12-08",
    "partition_key": "tenant-42",
    "max_retries": 3,
    "retry_delays": [10, 60, 300]
  }'
```

### 一键跨平台静态交叉编译

```bash
./build.sh
```

将在 `bin/{linux-amd64,linux-arm64,darwin-arm64,darwin-amd64}/taskd` 生成零 CGO 静态二进制，并附带 `deploy/taskd.service`（systemd）与 `deploy/taskd-ensure.sh`（Crontab 守护）模板。

---

## 需要可视化任务中心、RBAC 审计与完整企业后台？

配合 **磐台 DeckCore** 可直接获得可视化任务队列启停、Cron 编排与手动触发、一键重试日志查看、拒绝优先 RBAC 审计、AI 自助导数与十万行类 Excel 报表：

- **版本与永久买断定价**：https://plinth-lab.com/pricing
- **全栈实机演示**：https://demo.plinth-lab.com/

## License

[MIT](./LICENSE) © 2026 Plinth Lab (磐石工坊)
