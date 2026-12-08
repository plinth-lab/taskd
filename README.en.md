# Plinth taskd

[简体中文](./README.md) | **English**

> **Single-binary Go async job queue & Cron scheduler for PHP, scripts, and HTTP workers (MIT License).**
>
> Zero Swoole, optional zero Redis (`file` / `mysql` / `redis` storage drivers), process-group timeout killing, `unique_key` deduplication, `partition_key` per-tenant serialization, backoff retries, and multi-step pipelines.

[![License: MIT](https://img.shields.io/badge/License-MIT-amber.svg)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8.svg)](https://go.dev/)

- **Website & Docs**: https://plinth-lab.com/
- **Full-Stack Admin Framework**: https://demo.plinth-lab.com/
- **Open-Source Suite**: [deckcore-community](https://github.com/plinth-lab/deckcore-community) · [deckcore-ui](https://github.com/plinth-lab/deckcore-ui) · [deckcore-grid](https://github.com/plinth-lab/deckcore-grid) · [taskd](https://github.com/plinth-lab/taskd)
- **Community QQ Group**: `1134554599` · **Contact**: `contact@plinth-lab.com`

---

## Why taskd?

Most PHP / script-heavy backend teams don't want to operate Redis + Supervisor + RabbitMQ + XXL-Job just to run async exports, webhooks, and scheduled jobs safely:

- **Zero external dependencies out of the box**: start immediately with `-driver=file`, or switch to `mysql` / `redis` (with distributed Lua lock + lease recovery) when scaling out.
- **Process-group (`PGID`) timeout killing**: terminating a timed-out PHP or shell job kills its entire child process tree cleanly—no zombie or orphan processes.
- **Idempotency & ordering primitives**: built-in `unique_key` deduplication, `partition_key` per-tenant/per-resource strict serialization with cross-partition parallelism, `delay_sec` scheduling, and custom `retry_delays` backoff.
- **Framework-agnostic executors**: `php-cli` (configurable `php_entry`: `artisan`, `think`, `bin/console`, or any PHP script), `http` (signed `X-Taskd-Token` POST callback), `shell`, and multi-step `pipeline`.
- **Clean REST API**: pairs seamlessly with **Plinth DeckCore**'s Task Center UI & `TaskdClient` PHP SDK, or any language via HTTP JSON.

---

## Quick Start

```bash
# 1. Build locally
go build -o bin/taskd ./cmd/taskd

# 2. Copy and edit config
cp config.example.json config.local.json

# 3. Run
./bin/taskd -config config.local.json
```

### Dispatch a Job via HTTP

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

### Cross-Compile Static Binaries

```bash
./build.sh
```

Outputs zero-CGO static binaries under `bin/{linux-amd64,linux-arm64,darwin-arm64,darwin-amd64}/taskd`.

---

## Need a Visual Task Center, RBAC Audit & Full Admin Console?

Pair `taskd` with **Plinth DeckCore** for a visual Task Center UI, one-click retry & queue pause/resume, RBAC deny-first authorization, audit logs, AI-assisted data exports, and 100k-row Excel-grade reporting:

- **Pricing & Live Demo**: https://plinth-lab.com/pricing
- **Live Admin Sandbox**: https://demo.plinth-lab.com/

## License

[MIT](./LICENSE) © 2026 Plinth Lab (磐石工坊)
