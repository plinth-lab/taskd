# Plinth taskd

[简体中文](./README.md) | **English**

> **Single-binary Go async job queue & Cron scheduler for PHP, scripts, and HTTP workers (MIT License).**
>
> Zero Swoole, optional zero Redis (`file` / `mysql` / `redis` storage drivers), process-group timeout killing, `unique_key` deduplication, `partition_key` per-tenant serialization, backoff retries, and multi-step pipelines.

[![License: MIT](https://img.shields.io/badge/License-MIT-amber.svg)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26.0%2B-00ADD8.svg)](https://go.dev/)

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

### Pipeline Multi-Stage Orchestration Example

For `executor: "pipeline"`, `args` is a **2D array of stages** (outer array runs sequentially; inner array branches run in parallel; a branch may specify `chain` for sequential sub-steps; any sub-step returning exit code `64` or HTTP `400/422` propagates `NoRetry` so the pipeline moves directly to `dead` without rerunning completed stages):

```bash
curl -X POST http://127.0.0.1:8090/api/jobs \
  -H "Content-Type: application/json" \
  -H "X-Taskd-Token: change-me-in-production" \
  -d '{
    "queue": "parallel_default",
    "executor": "pipeline",
    "handler": "daily-reconcile",
    "args": [
      [
        { "executor": "php-cli", "handler": "Reconcile/pullMeta", "args": ["2026-12-08"] },
        { "executor": "php-cli", "handler": "Reconcile/pullGoogle", "args": ["2026-12-08"] }
      ],
      [
        {
          "chain": [
            { "executor": "php-cli", "handler": "Reconcile/merge", "args": ["2026-12-08"] },
            { "executor": "http", "handler": "https://api.example.com/internal/notify" }
          ]
        }
      ]
    ]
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


## Authentication and build requirements

Build with **Go 1.26.0 or newer**, matching `go.mod`. Older toolchains are not a verified target for the current dependency set.

Set `-token YOUR_SECRET` or `"token": "YOUR_SECRET"` in the JSON configuration. API clients and HTTP callback receivers use the **`X-Taskd-Token` authentication header**, a shared secret, not a cryptographic signature. For backward compatibility, `strict_auth` defaults to `false`: a non-loopback listener without a token emits a prominent `SECURITY WARNING` and continues starting. Set `-strict-auth` or `"strict_auth": true` to reject that configuration. An explicit `-strict-auth=true/false` overrides the config value. Enable strict mode and a non-blank token in production. Use HTTPS or a trusted TLS reverse proxy for remote access.

In the Dashboard, enter the token and choose **保存并刷新**. It is retained in `sessionStorage` for the current tab; **清除凭据** removes it. Authentication and request failures appear above the tables. `/api/health` remains public for health checks.

## Public protocol and reliability contract

Existing HTTP routes, request fields and successful responses remain compatible. `POST /api/jobs` still returns HTTP 200 with `{"ok":true,"job":{...},"duplicate":false}`. Active duplicates return the existing job with `duplicate:true`. A storage write failure returns HTTP 503 with `{"ok":false,"error":"..."}` and must not be treated as accepted work. `GET /api/jobs?queue=serial_default&status=dead&limit=100` supports filtering; the default limit is 100 and its maximum is 5000.

### php-cli arguments

Arguments are passed as separate argv entries without shell interpolation:

```text
<php_bin> <php_entry> [<php_command>] <handler> --args-base64=<base64(JSON(args))> --job-id=<job.ID>
```

`php_entry` defaults to `artisan`; an empty `php_command` is omitted. The working directory is `php_work_dir`. Missing args encode as the JSON empty array `[]`, using standard Base64 over UTF-8 JSON. The PHP entrypoint should Base64-decode then JSON-decode `--args-base64`, and use `--job-id` to correlate logs. Exit code 0 means success; 64 means a non-retryable business failure; other nonzero exits use the configured retry budget. Argument names, ordering and encoding remain compatible.

### Deduplication window and terminal jobs

`unique_key` deduplicates only **pending/running jobs in the same queue**. It is not a permanent idempotency record: after a job reaches `succeeded` or `dead`, the same key may be enqueued again. Handlers must enforce business idempotency for external side effects. Redis internal `cron:` keys follow the same active-state window.

Claiming increments `attempts`; `max_retries` counts retries after the initial attempt, and `retry_delays` specifies delays in seconds. Exhausted retries or a non-retryable error result in terminal `dead`; legacy `failed` records remain readable. `POST /api/jobs/<id>/retry` manually returns a job to pending. SIGTERM/SIGINT stops dispatch first and allows 10 seconds for running jobs to finish. Jobs cancelled after that grace period return to pending with the interrupted attempt refunded, rather than becoming dead. Crashes and forced termination can still result in repeated execution; handlers should be idempotent.

Example terminal response from `GET /api/jobs/job_example` (optional fields appear when present; timestamps use RFC3339):

```json
{
  "ok": true,
  "job": {
    "id": "job_example",
    "queue": "serial_default",
    "executor": "php-cli",
    "handler": "Export/run",
    "args": [42],
    "unique_key": "export:42",
    "status": "dead",
    "attempts": 2,
    "max_retries": 1,
    "retry_delays": [10],
    "run_at": "2026-12-09T10:00:10+08:00",
    "created_at": "2026-12-09T10:00:00+08:00",
    "started_at": "2026-12-09T10:00:10+08:00",
    "finished_at": "2026-12-09T10:00:11+08:00",
    "duration_ms": 1000,
    "stderr": "export failed",
    "error": "exit status 1"
  }
}
```

List responses use `{"ok":true,"jobs":[...job objects...]}`. Command stdout and stderr each retain their first 32 KiB. HTTP responses retain their first 64 KiB while verifying the remainder was read completely; truncated or timed-out responses never count as success.

## Multi-Region & Multi-Node Affinity

Optional process settings are `region`, `node_id`, `tags`, and `php_env`. An empty `node_id` defaults to hostname; assign a unique ID to each process in a cluster. Explicit CLI flags `-region`, `-node-id`, and `-tags` (comma-separated) override JSON settings, including empty values to clear them.

```json
{
  "region": "sg",
  "node_id": "sg-1",
  "tags": [
    "primary",
    "batch"
  ],
  "php_env": {
    "APP_ENV": "prod_sg"
  }
}
```

Configure another process with region `us`, node ID `us-1`, and `APP_ENV=prod_us`. Share Redis address/DB/prefix or MySQL database/table_prefix to exchange jobs. The file driver is local only; do not share its snapshot between processes. Region metadata controls task placement; it does not change application databases, HTTP endpoints, or network routes automatically.

Jobs and crons accept optional `target_regions`, `target_nodes`, and `target_tags` arrays. Values within a dimension use OR; restricted dimensions use AND. Omitted or empty arrays impose no restriction. At least one target tag must be present on the node. Unmatched jobs stay pending until an eligible worker is available. Redis scans past foreign jobs without charging them against the local candidate scan budget.

Example cron entries (the same `target_*` fields work with `POST /api/jobs`):

```json
[
  {
    "id": "global",
    "expr": "0 * * * *",
    "queue": "serial_default",
    "executor": "shell",
    "handler": "echo global",
    "enabled": true
  },
  {
    "id": "sg-only",
    "expr": "0 * * * *",
    "queue": "serial_default",
    "executor": "shell",
    "handler": "echo sg",
    "enabled": true,
    "target_regions": [
      "sg"
    ],
    "target_nodes": [
      "sg-1"
    ],
    "target_tags": [
      "primary"
    ]
  },
  {
    "id": "us-only",
    "expr": "0 * * * *",
    "queue": "serial_default",
    "executor": "shell",
    "handler": "echo us",
    "enabled": true,
    "target_regions": [
      "us"
    ],
    "target_nodes": [
      "us-1"
    ]
  }
]
```

Unrestricted crons retain existing scheduling: Redis uses its global leader; file/MySQL retain local scheduling. Targeted crons run only on eligible schedulers and forward all constraints to their jobs. Redis additionally elects a scheduler per targeted cron among eligible nodes (90-second lease), independent of the global leader's region. MySQL retains active-job deduplication for concurrent dispatches and gains no global election guarantee. Handlers must remain idempotent; this is not an exactly-once guarantee.

php-cli and shell executors, including pipeline child steps, inherit `os.Environ()`, overlay `php_env`, then assign `TASKD_REGION` and `TASKD_NODE_ID`. Configuration cannot override these two metadata variables. The parent environment is unchanged; HTTP execution does not inject environment variables. Keep sensitive environment values out of public configuration repositories.

`GET /api/health` retains its existing fields and exposes `region`, `node_id`, and `tags`. `GET /api/nodes` uses the existing `X-Taskd-Token` policy and returns `{"ok":true,"nodes":[...]}` with `node_id`, `region`, `tags`, `started_at`, and `last_seen_at`. Redis reports every 10 seconds with a 30-second TTL; connection failures return storage errors without panicking. File/MySQL report this process only; MySQL has no shared node registry. An empty token follows the existing API authentication behavior.

MySQL startup checks `INFORMATION_SCHEMA` and adds three nullable TEXT columns to both job and cron tables. Old rows remain unrestricted. ALTER privileges are required; MySQL 5.7+ is supported. Upgrade all workers sharing storage before submitting targeted work: older workers ignore affinity, so mixed-version deployments cannot enforce placement.

---

## Declarative Schedule Bundles (`schedule_files` / `schedule_command`)

For multi-module applications (such as PHP `modules/<module>/schedule.php` orchestrators exporting JSON via `Schedule::toJson()`), you do not have to inline every queue and cron into the main `config.json`:

- **`schedule_files`** (`string[]`, or CLI `-schedule-file a.json,schedules/*.json`): loads one or more JSON schedule bundles or `filepath.Glob` patterns (relative paths resolve against the main config directory).
- **`schedule_command`** (`string[]`, optional): executes an argv command in `php_work_dir` (with `php_env` overlaid, 30s timeout) and parses its stdout as a schedule JSON bundle (e.g. `["php", "bin/run", "schedules:export"]`).
- **Merge precedence**: `schedule_files` → `schedule_command` → inline `queues` / `crons` in `config.json` (later entries override by `queue.name` or `cron.id`).
- **Hot reload**: trigger `POST /api/schedules/reload` (with `X-Taskd-Token`) or send `SIGHUP` (`kill -HUP <pid>`) to reload `schedule_files` and `schedule_command` without restarting the process.
- **Normalization & `stages` sugar**:
  - Queues accept `mode: "serial"` (normalized to `concurrency: 1`) and default `timeout_sec` to `300`.
  - Crons accept declarative `stages` (automatically compiled to `executor: "pipeline"`, `args: stages`, and default `partition_key: "cron:<id>"`), plus `target_regions` / `target_nodes` / `target_tags` (and singular aliases `target_region` / `target_node`).

```json
{
  "php_work_dir": "/var/www/your-app",
  "schedule_files": ["schedules/*.json"],
  "schedule_command": ["php", "bin/run", "schedules:export"]
}
```

## License

[MIT](./LICENSE) © 2026 Plinth Lab (磐石工坊)
