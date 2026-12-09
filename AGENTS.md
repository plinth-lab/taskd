# Plinth taskd — Agent Guide

## 1. Repository Role
- **Module**: `github.com/plinth-lab/taskd` (MIT License)
- **Scope**: Zero-Swoole, single-binary Go async job queue and Cron scheduler for PHP, HTTP, shell, and multi-stage `pipeline` workloads.
- **Toolchain**: Requires **Go 1.26.0+** (aligned with `go.mod`).

## 2. Architecture & Storage Drivers
- **Entrypoint**: `cmd/taskd/`
- **Core packages**: `internal/` (storage drivers, scheduler, executors, HTTP API, embedded dashboard).
- **Drivers**: `file` (zero external dependencies, single-process local only), `mysql` (MySQL 5.7+ with `INFORMATION_SCHEMA` incremental affinity column migration), `redis` (shared cluster with distributed Lua locks, 90s Cron leader lease, and 10s/30s node heartbeat).

## 3. Key Conventions & Pitfalls
- **Authentication**: Shared secret via `-token` or JSON `"token"`, transmitted in the **`X-Taskd-Token`** header on API calls and outbound `http` executor callbacks. `/api/health` remains public. Enable `-strict-auth` / `"strict_auth": true` in production so non-loopback empty tokens refuse to start.
- **Process-Group Kill**: Subprocesses run in isolated PGIDs so timeouts/cancellations terminate the entire child process tree.
- **`php-cli` Argv Contract**: Invoked without shell interpolation:
  `<php_bin> <php_entry> [<php_command>] <handler> --args-base64=<base64(JSON(args))> --job-id=<job.ID>`
  Exit code `0` = success, `64` = non-retryable business error (`dead`), other non-zero = retryable within `max_retries`.
- **`pipeline` Orchestration**: `args` is a **2D stage array** (outer array = sequential stages, inner array = parallel branches; a branch may use `{ "chain": [...] }` for sequential sub-steps). Any child returning exit code `64` or HTTP `400`/`422` bubbles `NoRetry` and marks the pipeline `dead` immediately.
- **Deduplication Window**: `unique_key` only deduplicates active (`pending`/`running`) jobs in the same queue; handlers must still be idempotent.
- **Multi-Region / Multi-Node Affinity**: Nodes declare `region`, `node_id`, `tags`, `php_env`; jobs/crons filter via `target_regions`, `target_nodes`, `target_tags`. `TASKD_REGION` and `TASKD_NODE_ID` are always injected into `php-cli`/`shell` environments and cannot be overridden by `php_env`.

## 4. Verification Commands
```bash
go test ./...
go build -o bin/taskd ./cmd/taskd
```
