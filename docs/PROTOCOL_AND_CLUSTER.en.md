# Plinth taskd Protocol, Multi-Region Cluster & Operations Reference

> Back to [README.en.md](../README.en.md) | [简体中文](./PROTOCOL_AND_CLUSTER.md)

## 1. Authentication & Build Requirements

- Requires **Go 1.26.0+**.
- Configure a shared secret via `-token` or `"token"` in JSON. All management APIs and outbound HTTP callbacks use the `X-Taskd-Token` header (not a cryptographic signature).
- `strict_auth` defaults to `false` (logs `SECURITY WARNING` on non-loopback listeners without a token); set `-strict-auth` or `"strict_auth": true` to refuse startup.
- Dashboard credentials are kept in tab `sessionStorage`; `/api/health` remains public.

## 2. Public HTTP Contract & Lifecycle

- `POST /api/jobs`: returns HTTP `200` `{"ok":true,"job":{...},"duplicate":false}` (or `duplicate:true` on active `unique_key` hit); returns HTTP `503` on storage write failure.
- `GET /api/jobs?queue=serial_default&status=dead&limit=100`: `limit` defaults to 100, max 5000.
- `POST /api/jobs/<id>/retry`: re-queues a terminal job back to `pending`.
- `POST /api/schedules/reload` (or `SIGHUP`): hot-reloads `schedule_files` and `schedule_command` without restarting.
- `GET /api/nodes`: returns active nodes (Redis 10s heartbeat / 30s TTL; file/MySQL returns local process).

### Deduplication & Retry Semantics

- `unique_key` deduplicates only active (`pending`/`running`) jobs in the same queue; handlers must still be idempotent.
- Exit code `64`, HTTP `400/422`, or `X-Taskd-No-Retry: 1` marks a job non-retryable (`dead`) and bubbles `NoRetry` across `pipeline` stages.
- `SIGTERM`/`SIGINT` stops dispatch and allows a 10-second grace period; remaining jobs are PGID-killed and returned to `pending` with the attempt refunded.
- Logs retain up to 32 KiB per stream (`stdout`/`stderr`); HTTP callback bodies retain up to 64 KiB.

## 3. Multi-Region / Multi-Node Affinity

Share a **Redis** or **MySQL** store across workers (`file` driver is single-node only):

```json
{
  "driver": "redis",
  "redis_addr": "127.0.0.1:6379",
  "region": "sg",
  "node_id": "sg-1",
  "tags": ["primary", "batch"],
  "php_env": { "APP_ENV": "prod_sg" }
}
```

- Jobs and crons accept `target_regions`, `target_nodes`, and `target_tags` (OR within a dimension, AND across dimensions).
- `php-cli` and `shell` executors inherit `os.Environ()`, overlay `php_env`, and inject `TASKD_REGION` and `TASKD_NODE_ID`.
- MySQL startup auto-migrates lease and affinity columns via `INFORMATION_SCHEMA` (MySQL 5.7+, requires `ALTER`).

## 4. Declarative Schedule Bundles (`schedule_files` / `schedule_command`)

- `schedule_files` (or `-schedule-file`): JSON files or `filepath.Glob` patterns resolved relative to the main config file.
- `schedule_command`: argv command executed in `php_work_dir` (with `php_env`, 30s timeout) emitting a schedule JSON bundle on stdout.
- Merge order: `schedule_files` → `schedule_command` → inline `config.json` `queues` / `crons`.
- Normalization: `mode: "serial"` forces `concurrency: 1`; cron `stages` sugar compiles to `executor: "pipeline"` and `partition_key: "cron:<id>"`.
