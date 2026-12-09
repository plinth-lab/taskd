# Plinth taskd (Async Job Queue & Cron Scheduler)

[简体中文](./README.md) | **English**

> **Single-binary Go async job queue & Cron scheduler built for PHP, scripts, and HTTP workers (MIT License)**
>
> Zero Swoole, optional zero Redis (`file` / `mysql` / `redis`), PGID process-group timeout kill, active deduplication, partition serialization, native 2D `pipeline` orchestration, multi-region affinity, and hot-reloadable schedule bundles.

[![License: MIT](https://img.shields.io/badge/License-MIT-amber.svg)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26.0%2B-00ADD8.svg)](https://go.dev/)

- **Website & Docs**: https://plinth-lab.com/
- **Live Admin Demo**: https://demo.plinth-lab.com/
- **Open-Source Suite**: [deckcore-community](https://github.com/plinth-lab/deckcore-community) · [deckcore-ui](https://github.com/plinth-lab/deckcore-ui) · [deckcore-grid](https://github.com/plinth-lab/deckcore-grid) · [taskd](https://github.com/plinth-lab/taskd)

---

## Highlights

- **Zero External Dependencies Out of the Box**: Starts with `-driver=file`; switch to `mysql` or `redis` for multi-node clusters with distributed leases and multi-region affinity.
- **Deduplication & Ordering**: Active `unique_key` deduplication, per-`partition_key` serialization, `delay_sec`, and custom `retry_delays`.
- **PGID Timeout Kill**: Kills the entire child process group on timeout, preventing orphaned PHP/Shell processes.
- **Multi-Executor & 2D `pipeline`**: Supports `php-cli`, `http`, `shell`, and native multi-stage serial/parallel `pipeline` with `chain` sub-steps.
- **Declarative Schedules & Hot Reload**: Load external `schedule_files` (with globs) or `schedule_command`, and hot-reload via `POST /api/schedules/reload` or `SIGHUP`.

---

## 1. Quick Start

```bash
go build -o bin/taskd ./cmd/taskd
cp config.example.json config.local.json
./bin/taskd -config config.local.json
```

---

## 2. PHP Integration Guide

### 2.1 Dispatching Jobs from PHP (HTTP JSON)

```php
<?php

function dispatchTaskdJob(string $handler, array $args = [], array $options = []): array
{
    $payload = array_merge([
        'queue' => 'parallel_default',
        'executor' => 'php-cli',
        'handler' => $handler,
        'args' => array_values($args),
        'unique_key' => 'export:tenant-42:2026-12-09',
        'partition_key' => 'tenant-42',
        'max_retries' => 3,
        'retry_delays' => [10, 60, 300],
    ], $options);

    $ch = curl_init('http://127.0.0.1:8090/api/jobs');
    curl_setopt_array($ch, [
        CURLOPT_POST => true,
        CURLOPT_RETURNTRANSFER => true,
        CURLOPT_TIMEOUT => 5,
        CURLOPT_HTTPHEADER => [
            'Content-Type: application/json',
            'X-Taskd-Token: change-me-in-production',
        ],
        CURLOPT_POSTFIELDS => json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES),
    ]);
    $body = curl_exec($ch);
    $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
    if ($body === false || $status < 200 || $status >= 300) {
        throw new \RuntimeException("taskd dispatch failed (HTTP {$status}): " . curl_error($ch));
    }
    return json_decode($body, true) ?: [];
}

// 1) Dispatch a single PHP CLI job
dispatchTaskdJob('Exports/run', ['tenant_id' => 42, 'date' => '2026-12-09']);

// 2) Dispatch a 2D serial/parallel pipeline
dispatchTaskdJob('daily-reconcile', [
    [
        ['executor' => 'php-cli', 'handler' => 'Reconcile/pullMeta', 'args' => ['2026-12-09']],
        ['executor' => 'php-cli', 'handler' => 'Reconcile/pullGoogle', 'args' => ['2026-12-09']],
    ],
    [
        [
            'chain' => [
                ['executor' => 'php-cli', 'handler' => 'Reconcile/merge', 'args' => ['2026-12-09']],
                ['executor' => 'http', 'handler' => 'https://api.example.com/internal/notify'],
            ],
        ],
    ],
], ['executor' => 'pipeline']);
```

### 2.2 Writing the PHP CLI Worker Entrypoint (`php-cli`)

`taskd` invokes your PHP entrypoint directly via argv (no shell interpolation):

```text
<php_bin> <php_entry> [<php_command>] <handler> --args-base64=<base64(JSON(args))> --job-id=<job.ID>
```

```php
<?php
// bin/task-runner.php ("php_entry": "bin/task-runner.php", "php_command": "")
$handler = $argv[1] ?? '';
$jobId = '';
$args = [];
foreach (array_slice($argv, 2) as $arg) {
    if (strpos($arg, '--job-id=') === 0) {
        $jobId = substr($arg, 9);
    } elseif (strpos($arg, '--args-base64=') === 0) {
        $decoded = base64_decode(substr($arg, 14), true);
        $args = is_string($decoded) ? (json_decode($decoded, true) ?: []) : [];
    }
}

try {
    MyTaskRouter::dispatch($handler, $args, $jobId);
    exit(0);  // 0 = succeeded
} catch (InvalidArgumentException $e) {
    fwrite(STDERR, $e->getMessage() . PHP_EOL);
    exit(64); // 64 = non-retryable business error -> dead immediately
} catch (Throwable $e) {
    fwrite(STDERR, $e->getMessage() . PHP_EOL);
    exit(1);  // other non-zero = retry per retry_delays
}
```

### 2.3 External Schedule Bundles & Hot Reload

Load modular PHP-exported schedule bundles directly in `config.json`:

```json
{
  "php_work_dir": "/var/www/your-app",
  "schedule_files": ["schedules/*.json"],
  "schedule_command": ["php", "bin/run", "schedules:export"]
}
```

Reload without restarting via `POST /api/schedules/reload` (`X-Taskd-Token`) or `kill -HUP <pid>`.

---

## 3. Cross-Compilation & Detailed Reference

```bash
./build.sh   # emits zero-CGO static binaries in bin/{linux,darwin}-{amd64,arm64}/taskd
```

- **Full Protocol, Multi-Region Affinity, Deduplication & Operations Reference**: [docs/PROTOCOL_AND_CLUSTER.en.md](./docs/PROTOCOL_AND_CLUSTER.en.md)
- **Config Template**: [config.example.json](./config.example.json)
- **Full Admin Kernel & Visual Task Center**: https://plinth-lab.com/pricing

## License

[MIT](./LICENSE) © 2026 Plinth Lab
