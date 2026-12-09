# Plinth taskd（磐台异步任务与定时调度引擎）

**简体中文** | [English](./README.en.md)

> **专为 PHP、脚本与 HTTP 服务打造的零 Swoole 单二进制 Go 异步任务队列与 Cron 调度引擎（MIT License）**
>
> 单二进制零依赖启动（`file` / `mysql` / `redis`），原生支持 `PGID` 超时强杀、防重保序、二维 `pipeline` 串并行编排、多地区亲和调度与外部调度清单热重载。

[![License: MIT](https://img.shields.io/badge/License-MIT-amber.svg)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26.0%2B-00ADD8.svg)](https://go.dev/)

- **官网与在线文档**：https://plinth-lab.com/
- **全栈实机后台演示**：https://demo.plinth-lab.com/
- **开源全家桶**：[deckcore-community](https://github.com/plinth-lab/deckcore-community) · [deckcore-ui](https://github.com/plinth-lab/deckcore-ui) · [deckcore-grid](https://github.com/plinth-lab/deckcore-grid) · [taskd](https://github.com/plinth-lab/taskd)

---

## 核心能力

- **开箱零外部依赖**：默认 `-driver=file` 单二进制直接运行；集群环境切换 `mysql` 或 `redis`（分布式租约 + 崩溃自动回收 + 多地区亲和调度）。
- **防重与保序**：`unique_key` 活跃态幂等防重、`partition_key` 同分区串行/跨分区并行、`delay_sec` 延迟投递、`retry_delays` 退避重试。
- **进程组（`PGID`）超时强杀**：超时自动连带清理子进程树，彻底杜绝 PHP/Shell 孤儿进程。
- **多执行器与 `pipeline` 编排**：支持 `php-cli`、`http`、`shell` 与原生二维 `pipeline`（阶段串行 + 分支并行 + `chain` 子链）。
- **声明式调度与热重载**：支持 `schedule_files`（含 glob）与 `schedule_command` 动态导入调度清单，并通过 `POST /api/schedules/reload` 或 `SIGHUP` 热重载。

---

## 1. 快速启动

```bash
go build -o bin/taskd ./cmd/taskd
cp config.example.json config.local.json
./bin/taskd -config config.local.json
```

---

## 2. PHP 接入实战（派发 + 执行入口）

### 2.1 在 PHP 业务代码中派发任务（HTTP JSON）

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

// 1) 派发单个 PHP CLI 任务
dispatchTaskdJob('Exports/run', ['tenant_id' => 42, 'date' => '2026-12-09']);

// 2) 派发多阶段串并行 pipeline（外层串行阶段，内层并行分支，chain 为分支内串行子链）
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

### 2.2 PHP 被调入口怎么写（`php-cli` 协议）

`taskd` 按独立 argv 拉起你的 PHP 入口（不经过 shell 拼接）：

```text
<php_bin> <php_entry> [<php_command>] <handler> --args-base64=<base64(JSON(args))> --job-id=<job.ID>
```

示例入口脚本（Laravel `artisan` / ThinkPHP `think` / 原生 PHP 均适用）：

```php
<?php
// bin/task-runner.php（在 config.json 配 "php_entry": "bin/task-runner.php", "php_command": ""）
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
    // 按 $handler 路由到具体业务类执行，可用 $jobId 关联日志
    MyTaskRouter::dispatch($handler, $args, $jobId);
    exit(0);  // 0 = 成功
} catch (InvalidArgumentException $e) {
    fwrite(STDERR, $e->getMessage() . PHP_EOL);
    exit(64); // 64 = 不可重试业务错误，直接进入 dead（不浪费重试次数）
} catch (Throwable $e) {
    fwrite(STDERR, $e->getMessage() . PHP_EOL);
    exit(1);  // 其余非 0 = 按 retry_delays 重试
}
```

### 2.3 接入 PHP 外部调度清单与热重载

如果你的 PHP 项目维护了模块化的定时任务清单（如 `schedules/*.json` 或 `php bin/run schedules:export`），直接在 `config.json` 引用即可：

```json
{
  "php_work_dir": "/var/www/your-app",
  "schedule_files": ["schedules/*.json"],
  "schedule_command": ["php", "bin/run", "schedules:export"]
}
```

修改清单后无需重启进程，调用 `POST /api/schedules/reload`（带 `X-Taskd-Token`）或 `kill -HUP <pid>` 即刻生效。

---

## 3. 跨平台编译与详细技术文档

```bash
./build.sh   # 在 bin/{linux,darwin}-{amd64,arm64}/taskd 生成 4 平台零 CGO 静态二进制
```

- **完整协议、多地区亲和调度、防重窗口、MySQL 迁移与运维手册**：[docs/PROTOCOL_AND_CLUSTER.md](./docs/PROTOCOL_AND_CLUSTER.md)
- **配置模板**：[config.example.json](./config.example.json)
- **配合完整企业中后台（可视化任务中心、RBAC 审计、十万行报表）**：https://plinth-lab.com/pricing

## License

[MIT](./LICENSE) © 2026 Plinth Lab (磐石工坊)
