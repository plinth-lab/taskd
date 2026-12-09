# Plinth taskd（磐台异步任务与定时调度引擎）

**简体中文** | [English](./README.en.md)

> **专为 PHP、脚本与 HTTP 服务打造的零 Swoole 单二进制 Go 异步任务队列与 Cron 调度引擎（MIT License）**
>
> Single-binary Go async job queue & Cron scheduler for PHP, HTTP & script workers — zero Swoole, optional zero Redis (`file` / `mysql` / `redis`), PGID process-group timeout kill, deduplication, partition serialization & retry backoff.

[![License: MIT](https://img.shields.io/badge/License-MIT-amber.svg)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.26.0%2B-00ADD8.svg)](https://go.dev/)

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
- **框架无关的多执行器**：支持 `php-cli`（可配置 `php_entry` 与 `php_command`，兼容 Laravel `artisan`、ThinkPHP `think`、Symfony `bin/console` 或任意 PHP 脚本）、`http`（带 `X-Taskd-Token` 认证头的 POST 回调）、`shell` 以及多步编排 `pipeline`。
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

### Pipeline 多阶段编排示例

`executor: "pipeline"` 的 `args` 为**二维阶段数组**（外层串行阶段，内层并行分支；单个分支可用 `chain` 串行串联多步；任意子步骤返回退出码 `64` 或 HTTP `400/422` 将向上聚合 `NoRetry`，整条 pipeline 直接进入 `dead` 不重复重跑前置步骤）：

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


## 认证与构建要求

构建要求 **Go 1.26.0 或更高版本**，与 `go.mod` 一致。当前依赖组合尚未验证旧版工具链，暂不下调最低版本。

通过 `-token YOUR_SECRET` 或 JSON 配置 `"token": "YOUR_SECRET"` 设置共享密钥。API 请求及 HTTP 回调使用 **`X-Taskd-Token` 认证头**，不是密码学签名。为兼容旧配置，`strict_auth` 默认 `false`：非回环地址且 token 为空时记录醒目的 `SECURITY WARNING` 并继续启动。设置 `-strict-auth` 或 JSON `"strict_auth": true` 后，此情况会拒绝启动；显式命令行 `-strict-auth=true/false` 优先于配置。建议生产环境启用严格模式并配置非空白 token。远程访问请使用 HTTPS 或可信 TLS 反向代理。

Dashboard 输入 token 后点击“保存并刷新”，凭据只在当前标签页的 `sessionStorage` 中保存；“清除凭据”可移除。鉴权失败和请求错误会显示在表格上方。`/api/health` 保持公开，供健康检查使用。

## 公开协议与可靠性约定

所有原有 HTTP 路由、请求字段及成功响应保持兼容。`POST /api/jobs` 成功仍返回 HTTP 200：`{"ok":true,"job":{...},"duplicate":false}`；命中活跃任务时返回其原 job，`duplicate` 为 `true`。存储写入失败返回 HTTP 503：`{"ok":false,"error":"..."}`，客户端应按错误处理，不能视为入队成功。`GET /api/jobs?queue=serial_default&status=dead&limit=100` 支持筛选；`limit` 默认 100，最大 5000。

### php-cli 参数协议

调用参数按独立 argv 传递，不经过 shell 拼接：

```text
<php_bin> <php_entry> [<php_command>] <handler> --args-base64=<base64(JSON(args))> --job-id=<job.ID>
```

`php_entry` 默认 `artisan`；`php_command` 为空时省略；工作目录为 `php_work_dir`。`args` 未传时编码 JSON 空数组 `[]`，使用标准 Base64 编码 UTF-8 JSON。PHP 入口应读取 `--args-base64`，先 Base64 解码再 JSON 解码，使用 `--job-id` 关联执行日志。退出码 0 表示成功，64 表示不可重试的业务错误，其余非零退出码按重试预算处理。上述参数名、顺序和编码保持兼容。

### 防重窗口与任务终态

`unique_key` 仅在**同一 queue 的 pending/running 活跃态**防重；它不是永久幂等记录。任务进入 `succeeded` 或 `dead` 后，同一个 key 可再次入队。外部副作用仍需由 handler 自行保证业务幂等。Redis 的内部 `cron:` key 也遵守活跃态窗口。

首次认领令 `attempts` 加 1；`max_retries` 表示首次执行之后可重试的次数，`retry_delays` 控制等待秒数。预算耗尽或不可重试错误进入终态 `dead`；旧数据中的 `failed` 仍可读取。`POST /api/jobs/<id>/retry` 可手动回到 pending。SIGTERM/SIGINT 先停止调度，给运行中任务 10 秒宽限；宽限后被停机取消的任务恢复 pending 并归还本次 attempt，不误推 dead。崩溃恢复及强制终止仍可能导致重复执行，handler 应支持幂等。

查询 `GET /api/jobs/job_example` 的终态响应示例（可选字段仅在存在时出现；时间格式为 RFC3339）：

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

列表响应为 `{"ok":true,"jobs":[...上述 job 对象...]}`。执行日志的 stdout/stderr 各保留前 32 KiB；HTTP 响应保留前 64 KiB，同时验证剩余响应已完整读取，断开或超时不会记为成功。

## 多地区与多节点部署（Multi-Region & Multi-Node Affinity）

每个进程可配置 `region`、`node_id`、`tags`、`php_env`；均可省略。`node_id` 留空默认使用 hostname，同一集群内请为每个进程设置唯一值。新增 CLI 参数 `-region`、`-node-id`、`-tags`（逗号分隔）在显式传入时覆盖 JSON 配置，包括传空清除。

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

另一节点可配置 `region: "us"`、`node_id: "us-1"` 和 `APP_ENV: "prod_us"`。使用共享 Redis（相同地址、DB 和 prefix）或 MySQL（相同库与 table_prefix）交换任务；file 驱动仅用于本机部署，不支持多进程共享文件。地区信息决定任务放置，不会自动改变数据库、HTTP 地址或网络路由。

Job 与 Cron 都接受可选的 `target_regions`、`target_nodes`、`target_tags` 数组。一个维度中任意值匹配即可；所有非空维度必须同时满足。空数组或省略表示该维度不限；标签要求至少命中一个。不匹配的 Job 保持 pending，匹配节点上线后才能执行。Redis 分页跳过其他地区/节点的任务，不占用本节点的候选扫描预算。

以下片段可作为 Cron 配置（补上其他所需字段）；相同的 `target_*` 字段也可传给 `POST /api/jobs`：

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

无约束 Cron 保留原有选主行为：Redis 全局 Leader 触发；file/MySQL 保持原有本地调度。有约束 Cron 只由匹配节点调度，并把约束透传给 Job；Redis 额外在匹配节点间按 Cron 选主（90 秒租期），不受其他地区全局 Leader 影响。MySQL 按原有防重窗口合并同时派发的活跃任务，不新增全局选主保证。任务仍需实现幂等；此能力不提供 exactly-once 保证。

php-cli 与 shell（含 pipeline 子步骤）继承 `os.Environ()`，再由 `php_env` 覆盖同名变量，最后注入 `TASKD_REGION`、`TASKD_NODE_ID`，配置不能覆盖这两个元变量。不会修改父进程环境，HTTP executor 不注入环境变量。`php_env` 中不要放进公开配置仓库的敏感值。

`GET /api/health` 保留原有响应字段并提供 `region`、`node_id`、`tags`。`GET /api/nodes` 沿用 `X-Taskd-Token` 认证，返回 `{"ok":true,"nodes":[...]}`，节点含 `node_id`、`region`、`tags`、`started_at`、`last_seen_at`。Redis 每 10 秒上报、30 秒过期；故障时返回存储错误而不会 panic。file/MySQL 返回本进程信息；MySQL 暂无共享在线节点目录。未配置 token 时认证行为与其他 API 一致。

MySQL 启动通过 `INFORMATION_SCHEMA` 检查 Job/Cron 表并增量添加三个可空 TEXT 列，旧数据视为无限制；需要相应 ALTER 权限，兼容 MySQL 5.7+。请先升级共享存储的全部 worker 再提交定向任务：旧版本 worker 不识别亲和性，混合版本期间无法保证定向执行。

---

## 声明式调度清单（`schedule_files` / `schedule_command`）

对于多模块业务（例如 PHP 的 `modules/<module>/schedule.php` 编排器通过 `Schedule::toJson()` 导出的调度清单），不必把所有 `queues` 与 `crons` 全部塞进主 `config.json`，可直接通过外部清单文件或导出命令加载：

- **`schedule_files`**（`string[]`，也可通过 `-schedule-file a.json,schedules/*.json` 传入）：支持单文件或 `filepath.Glob` 通配符（相对路径基于主配置文件所在目录解析）。
- **`schedule_command`**（`string[]`，可选）：启动时在 `php_work_dir`（叠加 `php_env`）下执行指定命令，直接解析其 stdout 输出的 JSON 清单（例如 `["php", "bin/run", "schedules:export"]`），默认超时 30 秒。
- **合并优先级**：`schedule_files` → `schedule_command` → 主 `config.json` 内的 `queues` / `crons`（同 `queue.name` 或同 `cron.id` 以后者覆盖前者）。
- **热重载**：无需重启进程，可通过 `POST /api/schedules/reload`（带 `X-Taskd-Token`）或向进程发送 `SIGHUP`（`kill -HUP <pid>`）即时重新加载 `schedule_files` 与 `schedule_command`。
- **便捷归一与语法糖**：
  - 队列配置兼容 `mode: "serial"`（自动归一化为 `concurrency: 1`）与默认 `timeout_sec: 300`；
  - Cron 项支持直接写 `stages` 二维数组（自动编译为 `executor: "pipeline"`、`args: stages`、默认 `partition_key: "cron:<id>"`），并兼容 `target_regions` / `target_nodes` / `target_tags`（及单数别名 `target_region` / `target_node`）。

```json
{
  "php_work_dir": "/var/www/your-app",
  "schedule_files": ["schedules/*.json"],
  "schedule_command": ["php", "bin/run", "schedules:export"]
}
```

单个外部调度清单（或 `Schedule::toJson()` 输出）示例：

```json
{
  "description": "Production pipeline schedule",
  "queues": [
    { "name": "etl_base", "mode": "parallel", "concurrency": 4 },
    { "name": "etl_serial", "mode": "serial" }
  ],
  "crons": [
    {
      "id": "hourly_etl_pipeline",
      "name": "Hourly ETL",
      "expr": "15 * * * *",
      "queue": "etl_base",
      "timeout_sec": 1800,
      "retry_delays": [60, 180],
      "target_regions": ["sg"],
      "stages": [
        [
          {
            "chain": [
              { "executor": "php-cli", "handler": "AdRevenuePull", "args": ["--source=all"] },
              { "executor": "php-cli", "handler": "AdIncomeRollup", "args": ["--today=1"] }
            ]
          },
          { "executor": "php-cli", "handler": "PaymentAlloc", "args": ["--days=3"] }
        ],
        [
          { "executor": "php-cli", "handler": "NowReport", "args": ["--today=1"] }
        ]
      ]
    }
  ]
}
```

## License

[MIT](./LICENSE) © 2026 Plinth Lab (磐石工坊)
