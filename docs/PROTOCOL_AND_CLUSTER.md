# Plinth taskd 协议、多地区集群与运维参考

> 返回首页：[README.md](../README.md) | [English](./PROTOCOL_AND_CLUSTER.en.md)

## 1. 认证与构建要求

- 构建要求 **Go 1.26.0+**。
- 通过 `-token YOUR_SECRET` 或 JSON 配置 `"token"` 设置共享密钥，所有管理 API 及 HTTP 回调均使用 `X-Taskd-Token` 认证头（非密码学签名）。
- 为兼容旧配置，`strict_auth` 默认 `false`：非回环地址且 token 为空时打印 `SECURITY WARNING` 并继续启动；设置 `-strict-auth` 或 `"strict_auth": true` 后将拒绝启动（CLI 参数优先于配置文件）。
- Dashboard 凭据仅保存在当前标签页的 `sessionStorage`；`/api/health` 保持公开。

## 2. 公开 HTTP 协议与任务生命周期

- `POST /api/jobs`：成功返回 HTTP `200`：`{"ok":true,"job":{...},"duplicate":false}`；命中同队列活跃态 `unique_key` 返回原 job 且 `duplicate: true`。存储写入失败返回 HTTP `503`。
- `GET /api/jobs?queue=serial_default&status=dead&limit=100`：`limit` 默认 100，最大 5000。
- `POST /api/jobs/<id>/retry`：将终态任务重新置回 `pending`。
- `POST /api/schedules/reload`（或发送 `SIGHUP`）：不重启进程热重载 `schedule_files` 与 `schedule_command`。
- `GET /api/nodes`：查看在线节点目录（Redis 每 10 秒心跳、30 秒 TTL；file/MySQL 返回本进程信息）。

### 防重窗口与重试约定

- `unique_key` 仅在**同一 queue 的 `pending` / `running` 活跃态**防重；进入 `succeeded` 或 `dead` 后同一 key 可再次入队，业务 handler 仍需保证幂等。
- 首次认领令 `attempts + 1`；`max_retries` 表示首次执行后可重试次数，`retry_delays` 控制退避秒数。
- 退出码 `64`、HTTP `400/422` 或响应头 `X-Taskd-No-Retry: 1` 视为不可重试错误，直接进入 `dead`（在 `pipeline` 中会向上聚合 `NoRetry`，整条 pipeline 直接结束）。
- 收到 `SIGTERM`/`SIGINT` 时先停止派发并给运行中任务 10 秒宽限；超时未结束的任务会被强杀进程组（PGID）并恢复 `pending`（归还本次 attempt）。
- 执行日志 `stdout` / `stderr` 各保留前 32 KiB；HTTP 回调响应保留前 64 KiB。

## 3. 多地区 / 多节点亲和调度

多节点共享同一 **Redis**（相同地址/DB/prefix）或 **MySQL**（相同库与 `table_prefix`）即可组成集群（`file` 驱动仅限单机）：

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

- **定向路由字段**：Job 与 Cron 均支持 `target_regions`、`target_nodes`、`target_tags` 数组（单维度内 OR，多维度间 AND；空表示不限）。不匹配任务保持 `pending` 直到匹配节点上线。
- **环境变量注入**：`php-cli` 与 `shell`（含 `pipeline` 子步骤）继承 `os.Environ()`，叠加 `php_env`，最后强制写入 `TASKD_REGION` 与 `TASKD_NODE_ID`。
- **MySQL 增量升级**：启动时通过 `INFORMATION_SCHEMA` 自动增量添加租约列与 `target_regions`/`target_nodes`/`target_tags` 可空 `TEXT` 列（需 `ALTER` 权限，兼容 MySQL 5.7+）。

## 4. 声明式调度清单（`schedule_files` / `schedule_command`）

- **`schedule_files`**：支持单文件或 `filepath.Glob`（如 `schedules/*.json`，也支持 CLI `-schedule-file`）。
- **`schedule_command`**：启动或热重载时在 `php_work_dir`（叠加 `php_env`）执行指定命令并解析 stdout JSON（如 `["php", "bin/run", "schedules:export"]`，超时 30 秒）。
- **合并优先级**：`schedule_files` → `schedule_command` → 主 `config.json` 的 `queues` / `crons`。
- **语法归一**：`mode: "serial"` 自动归一为 `concurrency: 1`；Cron 支持 `stages` 二维数组自动编译为 `executor: "pipeline"` 与 `partition_key: "cron:<id>"`。
