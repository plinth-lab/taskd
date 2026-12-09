<?php

namespace DeckCore\Taskd;

/**
 * deckcore-taskd 官方 PHP HTTP 客户端（零第三方依赖，纯 ext-curl，PHP 7.2 ~ 8.5 兼容）。
 *
 * 支持任务派发（unique_key 防重 + partition_key 保序）、队列/Cron 注册，以及一键同步整个 Schedule。
 */
class Client
{
    /** @var string */
    private $baseUrl;

    /** @var string */
    private $token;

    /** @var int */
    private $timeoutSec;

    /** @var ?callable 测试桩：fn(string $method, string $url, array $headers, ?string $body): array{status:int,body:string} */
    private $requester;

    /**
     * @param string $baseUrl 如 http://127.0.0.1:8090
     * @param string $token X-Taskd-Token 密钥
     * @param int $timeoutSec
     * @param ?callable $requester
     */
    public function __construct($baseUrl = 'http://127.0.0.1:8090', $token = '', $timeoutSec = 15, ?callable $requester = null)
    {
        $this->baseUrl = rtrim((string) $baseUrl, '/');
        $this->token = (string) $token;
        $this->timeoutSec = max(1, (int) $timeoutSec);
        $this->requester = $requester;
    }

    /**
     * 派发单个异步任务到 deckcore-taskd（支持 unique_key / partition_key / max_retries / timeout_sec）。
     *
     * @param string $handler
     * @param array<int, mixed> $args
     * @param array<string, mixed> $options
     * @return array<string, mixed>
     */
    public function dispatch($handler, array $args = [], array $options = [])
    {
        $payload = array_merge([
            'queue' => 'default',
            'executor' => 'php-cli',
            'handler' => (string) $handler,
            'args' => array_values($args),
        ], $options);

        return $this->requestJson('POST', '/api/jobs', $payload);
    }

    /**
     * 注册或更新队列。
     *
     * @param array<string, mixed> $queueSpec
     * @return array<string, mixed>
     */
    public function upsertQueue(array $queueSpec)
    {
        return $this->requestJson('POST', '/api/queues', $queueSpec);
    }

    /**
     * 注册或更新定时任务 CronSpec。
     *
     * @param array<string, mixed> $cronSpec
     * @return array<string, mixed>
     */
    public function upsertCron(array $cronSpec)
    {
        return $this->requestJson('POST', '/api/crons', $cronSpec);
    }

    /**
     * 将整个 PHP Schedule 编排一键同步至运行中的 deckcore-taskd（先建队列，再注册全部 Cron）。
     *
     * @param Schedule $schedule
     * @param bool $includeDisabled
     * @return array{queues:int,crons:int}
     */
    public function syncSchedule(Schedule $schedule, $includeDisabled = false)
    {
        $data = $schedule->toArray($includeDisabled);
        $qCount = 0;
        foreach ($data['queues'] as $q) {
            $this->upsertQueue($q);
            $qCount++;
        }
        $cCount = 0;
        foreach ($data['crons'] as $c) {
            $this->upsertCron($c);
            $cCount++;
        }
        return ['queues' => $qCount, 'crons' => $cCount];
    }

    /**
     * 触发运行中的 deckcore-taskd 热重载外部 schedule_files / schedule_command。
     *
     * @return array<string, mixed>
     */
    public function reloadSchedules()
    {
        return $this->requestJson('POST', '/api/schedules/reload');
    }

    /**
     * 查询在线节点目录（GET /api/nodes）。
     *
     * @return array<string, mixed>
     */
    public function listNodes()
    {
        return $this->requestJson('GET', '/api/nodes');
    }

    /**
     * @param string $method
     * @param string $path
     * @param ?array<string, mixed> $payload
     * @return array<string, mixed>
     */
    private function requestJson($method, $path, ?array $payload = null)
    {
        $url = $this->baseUrl . $path;
        $headers = ['Content-Type: application/json', 'Accept: application/json'];
        if ($this->token !== '') {
            $headers[] = 'X-Taskd-Token: ' . $this->token;
        }
        $bodyStr = $payload !== null
            ? (string) json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES)
            : null;

        if ($this->requester !== null) {
            $res = call_user_func($this->requester, $method, $url, $headers, $bodyStr);
        } else {
            $ch = curl_init($url);
            curl_setopt($ch, CURLOPT_CUSTOMREQUEST, $method);
            curl_setopt($ch, CURLOPT_RETURNTRANSFER, true);
            curl_setopt($ch, CURLOPT_TIMEOUT, $this->timeoutSec);
            curl_setopt($ch, CURLOPT_HTTPHEADER, $headers);
            if ($bodyStr !== null) {
                curl_setopt($ch, CURLOPT_POSTFIELDS, $bodyStr);
            }
            $respBody = curl_exec($ch);
            $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
            $err = curl_error($ch);
            if (PHP_VERSION_ID < 80000) {
                curl_close($ch);
            }
            if ($respBody === false) {
                throw new \RuntimeException("deckcore-taskd HTTP error ({$method} {$path}): {$err}");
            }
            $res = ['status' => $status, 'body' => (string) $respBody];
        }

        $status = (int) $res['status'];
        $decoded = json_decode((string) $res['body'], true);
        if ($status < 200 || $status >= 300) {
            throw new \RuntimeException(sprintf('deckcore-taskd HTTP %d (%s %s): %s', $status, $method, $path, substr((string) $res['body'], 0, 300)));
        }
        return is_array($decoded) ? $decoded : ['ok' => true];
    }
}
