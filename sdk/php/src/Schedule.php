<?php

namespace DeckCore\Taskd;

/**
 * deckcore-taskd 官方 PHP 链式定时任务编排器（零第三方依赖，PHP 7.2 ~ 8.5 兼容）。
 *
 * 支持：
 * - 队列声明 `$s->queue('q', 'parallel', 4)`
 * - 同组串并行编排 `->stages(Stage1, [Stage2A, Stage2B])` 与 `Schedule::chain(A, B)`
 * - 直接传 `Job::class`（若类声明 `static meta()['name']` 则自动解析为作业名）或字符串 handler
 * - 导出标准 `queues` + `crons`（CronSpec[]），可配合 `DeckCore\Taskd\Client::syncSchedule()` 一键下发
 */
class Schedule
{
    const PER_MINUTE = '* * * * *';
    const PER_2MIN = '*/2 * * * *';
    const PER_5MIN = '*/5 * * * *';
    const PER_10MIN = '*/10 * * * *';
    const PER_15MIN = '*/15 * * * *';
    const PER_30MIN = '*/30 * * * *';
    const PER_HOUR = '0 * * * *';
    const AT_1_O_CLOCK = '0 1 * * *';
    const AT_4_O_CLOCK = '0 4 * * *';

    /** @var string */
    private $description;

    /** @var string */
    private $defaultQueue;

    /** @var array<string, array{name:string,mode:string,concurrency:int}> */
    private $queues = [];

    /** @var array<int, ScheduleEntry> */
    private $entries = [];

    /**
     * @param string $description
     * @param string $defaultQueue
     */
    public function __construct($description = '', $defaultQueue = 'default')
    {
        $this->description = (string) $description;
        $this->defaultQueue = (string) $defaultQueue;
    }

    /**
     * @param string $description
     * @param string $defaultQueue
     * @return self
     */
    public static function create($description = '', $defaultQueue = 'default')
    {
        return new self($description, $defaultQueue);
    }

    /**
     * 声明单个 PHP CLI 任务步骤。
     *
     * @param string $jobOrClass
     * @param array<int, string> $args
     * @return array{executor:string,handler:string,args:array<int, string>}
     */
    public static function job($jobOrClass, array $args = [])
    {
        $handler = trim((string) $jobOrClass);
        if (class_exists($handler) && method_exists($handler, 'meta')) {
            $meta = call_user_func([$handler, 'meta']);
            if (is_array($meta) && !empty($meta['name'])) {
                $handler = (string) $meta['name'];
            }
        }
        return [
            'executor' => 'php-cli',
            'handler' => $handler,
            'args' => array_values(array_map('strval', $args)),
        ];
    }

    /**
     * 声明单个 Shell 命令步骤。
     *
     * @param string $command
     * @return array{executor:string,handler:string,args:array<int, string>}
     */
    public static function shell($command)
    {
        return [
            'executor' => 'shell',
            'handler' => trim((string) $command),
            'args' => [],
        ];
    }

    /**
     * 声明并行分支内部的串行子链。
     *
     * @param mixed ...$steps
     * @return array{chain:array<int, array<string, mixed>>}
     */
    public static function chain(...$steps)
    {
        $normalized = [];
        foreach ($steps as $step) {
            $normalized[] = self::normalizeStep($step);
        }
        return ['chain' => $normalized];
    }

    /**
     * @param mixed $raw
     * @return array{executor:string,handler:string,args:array<int, string>}
     */
    public static function normalizeStep($raw)
    {
        if (is_array($raw) && isset($raw['executor'], $raw['handler'])) {
            return [
                'executor' => (string) $raw['executor'],
                'handler' => (string) $raw['handler'],
                'args' => isset($raw['args']) && is_array($raw['args']) ? array_values(array_map('strval', $raw['args'])) : [],
            ];
        }
        if (is_string($raw)) {
            return self::job($raw, []);
        }
        if (is_array($raw) && isset($raw[0]) && is_string($raw[0])) {
            $args = isset($raw[1]) && is_array($raw[1]) ? $raw[1] : [];
            return self::job($raw[0], $args);
        }
        throw new \InvalidArgumentException('Invalid schedule step definition.');
    }

    /**
     * @param string $name
     * @param string $mode serial|parallel
     * @param int $concurrency
     * @return $this
     */
    public function queue($name, $mode = 'parallel', $concurrency = 2)
    {
        $key = trim((string) $name);
        $this->queues[$key] = [
            'name' => $key,
            'mode' => (string) $mode,
            'concurrency' => max(1, (int) $concurrency),
        ];
        return $this;
    }

    /**
     * @param string $expr
     * @param string $name
     * @return ScheduleEntry
     */
    public function cron($expr, $name = '')
    {
        $entry = new ScheduleEntry($expr, $name, $this->defaultQueue);
        $this->entries[] = $entry;
        return $entry;
    }

    /**
     * @param int $minutes
     * @param string $name
     * @return ScheduleEntry
     */
    public function everyMinutes($minutes, $name = '')
    {
        $m = max(1, min(59, (int) $minutes));
        return $this->cron($m === 1 ? '* * * * *' : "*/{$m} * * * *", $name);
    }

    /**
     * @param int $hours
     * @param string $name
     * @param int $atMinute
     * @return ScheduleEntry
     */
    public function everyHours($hours, $name = '', $atMinute = 0)
    {
        $h = max(1, min(23, (int) $hours));
        $m = max(0, min(59, (int) $atMinute));
        return $this->cron($h === 1 ? "{$m} * * * *" : "{$m} */{$h} * * *", $name);
    }

    /**
     * @param string $hhmm
     * @param string $name
     * @return ScheduleEntry
     */
    public function dailyAt($hhmm, $name = '')
    {
        $parts = explode(':', trim((string) $hhmm));
        if (count($parts) !== 2) {
            throw new \InvalidArgumentException("Invalid dailyAt time '{$hhmm}', expected HH:MM.");
        }
        return $this->cron(sprintf('%d %d * * *', (int) $parts[1], (int) $parts[0]), $name);
    }

    /**
     * @param int $weekday 0=周日 .. 6=周六
     * @param string $hhmm
     * @param string $name
     * @return ScheduleEntry
     */
    public function weeklyAt($weekday, $hhmm = '00:00', $name = '')
    {
        $w = max(0, min(6, (int) $weekday));
        $parts = explode(':', trim((string) $hhmm));
        $h = isset($parts[0]) ? max(0, min(23, (int) $parts[0])) : 0;
        $m = isset($parts[1]) ? max(0, min(59, (int) $parts[1])) : 0;
        return $this->cron(sprintf('%d %d * * %d', $m, $h, $w), $name);
    }

    /**
     * @param Schedule $other
     * @return $this
     */
    public function merge(Schedule $other)
    {
        foreach ($other->queues as $k => $q) {
            $this->queues[$k] = $q;
        }
        foreach ($other->entries as $entry) {
            $this->entries[] = $entry;
        }
        return $this;
    }

    /**
     * @param bool $includeDisabled
     * @return array<string, mixed>
     */
    public function toArray($includeDisabled = false)
    {
        $crons = [];
        $seq = 0;
        foreach ($this->entries as $entry) {
            $seq++;
            $spec = $entry->toCronSpec($seq);
            if (!$includeDisabled && empty($spec['enabled'])) {
                continue;
            }
            $crons[] = $spec;
        }

        return [
            'description' => $this->description,
            'queues' => array_values($this->queues),
            'crons' => $crons,
        ];
    }

    /**
     * @param bool $includeDisabled
     * @return string
     */
    public function toJson($includeDisabled = false)
    {
        return (string) json_encode(
            $this->toArray($includeDisabled),
            JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_PRETTY_PRINT
        );
    }
}
