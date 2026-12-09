<?php

namespace DeckCore\Taskd;

/**
 * 单条 deckcore-taskd 定时任务编排项（严格对齐 Go 端 CronSpec 与 native `pipeline` 执行器协议）。
 *
 * 串并行语义：
 * - `->run(step)`：单任务模式（导出为 `php-cli` 或 `shell`）
 * - `->stages(Stage1, [Stage2A, Stage2B], ...)`：多阶段串并行模式（导出为 Go 原生 `pipeline`）
 *   - 外层每个参数按顺序**串行**执行；
 *   - 单个 Stage 传入数组 `[A, B]` 时，数组内分支**并行**执行；
 *   - 并行分支内部需要串行时，使用 `Schedule::chain(A, B)`。
 */
class ScheduleEntry
{
    /** @var string */
    private $expr;

    /** @var string */
    private $name;

    /** @var string */
    private $id = '';

    /** @var string */
    private $queue = 'default';

    /** @var int */
    private $timeoutSec = 300;

    /** @var array<int, int> */
    private $retryDelays = [];

    /** @var bool */
    private $enabled = true;

    /** @var array<int, array<int, array<string, mixed>>> */
    private $stages = [];

    /** @var array<int, string> */
    private $targetRegions = [];

    /** @var array<int, string> */
    private $targetNodes = [];

    /** @var array<int, string> */
    private $targetTags = [];

    /**
     * @param string $expr
     * @param string $name
     * @param string $defaultQueue
     */
    public function __construct($expr, $name = '', $defaultQueue = 'default')
    {
        $this->expr = trim((string) $expr);
        $this->name = trim((string) $name);
        $this->queue = (string) $defaultQueue;
    }

    /**
     * @param string $id
     * @return $this
     */
    public function id($id)
    {
        $this->id = trim((string) $id);
        return $this;
    }

    /**
     * @param string $queue
     * @return $this
     */
    public function queue($queue)
    {
        $this->queue = trim((string) $queue);
        return $this;
    }

    /**
     * @param int $seconds
     * @return $this
     */
    public function timeout($seconds)
    {
        $this->timeoutSec = max(1, (int) $seconds);
        return $this;
    }

    /**
     * 设置重试退避间隔（秒），例如 `->retry(30, 120)`。
     *
     * @param int ...$delays
     * @return $this
     */
    public function retry(...$delays)
    {
        $this->retryDelays = array_values(array_map('intval', $delays));
        return $this;
    }

    /**
     * 标记该定时任务为停用。
     *
     * @param bool $disabled
     * @return $this
     */
    public function disabled($disabled = true)
    {
        $this->enabled = !$disabled;
        return $this;
    }

    /**
     * 限定在指定地区节点执行（多值按 OR 匹配）。
     *
     * @param array<int, string> $regions
     * @return $this
     */
    public function targetRegions(array $regions)
    {
        $this->targetRegions = self::normalizeStrings($regions);
        return $this;
    }

    /**
     * 限定在指定 node_id 节点执行（多值按 OR 匹配）。
     *
     * @param array<int, string> $nodes
     * @return $this
     */
    public function targetNodes(array $nodes)
    {
        $this->targetNodes = self::normalizeStrings($nodes);
        return $this;
    }

    /**
     * 限定在带指定路由标签的节点执行（至少命中一个标签）。
     *
     * @param array<int, string> $tags
     * @return $this
     */
    public function targetTags(array $tags)
    {
        $this->targetTags = self::normalizeStrings($tags);
        return $this;
    }

    /**
     * 绑定单个任务步骤（支持 Job::class、作业名字符串、Schedule::job() / Schedule::shell()）。
     *
     * @param mixed $jobOrStep
     * @param array<int, string> $args
     * @return $this
     */
    public function run($jobOrStep, array $args = [])
    {
        if (is_string($jobOrStep) && !empty($args)) {
            return $this->stages(Schedule::job($jobOrStep, $args));
        }
        return $this->stages($jobOrStep);
    }

    /**
     * 绑定同组多阶段串并行任务（导出为 Go deckcore-taskd 原生 `executor: "pipeline"`）。
     *
     * @param mixed ...$stages
     * @return $this
     */
    public function stages(...$stages)
    {
        $parsed = [];
        foreach ($stages as $stage) {
            if (is_array($stage) && isset($stage['executor'], $stage['handler'])) {
                $parsed[] = [$stage];
                continue;
            }
            if (is_array($stage) && isset($stage['chain'])) {
                $parsed[] = [$stage];
                continue;
            }
            if (is_string($stage)) {
                $parsed[] = [Schedule::normalizeStep($stage)];
                continue;
            }
            if (is_array($stage)) {
                if (count($stage) === 2
                    && isset($stage[0], $stage[1])
                    && is_string($stage[0])
                    && is_array($stage[1])
                    && !self::isStepList($stage[1])
                ) {
                    $parsed[] = [Schedule::normalizeStep($stage)];
                    continue;
                }
                $branches = [];
                foreach ($stage as $item) {
                    if (is_array($item) && isset($item['chain'])) {
                        $branches[] = $item;
                    } else {
                        $branches[] = Schedule::normalizeStep($item);
                    }
                }
                if (!empty($branches)) {
                    $parsed[] = $branches;
                }
            }
        }
        $this->stages = $parsed;
        return $this;
    }

    /**
     * 导出为 Go deckcore-taskd 标准 CronSpec 数组。
     *
     * @param int $seq
     * @return array<string, mixed>
     */
    public function toCronSpec($seq = 1)
    {
        if (empty($this->stages)) {
            throw new \InvalidArgumentException("ScheduleEntry '{$this->id}' is missing ->run(...) or ->stages(...).");
        }
        $id = $this->id !== '' ? $this->id : ('schedule_cron_' . (int) $seq);
        $name = $this->name !== '' ? $this->name : $id;

        if (count($this->stages) === 1
            && count($this->stages[0]) === 1
            && isset($this->stages[0][0]['handler'])
        ) {
            $step = $this->stages[0][0];
            $spec = [
                'id' => $id,
                'name' => $name,
                'expr' => $this->expr,
                'queue' => $this->queue,
                'executor' => $step['executor'],
                'handler' => $step['handler'],
                'args' => $step['args'],
                'partition_key' => 'cron:' . $id,
                'timeout_sec' => $this->timeoutSec,
                'retry_delays' => $this->retryDelays,
                'enabled' => $this->enabled,
            ];
            return $this->attachAffinity($spec);
        }

        $taskCount = 0;
        foreach ($this->stages as $st) {
            foreach ($st as $branch) {
                $taskCount += isset($branch['chain']) ? count($branch['chain']) : 1;
            }
        }

        $spec = [
            'id' => $id,
            'name' => $name,
            'expr' => $this->expr,
            'queue' => $this->queue,
            'executor' => 'pipeline',
            'handler' => sprintf('pipeline(%d阶段/%d任务)', count($this->stages), $taskCount),
            'args' => $this->stages,
            'partition_key' => 'cron:' . $id,
            'timeout_sec' => $this->timeoutSec,
            'retry_delays' => $this->retryDelays,
            'enabled' => $this->enabled,
        ];
        return $this->attachAffinity($spec);
    }

    /**
     * @param array<string, mixed> $spec
     * @return array<string, mixed>
     */
    private function attachAffinity(array $spec)
    {
        if (!empty($this->targetRegions)) {
            $spec['target_regions'] = $this->targetRegions;
        }
        if (!empty($this->targetNodes)) {
            $spec['target_nodes'] = $this->targetNodes;
        }
        if (!empty($this->targetTags)) {
            $spec['target_tags'] = $this->targetTags;
        }
        return $spec;
    }

    /**
     * @param array<int, string> $items
     * @return array<int, string>
     */
    private static function normalizeStrings(array $items)
    {
        $out = [];
        foreach ($items as $item) {
            $val = trim((string) $item);
            if ($val !== '' && !in_array($val, $out, true)) {
                $out[] = $val;
            }
        }
        return $out;
    }

    /**
     * @param array<int, mixed> $arr
     * @return bool
     */
    private static function isStepList(array $arr)
    {
        foreach ($arr as $v) {
            if (is_array($v) && (isset($v['handler']) || isset($v['chain']))) {
                return true;
            }
        }
        return false;
    }
}
