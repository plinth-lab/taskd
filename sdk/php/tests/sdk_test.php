<?php

error_reporting(E_ALL);
set_error_handler(function ($s, $m, $f, $l) {
    throw new \ErrorException($m, 0, $s, $f, $l);
});

require_once dirname(__DIR__) . '/autoload.php';

use DeckCore\Taskd\Client;
use DeckCore\Taskd\Schedule;

$s = Schedule::create('demo-schedule', 'default');
$s->queue('default', 'parallel', 4)
    ->queue('s2s', 'parallel', 8);

$s->cron(Schedule::PER_10MIN, 'multi-stage pipeline')
    ->id('demo_pipeline')
    ->timeout(600)
    ->retry(30, 120)
    ->targetRegions(['hk'])
    ->targetTags(['flowhw', 'report'])
    ->stages(
        Schedule::job('demo:step1', ['--lock=1']),
        [
            Schedule::chain(
                Schedule::job('demo:step2a'),
                Schedule::job('demo:step2b')
            ),
            Schedule::shell('echo ok'),
        ]
    );

$s->dailyAt('04:00', 'disabled job')->id('demo_off')->disabled()->run('demo:off');

$exported = $s->toArray(false);
if (count($exported['queues']) !== 2) {
    throw new \RuntimeException('Expected 2 queues');
}
if (count($exported['crons']) !== 1) {
    throw new \RuntimeException('Expected 1 enabled cron');
}
$cron = $exported['crons'][0];
if ($cron['executor'] !== 'pipeline' || $cron['expr'] !== '*/10 * * * *' || $cron['partition_key'] !== 'cron:demo_pipeline') {
    throw new \RuntimeException('Invalid pipeline CronSpec export');
}
if (!isset($cron['args'][1][0]['chain']) || count($cron['args'][1][0]['chain']) !== 2) {
    throw new \RuntimeException('Invalid chain export');
}
if (($cron['target_regions'] ?? []) !== ['hk'] || ($cron['target_tags'] ?? []) !== ['flowhw', 'report']) {
    throw new \RuntimeException('Invalid affinity export');
}

$calls = [];
$client = new Client('http://127.0.0.1:8090', 'tok_1', 10, function ($method, $url, $headers, $body) use (&$calls) {
    $calls[] = ['method' => $method, 'url' => $url, 'headers' => $headers, 'body' => json_decode((string) $body, true)];
    return ['status' => 200, 'body' => '{"ok":true}'];
});
$synced = $client->syncSchedule($s);
if ($synced['queues'] !== 2 || $synced['crons'] !== 1 || count($calls) !== 3) {
    throw new \RuntimeException('Client::syncSchedule mismatch');
}
if (!in_array('X-Taskd-Token: tok_1', $calls[0]['headers'], true)) {
    throw new \RuntimeException('Missing X-Taskd-Token header');
}
$client->reloadSchedules();
$client->listNodes();
if (count($calls) !== 5
    || $calls[3]['method'] !== 'POST'
    || substr($calls[3]['url'], -21) !== '/api/schedules/reload'
    || $calls[4]['method'] !== 'GET'
    || substr($calls[4]['url'], -10) !== '/api/nodes'
) {
    throw new \RuntimeException('Client::reloadSchedules / listNodes mismatch');
}

echo sprintf("deckcore-taskd PHP SDK tests OK (PHP %s)\n", PHP_VERSION);
