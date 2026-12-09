package schedule

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/plinth-lab/taskd/internal/store"
)

func TestLoadScheduleFilesAndStagesSugar(t *testing.T) {
	dir := t.TempDir()
	schedulesDir := filepath.Join(dir, "schedules")
	if err := os.MkdirAll(schedulesDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// File 1: standard PHP Schedule::toJson() output (including mode="serial" and pipeline args)
	file1 := `{
		"description": "flowhw schedule",
		"queues": [
			{"name": "flowhw_serial", "mode": "serial", "concurrency": 4},
			{"name": "flowhw_base", "mode": "parallel", "concurrency": 4}
		],
		"crons": [
			{
				"id": "flowhw_base_join_10min",
				"name": "Base Join Pipeline",
				"expr": "*/10 * * * *",
				"queue": "flowhw_base",
				"executor": "pipeline",
				"handler": "pipeline(2阶段/4任务)",
				"args": [
					[{"executor": "php-cli", "handler": "flowhw:attribution", "args": ["--lock=1"]}],
					[
						{"executor": "php-cli", "handler": "flowhw:user_reg", "args": ["--lock=1"]},
						{"executor": "php-cli", "handler": "flowhw:pay_join", "args": ["--lock=1"]}
					]
				],
				"partition_key": "cron:flowhw_base_join_10min",
				"timeout_sec": 600,
				"retry_delays": [30, 120],
				"enabled": true,
				"target_region": "hk"
			}
		]
	}`
	if err := os.WriteFile(filepath.Join(schedulesDir, "01-flowhw.json"), []byte(file1), 0o644); err != nil {
		t.Fatal(err)
	}

	// File 2: declarative `stages` sugar without explicit executor/handler/partition_key
	file2 := `{
		"crons": [
			{
				"id": "hourly_closeout",
				"name": "Hourly Closeout",
				"expr": "15 * * * *",
				"queue": "flowhw_base",
				"stages": [
					[{"chain": [
						{"executor": "php-cli", "handler": "ad:pull", "args": ["--source=all"]},
						{"executor": "php-cli", "handler": "ad:rollup", "args": ["--today=1"]}
					]}],
					[{"executor": "php-cli", "handler": "report:now", "args": ["--today=1"]}]
				]
			}
		]
	}`
	if err := os.WriteFile(filepath.Join(schedulesDir, "02-sugar.json"), []byte(file2), 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := Load(LoadOptions{
		BaseDir:       dir,
		ScheduleFiles: []string{"schedules/*.json"},
		InlineQueues: []store.QueueConfig{
			{Name: "flowhw_base", Concurrency: 8, TimeoutSec: 900, Description: "overridden inline"},
		},
	})
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if len(res.Queues) != 2 {
		t.Fatalf("expected 2 queues, got %d", len(res.Queues))
	}
	if res.Queues[0].Name != "flowhw_serial" || res.Queues[0].Concurrency != 1 {
		t.Fatalf("expected serial queue concurrency=1, got %+v", res.Queues[0])
	}
	if res.Queues[1].Name != "flowhw_base" || res.Queues[1].Concurrency != 8 {
		t.Fatalf("expected inline override concurrency=8, got %+v", res.Queues[1])
	}

	if len(res.Crons) != 2 {
		t.Fatalf("expected 2 crons, got %d", len(res.Crons))
	}
	if len(res.Crons[0].TargetRegions) != 1 || res.Crons[0].TargetRegions[0] != "hk" || res.Crons[0].Executor != "pipeline" {
		t.Fatalf("unexpected first cron: %+v", res.Crons[0])
	}
	if res.Crons[1].Executor != "pipeline" || res.Crons[1].PartitionKey != "cron:hourly_closeout" || len(res.Crons[1].Args) != 2 {
		t.Fatalf("expected stages sugar to compile into pipeline cron, got %+v", res.Crons[1])
	}
}

func TestLoadScheduleCommand(t *testing.T) {
	res, err := Load(LoadOptions{
		ScheduleCommand: []string{
			"sh", "-c",
			`printf '{"queues":[{"name":"cmd_q","mode":"parallel","concurrency":3}],"crons":[{"id":"cmd_cron","expr":"*/5 * * * *","queue":"cmd_q","executor":"php-cli","handler":"demo:run","args":["--ok"]}]}'`,
		},
	})
	if err != nil {
		t.Fatalf("Load via ScheduleCommand failed: %v", err)
	}
	if len(res.Queues) != 1 || res.Queues[0].Name != "cmd_q" || res.Queues[0].Concurrency != 3 {
		t.Fatalf("unexpected queues from command: %+v", res.Queues)
	}
	if len(res.Crons) != 1 || res.Crons[0].ID != "cmd_cron" || !res.Crons[0].Enabled {
		t.Fatalf("unexpected crons from command: %+v", res.Crons)
	}
}
