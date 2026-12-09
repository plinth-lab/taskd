// Node placement, child environment and heartbeat lifecycle are isolated from dispatch.
package engine

import (
	"context"
	"log"
	"maps"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/plinth-lab/taskd/internal/store"
)

// Task payloads may need application configuration, but they must never inherit
// the daemon's management credentials or service connection secrets.
var childEnvironmentSecretKeys = map[string]struct{}{
	"TASKD_TOKEN":          {},
	"TASKD_REDIS_PASSWORD": {},
	"TASKD_MYSQL_DSN":      {},
	"TASKD_HTTP_AUTH_KEY":  {},
	"DECKCORE_TASKD_TOKEN": {},
}

func copyNodeConfig(cfg Config) Config {
	if cfg.NodeID == "" {
		cfg.NodeID, _ = os.Hostname()
		if cfg.NodeID == "" {
			cfg.NodeID = "localhost"
		}
	}
	cfg.Tags = append([]string{}, cfg.Tags...)
	cfg.PHPEnv = maps.Clone(cfg.PHPEnv)
	return cfg
}

// Identity returns a detached copy of this engine's routing identity.
func (e *Engine) Identity() store.NodeIdentity {
	return store.NodeIdentity{NodeID: e.cfg.NodeID, Region: e.cfg.Region, Tags: append([]string{}, e.cfg.Tags...)}
}

func (e *Engine) shouldScheduleCron(spec store.CronSpec) bool {
	target := spec.Affinity()
	if !target.Empty() {
		if !store.NodeMatchesTarget(e.Identity(), target) {
			return false
		}
		if coordinator, ok := e.store.(store.TargetCronCoordinator); ok {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			// This lock is separate from the global leader so a foreign leader cannot suppress it.
			return coordinator.AcquireTargetCron(ctx, spec.ID, 90*time.Second)
		}
		return true
	}
	if _, clustered := e.store.(store.ClusterCoordinator); clustered {
		return e.IsCronLeader()
	}
	return true
}

// Nodes lists active shared observations, or this process for a local store.
func (e *Engine) Nodes(ctx context.Context) ([]store.NodeInfo, error) {
	if registry, ok := e.store.(store.NodeRegistry); ok {
		return registry.ListNodes(ctx)
	}
	return []store.NodeInfo{{NodeIdentity: e.Identity(), StartedAt: e.startedAt, LastSeenAt: time.Now()}}, nil
}

func (e *Engine) startHeartbeat(ctx context.Context) {
	registry, ok := e.store.(store.NodeRegistry)
	if !ok {
		return
	}
	report := func() {
		reportCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		info := store.NodeInfo{NodeIdentity: e.Identity(), StartedAt: e.startedAt, LastSeenAt: time.Now()}
		if err := registry.HeartbeatNode(reportCtx, info, 30*time.Second); err != nil && ctx.Err() == nil {
			log.Printf("node heartbeat: %v", err)
		}
	}
	report()
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				report()
			}
		}
	}()
}

func (d *DefaultExecutor) childEnvironment() []string {
	values := make(map[string]string)
	for _, entry := range os.Environ() {
		if key, value, ok := strings.Cut(entry, "="); ok {
			values[key] = value
		}
	}
	maps.Copy(values, d.cfg.PHPEnv)
	for key := range childEnvironmentSecretKeys {
		delete(values, key)
	}
	// Metadata is assigned last so php_env and inherited variables cannot spoof placement.
	values["TASKD_REGION"] = d.cfg.Region
	values["TASKD_NODE_ID"] = d.cfg.NodeID
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	env := make([]string, 0, len(keys))
	for _, key := range keys {
		env = append(env, key+"="+values[key])
	}
	return env
}

func (e *Engine) scheduleCronTick(now time.Time) {
	minuteKey := now.Unix() / 60
	global := e.IsCronLeader() && minuteKey != e.lastCronMinute
	targeted := minuteKey != e.lastTargetCronMinute
	if !global && !targeted {
		return
	}
	// A nonleader target tick must not consume the global leader's failover opportunity.
	if global {
		e.lastCronMinute = minuteKey
	}
	if targeted {
		e.lastTargetCronMinute = minuteKey
	}
	e.tickCronModes(now.Truncate(time.Minute), global, targeted)
}
