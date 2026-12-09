// Redis node observations expire independently of execution leases and cron leadership.
package store

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/redis/go-redis/v9"
)

// HeartbeatNode publishes one process observation with a bounded TTL.
func (s *RedisStore) HeartbeatNode(ctx context.Context, info NodeInfo, ttl time.Duration) error {
	if s.rdb == nil {
		return fmt.Errorf("redis node registry unavailable")
	}
	if ttl <= 0 {
		return fmt.Errorf("node heartbeat TTL must be positive")
	}
	raw, err := json.Marshal(info)
	if err != nil {
		return err
	}
	// Encode IDs so glob characters in user configuration never affect key discovery.
	key := s.k("node:" + hex.EncodeToString([]byte(info.NodeID)))
	return s.rdb.Set(ctx, key, raw, ttl).Err()
}

// ListNodes scans heartbeat keys and ignores observations that expire during the scan.
func (s *RedisStore) ListNodes(ctx context.Context) ([]NodeInfo, error) {
	nodes := make([]NodeInfo, 0)
	if s.rdb == nil {
		return nil, fmt.Errorf("redis node registry unavailable")
	}
	// SCAN MATCH treats prefixes as globs; quote literal metacharacters.
	pattern := ""
	for _, ch := range s.k("node:") {
		if ch == '*' || ch == '?' || ch == '[' || ch == ']' || ch == '\\' {
			pattern += "\\"
		}
		pattern += string(ch)
	}
	iter := s.rdb.Scan(ctx, 0, pattern+"*", 128).Iterator()
	seen := make(map[string]bool)
	for iter.Next(ctx) {
		key := iter.Val()
		if seen[key] {
			continue
		}
		seen[key] = true
		raw, err := s.rdb.Get(ctx, key).Bytes()
		if err == redis.Nil {
			continue
		}
		if err != nil {
			return nil, err
		}
		var info NodeInfo
		if err := json.Unmarshal(raw, &info); err != nil {
			return nil, fmt.Errorf("decode node observation: %w", err)
		}
		nodes = append(nodes, info)
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })
	return nodes, nil
}

// AcquireTargetCron keeps one eligible node as scheduler even when jobs finish immediately.
func (s *RedisStore) AcquireTargetCron(ctx context.Context, cronID string, ttl time.Duration) bool {
	if s.rdb == nil || ttl <= 0 {
		return false
	}
	key := s.k("cron_target:" + hex.EncodeToString([]byte(cronID)))
	value, err := luaAcquireLeader.Run(ctx, s.rdb, []string{key}, s.nodeID, ttl.Milliseconds()).Int()
	return err == nil && value == 1
}
