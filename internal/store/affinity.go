// Node identity and affinity are optional routing metadata shared by all drivers.
package store

import (
	"context"
	"slices"
	"sync"
	"time"
)

// NodeIdentity describes execution placement, independently of private lease owner IDs.
type NodeIdentity struct {
	NodeID string   `json:"node_id"`
	Region string   `json:"region"`
	Tags   []string `json:"tags"`
}

// TargetAffinity restricts dimensions with AND and values within a dimension with OR.
type TargetAffinity struct {
	TargetRegions []string `json:"target_regions,omitempty"`
	TargetNodes   []string `json:"target_nodes,omitempty"`
	TargetTags    []string `json:"target_tags,omitempty"`
}

// Empty reports whether this target preserves unrestricted legacy scheduling.
func (t TargetAffinity) Empty() bool {
	return len(t.TargetRegions) == 0 && len(t.TargetNodes) == 0 && len(t.TargetTags) == 0
}

// NodeMatchesTarget accepts every empty dimension and requires each restricted dimension.
func NodeMatchesTarget(node NodeIdentity, target TargetAffinity) bool {
	if len(target.TargetRegions) > 0 && !slices.Contains(target.TargetRegions, node.Region) {
		return false
	}
	if len(target.TargetNodes) > 0 && !slices.Contains(target.TargetNodes, node.NodeID) {
		return false
	}
	if len(target.TargetTags) == 0 {
		return true
	}
	for _, tag := range node.Tags {
		if slices.Contains(target.TargetTags, tag) {
			return true
		}
	}
	return false
}

// Affinity returns a job's optional execution placement constraints.
func (j Job) Affinity() TargetAffinity {
	return TargetAffinity{j.TargetRegions, j.TargetNodes, j.TargetTags}
}

// Affinity returns a cron's optional execution placement constraints.
func (c CronSpec) Affinity() TargetAffinity {
	return TargetAffinity{c.TargetRegions, c.TargetNodes, c.TargetTags}
}

// NodeConfigurer keeps the legacy Store interface and constructors source compatible.
type NodeConfigurer interface {
	SetNodeIdentity(NodeIdentity)
}

type nodeState struct {
	identityMu sync.RWMutex
	identity   NodeIdentity
}

// SetNodeIdentity copies routing metadata; it never changes lease fencing identity.
func (s *nodeState) SetNodeIdentity(node NodeIdentity) {
	s.identityMu.Lock()
	defer s.identityMu.Unlock()
	node.Tags = append([]string{}, node.Tags...)
	s.identity = node
}

// NodeIdentity returns a detached snapshot safe for concurrent observations.
func (s *nodeState) NodeIdentity() NodeIdentity {
	s.identityMu.RLock()
	defer s.identityMu.RUnlock()
	node := s.identity
	node.Tags = append([]string{}, node.Tags...)
	return node
}

// NodeInfo records a live process's identity and observation timestamps.
type NodeInfo struct {
	NodeIdentity
	StartedAt  time.Time `json:"started_at"`
	LastSeenAt time.Time `json:"last_seen_at"`
}

// NodeRegistry optionally provides shared, expiring cluster observations.
type NodeRegistry interface {
	HeartbeatNode(context.Context, NodeInfo, time.Duration) error
	ListNodes(context.Context) ([]NodeInfo, error)
}

// TargetCronCoordinator elects a leader among nodes eligible for one constrained cron.
type TargetCronCoordinator interface {
	AcquireTargetCron(context.Context, string, time.Duration) bool
}

func copyJobAffinity(job Job) Job {
	job.TargetRegions = slices.Clone(job.TargetRegions)
	job.TargetNodes = slices.Clone(job.TargetNodes)
	job.TargetTags = slices.Clone(job.TargetTags)
	return job
}

func copyCronAffinity(spec CronSpec) CronSpec {
	spec.TargetRegions = slices.Clone(spec.TargetRegions)
	spec.TargetNodes = slices.Clone(spec.TargetNodes)
	spec.TargetTags = slices.Clone(spec.TargetTags)
	return spec
}
