// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package cluster keeps the registry of clusters, their Kafka clients, cached snapshots,
// health and capabilities.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/secrets"
	"github.com/brokerium/brokerium/internal/store"
)

// View is everything the dashboard shows about one cluster.
type View struct {
	Cluster      *store.Cluster  `json:"cluster"`
	Snapshot     *kafka.Snapshot `json:"snapshot,omitempty"`
	Health       Health          `json:"health"`
	Capabilities Capabilities    `json:"capabilities"`
	Error        string          `json:"error,omitempty"`
	UpdatedAt    time.Time       `json:"updatedAt"`

	brokerConfigs map[int32][]kafka.ConfigEntry
}

// BrokerConfigs returns the configuration of each broker as read at most BrokerConfigInterval
// before the snapshot: every entry with its value, source and flags. The configurations stay on
// the server; sensitive entries carry no value.
func (v *View) BrokerConfigs() map[int32][]kafka.ConfigEntry {
	return v.brokerConfigs
}

// BrokerConfigInterval is how long the broker configurations of a cluster are kept before they
// are read again.
const BrokerConfigInterval = 5 * time.Minute

// brokerConfigRetry is how soon brokers that did not describe their configuration are asked again.
const brokerConfigRetry = time.Minute

type cachedClient struct {
	client    *kafka.Client
	updatedAt time.Time
}

type cachedConfigs struct {
	readAt  time.Time
	brokers map[int32][]kafka.ConfigEntry
}

// Service manages clients and snapshots of registered clusters.
type Service struct {
	store *store.Store
	box   *secrets.Box
	log   *slog.Logger
	// CertificateWarning is how long before expiry an agent certificate becomes a health issue.
	CertificateWarning time.Duration

	mu        sync.Mutex
	clients   map[string]cachedClient
	views     map[string]*View
	configs   map[string]*cachedConfigs
	refreshMu map[string]*sync.Mutex
	listeners []func(*View)
}

// New creates a Service.
func New(st *store.Store, box *secrets.Box, log *slog.Logger) *Service {
	return &Service{store: st, box: box, log: log, clients: map[string]cachedClient{}, views: map[string]*View{},
		configs: map[string]*cachedConfigs{}, refreshMu: map[string]*sync.Mutex{}}
}

// OnRefresh registers a callback invoked after each snapshot refresh.
func (s *Service) OnRefresh(fn func(*View)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listeners = append(s.listeners, fn)
}

// Profile decrypts the credentials of a cluster.
func (s *Service) Profile(c *store.Cluster) (kafka.Profile, error) {
	p := kafka.Profile{BootstrapServers: c.BootstrapServers, Security: c.Security}
	if err := s.box.OpenJSON(c.SecretsSealed, &p.Secrets); err != nil {
		return p, fmt.Errorf("decrypting credentials: %w", err)
	}
	return p, nil
}

// ControllerServers returns the optional controller listener addresses of a cluster
// (settings.controllerBootstrapServers).
func ControllerServers(c *store.Cluster) []string {
	raw, _ := c.Settings["controllerBootstrapServers"].([]any)
	var out []string
	for _, v := range raw {
		if s, ok := v.(string); ok && s != "" {
			out = append(out, s)
		}
	}
	return out
}

// ControllerProfile is the profile of the controller listeners of a cluster: the credentials of
// the cluster with the security protocol and SASL mechanism of the controller listener when its
// settings name them (settings.controllerSecurity).
func (s *Service) ControllerProfile(c *store.Cluster) (kafka.Profile, error) {
	p, err := s.Profile(c)
	if err != nil {
		return p, err
	}
	p.BootstrapServers = ControllerServers(c)
	if cs, ok := c.Settings["controllerSecurity"].(map[string]any); ok {
		p.Security.Protocol, _ = cs["protocol"].(string)
		p.Security.SASLMechanism, _ = cs["saslMechanism"].(string)
	}
	return p, nil
}

// controllerQuorum reads the quorum straight from the controllers when they are configured.
func (s *Service) controllerQuorum(ctx context.Context, c *store.Cluster) *kafka.Quorum {
	if len(ControllerServers(c)) == 0 {
		return nil
	}
	p, err := s.ControllerProfile(c)
	if err != nil {
		return nil
	}
	cc, err := kafka.NewControllerClient(p)
	if err != nil {
		return nil
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	q, err := cc.DescribeQuorum(ctx)
	if err != nil {
		s.log.Debug("reading the quorum from the controllers", "cluster", c.Name, "error", err)
		return nil
	}
	return q
}

// Client returns a cached Kafka client for the cluster.
func (s *Service) Client(ctx context.Context, id string) (*kafka.Client, *store.Cluster, error) {
	c, err := s.store.GetCluster(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	s.mu.Lock()
	cached, ok := s.clients[id]
	s.mu.Unlock()
	if ok && cached.updatedAt.Equal(c.UpdatedAt) {
		return cached.client, c, nil
	}
	p, err := s.Profile(c)
	if err != nil {
		return nil, c, err
	}
	cl, err := kafka.NewClient(p)
	if err != nil {
		return nil, c, err
	}
	s.mu.Lock()
	if old, ok := s.clients[id]; ok {
		old.client.Close()
	}
	s.clients[id] = cachedClient{client: cl, updatedAt: c.UpdatedAt}
	s.mu.Unlock()
	return cl, c, nil
}

// Invalidate drops the cached client and view of a cluster.
func (s *Service) Invalidate(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cached, ok := s.clients[id]; ok {
		cached.client.Close()
		delete(s.clients, id)
	}
	delete(s.views, id)
	delete(s.configs, id)
}

// ForgetBrokerConfigs drops the broker configurations read for a cluster, so that the next refresh
// reads them again, for example after they changed.
func (s *Service) ForgetBrokerConfigs(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.configs, id)
}

// Refresh collects a new snapshot now.
func (s *Service) Refresh(ctx context.Context, id string) (*View, error) {
	s.mu.Lock()
	lock, ok := s.refreshMu[id]
	if !ok {
		lock = &sync.Mutex{}
		s.refreshMu[id] = lock
	}
	s.mu.Unlock()
	lock.Lock()
	defer lock.Unlock()

	cl, c, err := s.Client(ctx, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, err
		}
		v := &View{Cluster: c, Health: Health{Status: HealthUnreachable, QuorumLeader: -1, Controller: -1, Versions: []string{},
			Issues: []Issue{{Severity: HealthCritical, Code: "unreachable", Message: err.Error()}}}, Error: err.Error(), UpdatedAt: time.Now()}
		if c != nil {
			v.Capabilities = CapabilitiesFor(c, nil)
		}
		s.mu.Lock()
		s.views[id] = v
		s.mu.Unlock()
		return v, nil
	}
	s.mu.Lock()
	var prev *kafka.Snapshot
	if old, ok := s.views[id]; ok {
		prev = old.Snapshot
	}
	s.mu.Unlock()
	snapCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	caps := CapabilitiesFor(c, nil)
	snap, err := cl.Snapshot(snapCtx, kafka.SnapshotOptions{Groups: true, MaxGroups: 500,
		SkipQuorum: !caps.DescribeQuorum, SkipReassignments: !caps.Reassign,
		SkipLogDirs: c.Flavor == store.FlavorConfluentCloud})
	v := &View{Cluster: c, UpdatedAt: time.Now()}
	if err != nil {
		v.Health = Health{Status: HealthUnreachable, QuorumLeader: -1, Controller: -1, Versions: []string{},
			Issues: []Issue{{Severity: HealthCritical, Code: "unreachable", Message: err.Error()}}}
		v.Error = err.Error()
		v.Capabilities = CapabilitiesFor(c, nil)
		if q := s.controllerQuorum(ctx, c); q != nil {
			v.Snapshot = &kafka.Snapshot{CollectedAt: time.Now(), ClusterID: c.KafkaClusterID, ControllerID: -1, Quorum: q}
			v.Snapshot.FillEmpty()
			v.Health = Evaluate(v.Snapshot, time.Now())
			v.Health.Status = HealthCritical
			v.Health.Issues = append([]Issue{{Severity: HealthCritical, Code: "brokers_unreachable",
				Message: "no broker answers; the quorum was read from the controllers: " + err.Error()}}, v.Health.Issues...)
			v.Capabilities = CapabilitiesFor(c, v.Snapshot)
		}
	} else {
		nodes, nodesErr := s.store.ListNodes(ctx, c.ID)
		v.brokerConfigs = s.brokerConfigs(snapCtx, c.ID, cl, snap)
		completeBrokers(snap, prev, v.brokerConfigs, nodes)
		v.Snapshot = snap
		v.Health = Evaluate(snap, time.Now())
		if nodesErr == nil {
			v.Health.Issues = append(v.Health.Issues, CertificateIssues(nodes, time.Now(), s.CertificateWarning)...)
			v.Health.settle()
		}
		v.Capabilities = CapabilitiesFor(c, snap)
		if snap.ClusterID != "" && snap.ClusterID != c.KafkaClusterID {
			if err := s.store.SetKafkaClusterID(ctx, c.ID, snap.ClusterID); err == nil {
				c.KafkaClusterID = snap.ClusterID
			}
		}
	}
	s.mu.Lock()
	s.views[id] = v
	listeners := append([]func(*View){}, s.listeners...)
	s.mu.Unlock()
	for _, fn := range listeners {
		fn(v)
	}
	return v, nil
}

// View returns the cached view, refreshing it when older than maxAge.
func (s *Service) View(ctx context.Context, id string, maxAge time.Duration) (*View, error) {
	s.mu.Lock()
	v, ok := s.views[id]
	s.mu.Unlock()
	if ok && time.Since(v.UpdatedAt) <= maxAge {
		c, err := s.store.GetCluster(ctx, id)
		if err != nil {
			return nil, err
		}
		cp := *v
		cp.Cluster = c
		return &cp, nil
	}
	return s.Refresh(ctx, id)
}

// Views returns views of all clusters, refreshing missing ones.
func (s *Service) Views(ctx context.Context, maxAge time.Duration) ([]*View, error) {
	clusters, err := s.store.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*View, len(clusters))
	var wg sync.WaitGroup
	for i, c := range clusters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := s.View(ctx, c.ID, maxAge)
			if err != nil {
				v = &View{Cluster: c, Health: Health{Status: HealthUnknown, Issues: []Issue{}}, Error: err.Error()}
			}
			out[i] = v
		}()
	}
	wg.Wait()
	return out, nil
}

// Run refreshes all clusters periodically until ctx ends.
func (s *Service) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		clusters, err := s.store.ListClusters(ctx)
		if err == nil {
			var wg sync.WaitGroup
			for _, c := range clusters {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, err := s.Refresh(ctx, c.ID); err != nil && ctx.Err() == nil {
						s.log.Warn("refreshing cluster", "cluster", c.Name, "error", err)
					}
				}()
			}
			wg.Wait()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// TestResult reports a connection test.
type TestResult struct {
	OK        bool   `json:"ok"`
	ClusterID string `json:"clusterId,omitempty"`
	Brokers   int    `json:"brokers"`
	Error     string `json:"error,omitempty"`
}

// TestConnection connects with a profile and reads metadata.
func TestConnection(ctx context.Context, p kafka.Profile) TestResult {
	cl, err := kafka.NewClient(p)
	if err != nil {
		return TestResult{Error: err.Error()}
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	md, err := cl.Adm.BrokerMetadata(ctx)
	if err != nil {
		return TestResult{Error: err.Error()}
	}
	return TestResult{OK: true, ClusterID: md.Cluster, Brokers: len(md.Brokers)}
}
