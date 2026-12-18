// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// Step kinds of change-listeners.
const (
	// KindSaveListeners stores the listeners of a phase with the material they need, marks them
	// applied once the nodes restarted with them, and moves the connection of Brokerium.
	KindSaveListeners = "node-save-listeners"
	// KindWaitVoters waits until every voter announces a controller listener to the quorum.
	KindWaitVoters = "node-wait-voters"
)

// ListenerTarget are the listeners and security that a cluster moves to.
type ListenerTarget struct {
	Listeners Listeners `json:"listeners"`
	Security  Security  `json:"security"`
}

// ListenerArgs are the arguments of KindSaveListeners.
type ListenerArgs struct {
	Phase     string    `json:"phase"`
	Listeners Listeners `json:"listeners"`
	Security  Security  `json:"security"`
	// Users gives the PLAIN users their uploaded passwords.
	Users bool `json:"users,omitempty"`
	// Registration moves the connection of Brokerium to the listener it authenticates on best
	// among the listeners it moves to.
	Registration *ListenerTarget `json:"registration,omitempty"`
	// Applied marks the stored listeners applied once every node has restarted with them.
	Applied bool `json:"applied,omitempty"`
}

// VotersArgs are the arguments of KindWaitVoters.
type VotersArgs struct {
	Listener       string `json:"listener"`
	TimeoutSeconds int    `json:"timeoutSeconds,omitempty"`
}

func (m *Manager) stepSaveListeners(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	var a ListenerArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	c, err := m.Store.GetCluster(ctx, x.Cluster.ID)
	if err != nil {
		return nil, err
	}
	docker := c.Provider == store.ProviderDocker
	s := settingsOf(c)
	ls, sec := a.Listeners, a.Security
	detail := map[string]any{"phase": a.Phase}
	if a.Applied {
		ls, sec = listenersOf(s, docker), securityOf(s)
		if t := ls.Transition; t != nil && t.Phase == PhaseRemove {
			ls.Transition = nil
		} else if t != nil {
			done := *t
			done.Partial = false
			ls.Transition = &done
		}
		detail["applied"] = true
	} else {
		prepared, err := m.prepareListeners(ctx, x, c, a)
		if err != nil {
			return nil, err
		}
		maps.Copy(detail, prepared)
		if t := ls.Transition; t != nil {
			partial := *t
			partial.Partial = true
			ls.Transition = &partial
		}
	}
	s.Listeners, s.Security = &ls, &sec
	saved := s.toMap()
	c.Settings["listeners"], c.Settings["security"] = saved["listeners"], saved["security"]
	if a.Registration != nil && !a.Applied {
		moved, err := m.moveConnection(ctx, c, *a.Registration)
		if err != nil {
			return nil, err
		}
		maps.Copy(detail, moved)
	}
	if err := m.Store.UpdateCluster(ctx, c); err != nil {
		return nil, err
	}
	x.Cluster = c
	m.Clusters.Invalidate(c.ID)
	if cl, _, err := m.Clusters.Client(ctx, c.ID); err == nil {
		x.Client = cl
	}
	if !a.Applied {
		audit, _ := json.Marshal(listenerAudit(x.Op.ID, a, ls))
		if err := m.Store.AddAudit(ctx, store.AuditEntry{Actor: x.Op.CreatedBy, Action: "cluster.listeners", ClusterID: c.ID,
			Target: c.Name, Detail: audit}); err != nil {
			return nil, err
		}
	}
	detail["listeners"] = listenerNames(ls)
	return detail, nil
}

// listenerNames name the listeners of a state for step details and the audit log.
func listenerNames(ls Listeners) map[string]any {
	names := make([]string, 0, len(ls.Clients))
	for _, l := range ls.Clients {
		names = append(names, describeListener(l))
	}
	out := map[string]any{"clients": names, "interBroker": ls.InterBroker, "controller": describeListener(ls.Controller)}
	if t := ls.Transition; t != nil {
		if t.Controller != nil {
			out["secondController"] = describeListener(*t.Controller)
		}
		if len(t.Leaving) > 0 {
			out["leaving"] = t.Leaving
		}
	}
	return out
}

func listenerAudit(operation string, a ListenerArgs, ls Listeners) map[string]any {
	out := map[string]any{"operation": operation, "phase": a.Phase, "listeners": listenerNames(ls), "users": a.Security.Users}
	if a.Registration != nil {
		reg, _ := a.Registration.Listeners.registration(a.Registration.Security.Certificates != CertificatesNodes)
		out["registration"] = describeListener(reg)
	}
	return out
}

// prepareListeners creates what the listeners of a phase need before the nodes restart with them:
// the passwords of the users of Brokerium, the CA certificate, the uploaded passwords of PLAIN
// users and the SCRAM credentials of Brokerium and of the brokers.
func (m *Manager) prepareListeners(ctx context.Context, x *ops.Exec, c *store.Cluster, a ListenerArgs) (map[string]any, error) {
	ls, sec := a.Listeners, a.Security
	mat, err := m.LoadSecurity(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	detail := map[string]any{}
	if ls.usesSASL() {
		if mat.Secrets.AdminPassword == "" {
			mat.Secrets.AdminPassword = newPassword()
		}
		if mat.Secrets.BrokerPassword == "" {
			mat.Secrets.BrokerPassword = newPassword()
		}
	}
	if ls.usesTLS() {
		ca, err := m.issuer(ctx, sec, mat)
		if err != nil {
			return nil, err
		}
		if sec.Certificates == CertificatesBrokerium {
			mat.CACertPEM = ca.PEM()
		}
	}
	if a.Users {
		users := map[string]string{}
		var changed []string
		for _, u := range sec.Users {
			if pw, ok := mat.Secrets.PendingUsers[u]; ok {
				users[u] = pw
				delete(mat.Secrets.PendingUsers, u)
				changed = append(changed, u)
			} else if pw, ok := mat.Secrets.Users[u]; ok {
				users[u] = pw
			} else {
				return nil, fmt.Errorf("the password of %s is missing; upload it and plan the change again", u)
			}
		}
		mat.Secrets.Users = users
		detail["newPasswords"] = changed
	}
	if err := m.SaveSecurity(ctx, c.ID, mat, "brokerium"); err != nil {
		return nil, err
	}
	created, err := ensureScram(ctx, x.Client, ls, mat)
	if err != nil {
		return nil, fmt.Errorf("creating the SCRAM credentials of Brokerium: %w", err)
	}
	if len(created) > 0 {
		detail["scramCredentials"] = created
	}
	return detail, nil
}

// ensureScram creates the SCRAM credentials that listeners ls need and the cluster lacks:
// Brokerium's for every SCRAM mechanism of the client listeners and the brokers' for the mechanism
// of the inter-broker listener. It returns them as user and mechanism.
func ensureScram(ctx context.Context, cl *kafka.Client, ls Listeners, mat *SecurityMaterial) ([]string, error) {
	want := map[string][]string{}
	for _, mech := range ls.scramMechanisms() {
		want[AdminUser] = append(want[AdminUser], mech)
	}
	if ib := ls.interBroker(); ib.sasl() && ib.mechanism() != MechanismPlain {
		want[BrokerUser] = []string{ib.mechanism()}
	}
	if len(want) == 0 {
		return nil, nil
	}
	if cl == nil {
		return nil, fmt.Errorf("the cluster is unreachable")
	}
	described, err := cl.Adm.DescribeUserSCRAMs(ctx)
	if err != nil {
		return nil, err
	}
	passwords := map[string]string{AdminUser: mat.Secrets.AdminPassword, BrokerUser: mat.Secrets.BrokerPassword}
	var upserts []kadm.UpsertSCRAM
	var created []string
	for _, user := range slices.Sorted(maps.Keys(want)) {
		for _, mech := range want[user] {
			if slices.ContainsFunc(described[user].CredInfos, func(ci kadm.CredInfo) bool { return ci.Mechanism.String() == mech }) {
				continue
			}
			m := kadm.ScramSha512
			if mech == MechanismScramSHA256 {
				m = kadm.ScramSha256
			}
			upserts = append(upserts, kadm.UpsertSCRAM{User: user, Mechanism: m, Iterations: 8192, Password: passwords[user]})
			created = append(created, user+" "+mech)
		}
	}
	if len(upserts) == 0 {
		return nil, nil
	}
	resp, err := cl.Adm.AlterUserSCRAMs(ctx, nil, upserts)
	if err != nil {
		return nil, err
	}
	for _, r := range resp {
		if r.Err != nil {
			return nil, fmt.Errorf("%s: %w %s", r.User, r.Err, r.ErrMessage)
		}
	}
	return created, nil
}

// moveConnection makes the listener that Brokerium authenticates on best among the listeners of
// target the connection of cluster c, and the controller listener the connection to the
// controllers, with the addresses of the managed nodes.
func (m *Manager) moveConnection(ctx context.Context, c *store.Cluster, target ListenerTarget) (map[string]any, error) {
	reg, ok := target.Listeners.registration(target.Security.Certificates != CertificatesNodes)
	if !ok {
		return nil, fmt.Errorf("no client listener that Brokerium can authenticate on")
	}
	if err := m.registerOn(ctx, c, target.Listeners, target.Security); err != nil {
		return nil, fmt.Errorf("moving the connection of Brokerium to %s: %w", reg.Name, err)
	}
	mn, err := m.managedNodes(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	docker := c.Provider == store.ProviderDocker
	s := settingsOf(c)
	var servers []string
	for _, b := range mn.brokers {
		if b.KafkaNodeID != nil {
			servers = append(servers, m.brokerAddress(s, docker, hostOf(docker, b), *b.KafkaNodeID))
		}
	}
	s.ControllerBootstrapServers = nil
	for _, n := range mn.controllers {
		if n.KafkaNodeID != nil {
			s.ControllerBootstrapServers = append(s.ControllerBootstrapServers, m.controllerAddress(s, docker, n.Role, hostOf(docker, n), *n.KafkaNodeID))
		}
	}
	if len(servers) > 0 {
		c.BootstrapServers = servers
	}
	c.Settings["controllerBootstrapServers"] = s.toMap()["controllerBootstrapServers"]
	return map[string]any{"registration": describeListener(reg), "bootstrapServers": c.BootstrapServers,
		"controllerBootstrapServers": s.ControllerBootstrapServers}, nil
}

func (m *Manager) stepWaitVoters(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	var a VotersArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	timeout := 3 * time.Minute
	if a.TimeoutSeconds > 0 {
		timeout = time.Duration(a.TimeoutSeconds) * time.Second
	}
	var missing []string
	_, err := poll(ctx, x, timeout, 5*time.Second, "every voter to announce "+a.Listener, func(ctx context.Context) (bool, any, error) {
		q, err := x.Client.DescribeQuorum(ctx)
		if err != nil {
			return false, nil, err
		}
		missing = missing[:0]
		for _, v := range q.Voters {
			if !slices.ContainsFunc(v.Endpoints, func(e kafka.Endpoint) bool { return e.Name == a.Listener }) {
				missing = append(missing, fmt.Sprint(v.NodeID))
			}
		}
		return len(missing) == 0, map[string]any{"voters": len(q.Voters), "without": missing}, nil
	})
	if err != nil {
		return nil, fmt.Errorf("voters %s do not announce %s to the quorum (UpdateRaftVoter, KIP-853); the nodes keep connecting to the "+
			"controllers on the old listener: %w", strings.Join(missing, ", "), a.Listener, err)
	}
	return map[string]any{"listener": a.Listener, "announced": true}, nil
}
