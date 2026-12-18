// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkatls"
	"github.com/brokerium/brokerium/internal/store"
)

// Brokerium renews the certificates it issued for TLS listeners kafkatls.RenewBefore their expiry,
// writes them to the nodes and makes Kafka load them without a restart by setting the keystore
// location of every TLS listener of the node again (KAFKA-7429): brokers through the cluster,
// controllers through the controller listener, where the active controller records the key for
// the node and the node applies it.

// ErrNoTLS is returned for clusters whose listeners have no TLS.
var ErrNoTLS = errors.New("no listener of the cluster has TLS")

// CertificateStatus is the certificate of the listeners of a node.
type CertificateStatus struct {
	Node     string    `json:"node"`
	NodeID   *int32    `json:"nodeId"`
	Subject  string    `json:"subject"`
	Names    []string  `json:"names"`
	NotAfter time.Time `json:"notAfter"`
	// RenewAt is when Brokerium renews the certificate; nil for uploaded certificates.
	RenewAt       *time.Time `json:"renewAt"`
	Uploaded      bool       `json:"uploaded"`
	ReloadPending bool       `json:"reloadPending"`
}

// Renewal is what renewing the certificate of a node did.
type Renewal struct {
	Node     string    `json:"node"`
	NotAfter time.Time `json:"notAfter"`
	Renewed  bool      `json:"renewed"`
	Loaded   bool      `json:"loaded"`
	Error    string    `json:"error,omitempty"`
}

// usesTLS reports whether Brokerium runs the nodes of a cluster with TLS listeners.
func usesTLS(c *store.Cluster) bool {
	docker := c.Provider == store.ProviderDocker
	return (docker || c.Provider == store.ProviderAgent) && listenersOf(settingsOf(c), docker).usesTLS()
}

// CertificateStatuses lists the certificates of the nodes of a cluster.
func (m *Manager) CertificateStatuses(ctx context.Context, clusterID string) ([]CertificateStatus, error) {
	nodes, err := m.Store.ListNodes(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	names := map[string]*store.Node{}
	for _, n := range nodes {
		names[n.ID] = n
	}
	certs, err := m.Store.ListNodeCertificates(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	out := []CertificateStatus{}
	for _, nc := range certs {
		parsed, err := kafkatls.ParseCerts(nc.CertPEM)
		if err != nil {
			return nil, err
		}
		st := CertificateStatus{Node: nc.NodeID, Subject: parsed[0].Subject.String(), Names: kafkatls.Names(parsed[0]),
			NotAfter: nc.NotAfter, Uploaded: nc.Uploaded, ReloadPending: nc.ReloadPending}
		if n := names[nc.NodeID]; n != nil {
			st.Node, st.NodeID = n.Name, n.KafkaNodeID
		}
		if !nc.Uploaded {
			at := kafkatls.RenewAt(parsed[0].NotBefore, parsed[0].NotAfter)
			st.RenewAt = &at
		}
		out = append(out, st)
	}
	return out, nil
}

// RenewCertificates renews due certificates of every cluster with TLS listeners now and then every
// interval, until ctx ends.
func (m *Manager) RenewCertificates(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		clusters, err := m.Store.ListClusters(ctx)
		if err != nil {
			m.Log.Warn("listing clusters for certificate renewal", "error", err)
		}
		for _, c := range clusters {
			if !usesTLS(c) {
				continue
			}
			renewals, err := m.RenewClusterCertificates(ctx, c.ID, false, "brokerium")
			if err != nil {
				m.Log.Warn("renewing certificates", "cluster", c.Name, "error", err)
			}
			for _, r := range renewals {
				if r.Error != "" {
					m.Log.Warn("renewing the certificate of a node", "cluster", c.Name, "node", r.Node, "error", r.Error)
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// RenewClusterCertificates renews the certificates that Brokerium issued for the nodes of a
// cluster and for itself, those that are due or, with now, all of them, and makes the nodes load
// certificates they do not run with yet.
func (m *Manager) RenewClusterCertificates(ctx context.Context, clusterID string, now bool, actor string) ([]Renewal, error) {
	c, err := m.Store.GetCluster(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	if !usesTLS(c) {
		return nil, ErrNoTLS
	}
	s := settingsOf(c)
	docker := c.Provider == store.ProviderDocker
	ls, sec := listenersOf(s, docker), securityOf(s)
	mat, err := m.LoadSecurity(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	nodes, err := m.Store.ListNodes(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	out := []Renewal{}
	for _, n := range nodes {
		if n.KafkaNodeID == nil || n.Role == "" {
			continue
		}
		nc, err := m.Store.GetNodeCertificate(ctx, n.ID)
		if errors.Is(err, store.ErrNotFound) || (err == nil && nc.ClusterID != c.ID) {
			continue
		} else if err != nil {
			return out, err
		}
		r := Renewal{Node: n.Name, NotAfter: nc.NotAfter}
		parsed, err := kafkatls.ParseCerts(nc.CertPEM)
		if err != nil {
			return out, err
		}
		due := now || !time.Now().Before(kafkatls.RenewAt(parsed[0].NotBefore, parsed[0].NotAfter))
		if due && !nc.Uploaded && sec.Certificates != CertificatesNodes {
			names := union(kafkatls.Names(parsed[0]), certificateNames(docker, n, hostOf(docker, n)))
			issued, err := m.issueNodeCertificate(ctx, c, sec, mat, n, names, true)
			if err != nil {
				r.Error = err.Error()
				out = append(out, r)
				continue
			}
			r.Renewed, r.NotAfter = true, issued.NotAfter
			if nc, err = m.Store.GetNodeCertificate(ctx, n.ID); err != nil {
				return out, err
			}
		}
		if nc.ReloadPending {
			if err := m.loadCertificate(ctx, c, ls, mat, n, nc); err != nil {
				r.Error = err.Error()
			} else if err := m.Store.NodeCertificateLoaded(ctx, n.ID, nc.NotAfter); err != nil {
				return out, err
			} else {
				r.Loaded = true
			}
		}
		if r.Renewed || r.Loaded || r.Error != "" {
			out = append(out, r)
		}
	}
	renewedAdmin, err := m.renewAdminCertificate(ctx, c, ls, sec, mat, now)
	if err != nil {
		out = append(out, Renewal{Node: "Brokerium", Error: err.Error()})
	} else if renewedAdmin != nil {
		out = append(out, *renewedAdmin)
	}
	if len(out) > 0 {
		detail, _ := json.Marshal(map[string]any{"renewals": out})
		result := "ok"
		for _, r := range out {
			if r.Error != "" {
				result = "error"
			}
		}
		_ = m.Store.AddAudit(ctx, store.AuditEntry{Actor: actor, Action: "cluster.certificates.renew", ClusterID: c.ID,
			Target: c.Name, Result: result, Detail: detail})
	}
	return out, nil
}

// loadCertificate writes the certificate of node n to its managed directory and makes Kafka load
// it.
func (m *Manager) loadCertificate(ctx context.Context, c *store.Cluster, ls Listeners, mat *SecurityMaterial, n *store.Node,
	nc *store.NodeCertificate) error {
	if !m.Gateway.Connected(n.ID) {
		return fmt.Errorf("the agent of %s is not connected", n.Name)
	}
	key, err := m.Box.Open(nc.KeySealed)
	if err != nil {
		return fmt.Errorf("the key of the certificate: %w", err)
	}
	managed, err := managedDirOf(n)
	if err != nil {
		return err
	}
	cmd, err := WriteFilesCommand(n, tlsFiles(nc.CertPEM, string(key), mat.CACertPEM), nil)
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if _, err := m.Gateway.Send(wctx, n.ID, cmd); err != nil {
		return fmt.Errorf("writing the certificate: %w", err)
	}
	keystore := path.Join(managed, tlsDir, keystoreFile)
	docker := c.Provider == store.ProviderDocker
	sec := securityOf(settingsOf(c))
	var brokerKeys, controllerKeys []string
	for _, l := range ls.node(n.Role, docker, sec.Certificates != CertificatesNodes) {
		if !l.tls() {
			continue
		}
		key := "listener.name." + strings.ToLower(l.Name) + ".ssl.keystore.location"
		if l.Name == ControllerListener {
			controllerKeys = append(controllerKeys, key)
		} else {
			brokerKeys = append(brokerKeys, key)
		}
	}
	rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if runsBroker(n.Role) && len(brokerKeys) > 0 {
		if err := m.reloadOnBroker(rctx, c, *n.KafkaNodeID, brokerKeys, keystore); err != nil {
			return err
		}
	}
	if runsController(n.Role) && len(controllerKeys) > 0 {
		if err := m.reloadOnController(rctx, c, *n.KafkaNodeID, controllerKeys, keystore); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) reloadOnBroker(ctx context.Context, c *store.Cluster, id int32, keys []string, keystore string) error {
	cl, _, err := m.Clusters.Client(ctx, c.ID)
	if err != nil {
		return err
	}
	alters := make([]kadm.AlterConfig, 0, len(keys))
	for _, k := range keys {
		alters = append(alters, kadm.AlterConfig{Op: kadm.SetConfig, Name: k, Value: &keystore})
	}
	resp, err := cl.Adm.AlterBrokerConfigs(ctx, alters, id)
	if err == nil {
		for _, r := range resp {
			if r.Err != nil {
				err = fmt.Errorf("%w: %s", r.Err, r.ErrMessage)
			}
		}
	}
	if err != nil {
		return fmt.Errorf("loading the certificate on broker %d: %w", id, err)
	}
	return nil
}

func (m *Manager) reloadOnController(ctx context.Context, c *store.Cluster, id int32, keys []string, keystore string) error {
	p, err := m.Clusters.ControllerProfile(c)
	if err != nil {
		return err
	}
	if len(p.BootstrapServers) == 0 {
		return errors.New("the cluster has no controller addresses")
	}
	cc, err := kafka.NewControllerClient(p)
	if err != nil {
		return err
	}
	defer cc.Close()
	values := map[string]string{}
	for _, k := range keys {
		values[k] = keystore
	}
	if err := cc.SetNodeConfig(ctx, id, values); err != nil {
		return fmt.Errorf("loading the certificate on controller %d: %w", id, err)
	}
	return nil
}

// renewAdminCertificate renews the client certificate of Brokerium in the connection of a cluster
// when it is due, or with now.
func (m *Manager) renewAdminCertificate(ctx context.Context, c *store.Cluster, ls Listeners, sec Security, mat *SecurityMaterial,
	now bool) (*Renewal, error) {
	if !ls.adminCertificate(sec.Certificates != CertificatesNodes) {
		return nil, nil
	}
	var secrets store.Secrets
	if err := m.Box.OpenJSON(c.SecretsSealed, &secrets); err != nil {
		return nil, err
	}
	if secrets.TLSClientCertPEM == "" {
		return nil, nil
	}
	certs, err := kafkatls.ParseCerts(secrets.TLSClientCertPEM)
	if err != nil {
		return nil, err
	}
	if !now && time.Now().Before(kafkatls.RenewAt(certs[0].NotBefore, certs[0].NotAfter)) {
		return nil, nil
	}
	ca, err := m.issuer(ctx, sec, mat)
	if err != nil {
		return nil, err
	}
	issued, err := ca.Issue(kafkatls.Request{Subject: kafkatls.AdminSubject(c.Name), Client: true, Lifetime: m.CertLifetime})
	if err != nil {
		return nil, err
	}
	secrets.TLSClientCertPEM, secrets.TLSClientKeyPEM = issued.CertPEM, issued.KeyPEM
	if c.SecretsSealed, err = m.Box.SealJSON(secrets); err != nil {
		return nil, err
	}
	if err := m.Store.UpdateCluster(ctx, c); err != nil {
		return nil, err
	}
	m.Clusters.Invalidate(c.ID)
	return &Renewal{Node: "Brokerium", NotAfter: issued.NotAfter, Renewed: true, Loaded: true}, nil
}
