// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/kafkatls"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// ClusterSecrets are the sealed secrets of the security material of a cluster.
type ClusterSecrets struct {
	AdminPassword  string `json:"adminPassword,omitempty"`
	BrokerPassword string `json:"brokerPassword,omitempty"`
	// Users are the passwords of the SASL users of the cluster by name.
	Users map[string]string `json:"users,omitempty"`
	// PendingUsers are passwords uploaded for the PLAIN users of a running cluster, which the
	// nodes get with change-listeners.
	PendingUsers map[string]string `json:"pendingUsers,omitempty"`
	// CAKeyPEM is the key of an operator CA, whose certificate is the CA certificate of the
	// material.
	CAKeyPEM string `json:"caKeyPem,omitempty"`
}

// SecurityMaterial is the security material of a cluster: the CA certificates its listeners trust
// and offer to clients, and its secrets.
type SecurityMaterial struct {
	CACertPEM string
	Secrets   ClusterSecrets
}

// LoadSecurity opens the security material of a cluster; a cluster without one has none.
func (m *Manager) LoadSecurity(ctx context.Context, clusterID string) (*SecurityMaterial, error) {
	cs, err := m.Store.GetClusterSecurity(ctx, clusterID)
	if errors.Is(err, store.ErrNotFound) {
		return &SecurityMaterial{}, nil
	} else if err != nil {
		return nil, err
	}
	mat := &SecurityMaterial{CACertPEM: cs.CACertPEM}
	if err := m.Box.OpenJSON(cs.SecretsSealed, &mat.Secrets); err != nil {
		return nil, fmt.Errorf("the security material of the cluster: %w", err)
	}
	return mat, nil
}

// SaveSecurity seals and stores the security material of a cluster.
func (m *Manager) SaveSecurity(ctx context.Context, clusterID string, mat *SecurityMaterial, actor string) error {
	sealed, err := m.Box.SealJSON(mat.Secrets)
	if err != nil {
		return err
	}
	return m.Store.SetClusterSecurity(ctx, &store.ClusterSecurity{ClusterID: clusterID, CACertPEM: mat.CACertPEM,
		SecretsSealed: sealed, UpdatedBy: actor})
}

// UploadNodeCertificate stores a certificate and key that the operator uploaded for an agent node
// of a cluster; reload makes a node that runs load it.
func (m *Manager) UploadNodeCertificate(ctx context.Context, clusterID, nodeID string, nc *kafkatls.NodeCertificate, reload bool) error {
	sealed, err := m.Box.Seal([]byte(nc.KeyPEM))
	if err != nil {
		return err
	}
	return m.Store.SetNodeCertificate(ctx, &store.NodeCertificate{NodeID: nodeID, ClusterID: clusterID, CertPEM: nc.CertPEM,
		KeySealed: sealed, NotAfter: nc.Leaf.NotAfter, Uploaded: true, ReloadPending: reload})
}

// newPassword is a password for the SASL users of Brokerium.
func newPassword() string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// newClusterSecurity checks the listeners and security that bootstrap-cluster creates a cluster
// with: the license, the listeners, the hosts and what the operator uploaded for the cluster.
func (m *Manager) newClusterSecurity(ctx context.Context, c *store.Cluster, docker bool, params bootstrapParams, members []member,
	portBase int) (Listeners, Security, error) {
	if !edition.Allows(edition.Security) {
		return Listeners{}, Security{}, fmt.Errorf("creating a cluster with listeners, TLS or SASL of your choice: %w",
			edition.LicenseRequired(edition.Security))
	}
	ls := DefaultListeners(docker)
	if params.Listeners != nil {
		ls = *params.Listeners
	}
	if ls.Controller.Name == "" {
		ls.Controller.Name = ControllerListener
	}
	sec := Security{}
	if params.Security != nil {
		sec = *params.Security
	}
	if sec.Certificates == "" {
		sec.Certificates = CertificatesBrokerium
	}
	if err := ValidateListeners(ls, docker); err != nil {
		return Listeners{}, Security{}, err
	}
	if err := validateSecurity(ls, sec, docker); err != nil {
		return Listeners{}, Security{}, err
	}
	if docker {
		if err := checkPublishedPorts(ls, portBase); err != nil {
			return Listeners{}, Security{}, err
		}
	} else if err := checkSecurityHosts(ls, members); err != nil {
		return Listeners{}, Security{}, err
	}
	if len(sec.Users) > 0 || (ls.usesTLS() && sec.Certificates != CertificatesBrokerium) {
		mat, err := m.uploaded(ctx, c.ID)
		if err != nil {
			return Listeners{}, Security{}, err
		}
		if err := checkMaterial(ls, sec, mat, members); err != nil {
			return Listeners{}, Security{}, err
		}
	}
	return ls, sec, nil
}

// checkPublishedPorts checks that the listeners of a Docker cluster keep out of the ports its nodes
// publish on localhost.
func checkPublishedPorts(ls Listeners, portBase int) error {
	for _, l := range append(slices.Clone(ls.Clients), ls.Controller) {
		if l.Port >= portBase && l.Port <= portBase+999 {
			return fmt.Errorf("listeners: port %d of %s is in the range that the nodes publish on localhost, %d to %d",
				l.Port, l.Name, portBase, portBase+999)
		}
	}
	return nil
}

// material tells what the operator uploaded for a new cluster.
type material struct {
	users map[string]bool
	// ca is an operator CA with its key, trust the CA certificates for uploaded certificates.
	ca, trust bool
	// nodes are the agent nodes with uploaded certificates.
	nodes map[string]bool
}

func (m *Manager) uploaded(ctx context.Context, clusterID string) (material, error) {
	out := material{users: map[string]bool{}, nodes: map[string]bool{}}
	mat, err := m.LoadSecurity(ctx, clusterID)
	if err != nil {
		return out, err
	}
	for u := range mat.Secrets.Users {
		out.users[u] = true
	}
	out.trust = mat.CACertPEM != ""
	out.ca = out.trust && mat.Secrets.CAKeyPEM != ""
	certs, err := m.Store.ListNodeCertificates(ctx, clusterID)
	if err != nil {
		return out, err
	}
	for _, c := range certs {
		if c.Uploaded {
			out.nodes[c.NodeID] = true
		}
	}
	return out, nil
}

// checkMaterial checks that the operator uploaded what the security of a new cluster needs.
func checkMaterial(ls Listeners, sec Security, mat material, members []member) error {
	for _, u := range sec.Users {
		if !mat.users[u] {
			return fmt.Errorf("security.users: the password of %s has not been uploaded", u)
		}
	}
	if !ls.usesTLS() {
		return nil
	}
	switch sec.Certificates {
	case CertificatesCA:
		if !mat.ca {
			return errors.New("security.certificates: upload the certificate and the key of your CA first")
		}
	case CertificatesNodes:
		if !mat.trust {
			return errors.New("security.certificates: upload the CA certificates that issued the certificates of the nodes first")
		}
		for _, mb := range members {
			if mb.node != nil && !mat.nodes[mb.node.ID] {
				return fmt.Errorf("security.certificates: upload the certificate and the key of %s first", mb.name)
			}
		}
	}
	return nil
}

// checkSecurityHosts checks the hosts of a new agent cluster against its listeners: their agents
// can write certificates and secrets, and each bind address is one the agent reports.
func checkSecurityHosts(ls Listeners, members []member) error {
	chosen := map[string]bool{}
	for _, mb := range members {
		if mb.node == nil {
			continue
		}
		chosen[mb.node.ID] = true
		if ls.usesTLS() {
			if err := RequireCapability(mb.node, agentcaps.SealedFiles); err != nil {
				return err
			}
		}
		if ls.usesSASL() {
			if err := RequireCapability(mb.node, agentcaps.SealedConfig); err != nil {
				return err
			}
		}
		if addr, ok := ls.Bind[mb.node.ID]; ok && !slices.Contains(hostAddresses(mb.node), addr) {
			return fmt.Errorf("listeners.bind: the agent of %s does not report the address %s; it reports %s", mb.name, addr,
				strings.Join(cmpOr(hostAddresses(mb.node), []string{"none"}), ", "))
		}
	}
	for node := range ls.Bind {
		if !chosen[node] {
			return fmt.Errorf("listeners.bind: %s is not a host of the cluster", node)
		}
	}
	return nil
}

func cmpOr(a, b []string) []string {
	if len(a) > 0 {
		return a
	}
	return b
}

// hostAddresses are the addresses the agent of a node reports in its host facts.
func hostAddresses(n *store.Node) []string {
	var f struct {
		Addresses []string `json:"addresses"`
	}
	_ = json.Unmarshal(n.HostFacts, &f)
	return f.Addresses
}

// managedDirOf is the managed directory that the agent of a node reports.
func managedDirOf(n *store.Node) (string, error) {
	var st struct {
		Paths *struct {
			ManagedDir string `json:"managedDir"`
		} `json:"paths"`
	}
	if json.Unmarshal(n.Status, &st) != nil || st.Paths == nil || st.Paths.ManagedDir == "" {
		return "", fmt.Errorf("the agent of %s does not report its managed directory yet; wait until it reports its status", n.Name)
	}
	if err := agentcfg.ValidateDir(st.Paths.ManagedDir); err != nil {
		return "", fmt.Errorf("the agent of %s reports a managed directory Brokerium cannot configure: %w", n.Name, err)
	}
	return st.Paths.ManagedDir, nil
}

// certificateNames are the subject alternative names of the certificate of a node: the address
// its listeners advertise, its host name and the addresses of its host; localhost too for Docker
// nodes, which publish a listener there.
func certificateNames(docker bool, n *store.Node, host string) []string {
	names := []string{host}
	if docker {
		names = append(names, "localhost", "127.0.0.1")
	} else {
		names = append(names, n.Hostname)
		names = append(names, hostAddresses(n)...)
	}
	var out []string
	for _, name := range names {
		if name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out
}

// issuer returns the CA that issues the certificates of a cluster; nil for uploaded certificates.
func (m *Manager) issuer(ctx context.Context, sec Security, mat *SecurityMaterial) (*kafkatls.CA, error) {
	switch sec.Certificates {
	case CertificatesCA:
		return kafkatls.ParseCA(mat.CACertPEM, mat.Secrets.CAKeyPEM)
	case CertificatesNodes:
		return nil, nil
	}
	if m.KafkaCA == nil {
		return nil, errors.New("this server has no Kafka CA")
	}
	return m.KafkaCA.CA(ctx)
}

// nodeCertificate returns the certificate of node n with its key: the stored one while it names
// the node and is not due for renewal, else a new one from the CA of the cluster, which replaces
// it and has to be reloaded by a node that runs.
func (m *Manager) nodeCertificate(ctx context.Context, c *store.Cluster, sec Security, mat *SecurityMaterial, n *store.Node,
	names []string) (certPEM, keyPEM string, err error) {
	stored, err := m.Store.GetNodeCertificate(ctx, n.ID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return "", "", err
	}
	if stored != nil && stored.ClusterID != c.ID {
		stored = nil
	}
	if stored != nil {
		certs, err := kafkatls.ParseCerts(stored.CertPEM)
		if err != nil {
			return "", "", fmt.Errorf("the stored certificate of %s: %w", n.Name, err)
		}
		if stored.Uploaded || (kafkatls.Covers(certs[0], names) && time.Now().Before(kafkatls.RenewAt(certs[0].NotBefore, certs[0].NotAfter))) {
			key, err := m.Box.Open(stored.KeySealed)
			if err != nil {
				return "", "", fmt.Errorf("the key of the certificate of %s: %w", n.Name, err)
			}
			return stored.CertPEM, string(key), nil
		}
		names = union(kafkatls.Names(certs[0]), names)
	}
	if sec.Certificates == CertificatesNodes {
		return "", "", fmt.Errorf("upload the certificate and the key of %s", n.Name)
	}
	issued, err := m.issueNodeCertificate(ctx, c, sec, mat, n, names, stored != nil)
	if err != nil {
		return "", "", err
	}
	return issued.CertPEM, issued.KeyPEM, nil
}

// issueNodeCertificate issues and stores a certificate for node n; replaced marks one that a
// running node has to reload.
func (m *Manager) issueNodeCertificate(ctx context.Context, c *store.Cluster, sec Security, mat *SecurityMaterial, n *store.Node,
	names []string, replaced bool) (*kafkatls.Issued, error) {
	ca, err := m.issuer(ctx, sec, mat)
	if err != nil {
		return nil, err
	}
	issued, err := ca.Issue(kafkatls.Request{Subject: kafkatls.NodeSubject(c.Name), Names: names, Lifetime: m.CertLifetime})
	if err != nil {
		return nil, err
	}
	sealed, err := m.Box.Seal([]byte(issued.KeyPEM))
	if err != nil {
		return nil, err
	}
	if err := m.Store.SetNodeCertificate(ctx, &store.NodeCertificate{NodeID: n.ID, ClusterID: c.ID, CertPEM: issued.CertPEM,
		KeySealed: sealed, NotAfter: issued.NotAfter, ReloadPending: replaced}); err != nil {
		return nil, err
	}
	return issued, nil
}

func union(a, b []string) []string {
	out := slices.Clone(a)
	for _, s := range b {
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// nodePrincipals are the principals of the certificates the nodes of a cluster present.
func (m *Manager) nodePrincipals(ctx context.Context, c *store.Cluster, sec Security) ([]string, error) {
	if sec.Certificates != CertificatesNodes {
		return []string{kafkatls.Principal(kafkatls.NodeSubject(c.Name))}, nil
	}
	certs, err := m.Store.ListNodeCertificates(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, nc := range certs {
		parsed, err := kafkatls.ParseCerts(nc.CertPEM)
		if err != nil {
			return nil, err
		}
		p, err := kafkatls.CertificatePrincipal(parsed[0])
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out, nil
}

// tlsFiles are the PEM files of a node in its managed directory: the key with the certificate,
// which is sealed, and the CA certificates.
func tlsFiles(certPEM, keyPEM, caPEM string) []File {
	return []File{
		{Name: path.Join(tlsDir, keystoreFile), Content: []byte(keyPEM + certPEM), Secret: true},
		{Name: path.Join(tlsDir, truststoreFile), Content: []byte(caPEM)},
	}
}

// nodeSecurity returns what node n of cluster c needs for its listeners: the material its
// server.properties refer to and the files of its managed directory. Clusters without TLS and
// SASL listeners need none.
func (m *Manager) nodeSecurity(ctx context.Context, c *store.Cluster, n *store.Node, role, host string) (*renderSecurity, []File, error) {
	s := settingsOf(c)
	docker := c.Provider == store.ProviderDocker
	ls, sec := listenersOf(s, docker), securityOf(s)
	if !ls.usesTLS() && !ls.usesSASL() {
		return nil, nil, nil
	}
	if ls.usesSASL() {
		if err := RequireCapability(n, agentcaps.SealedConfig); err != nil {
			return nil, nil, err
		}
	}
	mat, err := m.LoadSecurity(ctx, c.ID)
	if err != nil {
		return nil, nil, err
	}
	if ls.usesSASL() && (mat.Secrets.AdminPassword == "" || mat.Secrets.BrokerPassword == "") {
		return nil, nil, errors.New("the cluster has no passwords for the users of Brokerium yet; run its operation from the start")
	}
	rs := &renderSecurity{adminPassword: mat.Secrets.AdminPassword, brokerPassword: mat.Secrets.BrokerPassword,
		users: map[string]string{}}
	for _, u := range sec.Users {
		pw, ok := mat.Secrets.Users[u]
		if !ok {
			return nil, nil, fmt.Errorf("the password of the user %s is missing", u)
		}
		rs.users[u] = pw
	}
	if !ls.usesTLS() {
		return rs, nil, nil
	}
	if err := RequireCapability(n, agentcaps.SealedFiles); err != nil {
		return nil, nil, err
	}
	managed, err := managedDirOf(n)
	if err != nil {
		return nil, nil, err
	}
	rs.tlsDir = path.Join(managed, tlsDir)
	certPEM, keyPEM, err := m.nodeCertificate(ctx, c, sec, mat, n, certificateNames(docker, n, host))
	if err != nil {
		return nil, nil, err
	}
	if rs.nodePrincipals, err = m.nodePrincipals(ctx, c, sec); err != nil {
		return nil, nil, err
	}
	if sec.Certificates != CertificatesNodes {
		rs.adminPrincipal = kafkatls.Principal(kafkatls.AdminSubject(c.Name))
	}
	return rs, tlsFiles(certPEM, keyPEM, mat.CACertPEM), nil
}

// register makes the listener Brokerium can authenticate on the connection of a new cluster
// (ADR 0026): it creates the passwords of the users of Brokerium, keeps the CA certificate of the
// cluster, issues the client certificate of Brokerium where it needs one and seals its
// credentials in the connection profile.
func (m *Manager) register(ctx context.Context, c *store.Cluster) error {
	s := settingsOf(c)
	docker := c.Provider == store.ProviderDocker
	return m.registerOn(ctx, c, listenersOf(s, docker), securityOf(s))
}

// registerOn makes the listener that Brokerium can authenticate on best among ls the connection of
// cluster c, as register does, and the controller listener of ls the connection to the controllers.
func (m *Manager) registerOn(ctx context.Context, c *store.Cluster, ls Listeners, sec Security) error {
	s := settingsOf(c)
	canIssue := sec.Certificates != CertificatesNodes
	mat, err := m.LoadSecurity(ctx, c.ID)
	if err != nil {
		return err
	}
	if ls.usesSASL() {
		if mat.Secrets.AdminPassword == "" {
			mat.Secrets.AdminPassword = newPassword()
		}
		if mat.Secrets.BrokerPassword == "" {
			mat.Secrets.BrokerPassword = newPassword()
		}
	}
	var ca *kafkatls.CA
	if ls.usesTLS() {
		if ca, err = m.issuer(ctx, sec, mat); err != nil {
			return err
		}
		if sec.Certificates == CertificatesBrokerium {
			mat.CACertPEM = ca.PEM()
		}
	}
	if err := m.SaveSecurity(ctx, c.ID, mat, "brokerium"); err != nil {
		return err
	}
	reg, ok := ls.registration(canIssue)
	if !ok {
		return errors.New("no client listener that Brokerium can authenticate on")
	}
	profile := store.Security{Protocol: reg.Protocol}
	var secrets store.Secrets
	if reg.sasl() {
		profile.SASLMechanism, profile.Username, secrets.Password = reg.mechanism(), AdminUser, mat.Secrets.AdminPassword
	}
	if ls.usesTLS() {
		profile.TLSCACertPEM = mat.CACertPEM
	}
	if ls.adminCertificate(canIssue) {
		issued, err := ca.Issue(kafkatls.Request{Subject: kafkatls.AdminSubject(c.Name), Client: true, Lifetime: m.CertLifetime})
		if err != nil {
			return err
		}
		secrets.TLSClientCertPEM, secrets.TLSClientKeyPEM = issued.CertPEM, issued.KeyPEM
	}
	sealed, err := m.Box.SealJSON(secrets)
	if err != nil {
		return err
	}
	c.Security, c.SecretsSealed = profile, sealed
	if ctl := ls.Controller; ctl.Protocol != reg.Protocol || (ctl.sasl() && reg.mechanism() != MechanismPlain) {
		cs := &ControllerSecurity{Protocol: ctl.Protocol}
		if ctl.sasl() {
			cs.SASLMechanism = MechanismPlain
		}
		s.ControllerSecurity = cs
		c.Settings["controllerSecurity"] = s.toMap()["controllerSecurity"]
	} else {
		delete(c.Settings, "controllerSecurity")
	}
	return nil
}

// scramCredentials are the SCRAM users that the metadata of a new cluster starts with: Brokerium,
// the users of the cluster for every SCRAM mechanism of the client listeners, and the brokers for
// the mechanism of the inter-broker listener.
func scramCredentials(ls Listeners, sec Security, mat *SecurityMaterial) ([]*agentv1.ScramCredential, error) {
	var out []*agentv1.ScramCredential
	for _, mech := range ls.scramMechanisms() {
		out = append(out, &agentv1.ScramCredential{Mechanism: mech, Name: AdminUser, Password: mat.Secrets.AdminPassword})
		for _, u := range sec.Users {
			pw, ok := mat.Secrets.Users[u]
			if !ok {
				return nil, fmt.Errorf("the password of the user %s is missing", u)
			}
			out = append(out, &agentv1.ScramCredential{Mechanism: mech, Name: u, Password: pw})
		}
	}
	if ib := ls.interBroker(); ib.sasl() && ib.mechanism() != MechanismPlain {
		out = append(out, &agentv1.ScramCredential{Mechanism: ib.mechanism(), Name: BrokerUser, Password: mat.Secrets.BrokerPassword})
	}
	for _, c := range out {
		if c.GetPassword() == "" {
			return nil, fmt.Errorf("the SCRAM user %s has no password yet; run the operation from the start", c.GetName())
		}
	}
	return out, nil
}

// sealedScram seals the SCRAM users of a new cluster for the initial voter of step arguments a.
func (m *Manager) sealedScram(ctx context.Context, c *store.Cluster, a NodeArgs) ([]byte, int, error) {
	s := settingsOf(c)
	ls, sec := listenersOf(s, c.Provider == store.ProviderDocker), securityOf(s)
	mat, err := m.LoadSecurity(ctx, c.ID)
	if err != nil {
		return nil, 0, err
	}
	creds, err := scramCredentials(ls, sec, mat)
	if err != nil {
		return nil, 0, err
	}
	n, err := m.node(ctx, a)
	if err != nil {
		return nil, 0, err
	}
	sealed, err := SealScram(n, creds)
	return sealed, len(creds), err
}

// securityDetails describe the listeners and security of a new cluster in its plan.
func securityDetails(ls Listeners, sec Security) map[string]any {
	reg, _ := ls.registration(sec.Certificates != CertificatesNodes)
	d := map[string]any{"listeners": ls, "registration": describeListener(reg)}
	if ls.usesTLS() {
		d["certificates"] = sec.Certificates
	}
	if len(sec.Users) > 0 {
		d["users"] = sec.Users
	}
	if ls.authenticated() {
		d["allowEveryoneIfNoAcl"] = sec.AllowEveryoneIfNoACL
	}
	return d
}

// describeListener names a listener with its port, protocol and mechanisms.
func describeListener(l Listener) string {
	out := fmt.Sprintf("%s on port %s (%s", l.Name, strconv.Itoa(l.Port), l.Protocol)
	if l.sasl() {
		out += " " + strings.Join(l.Mechanisms, ", ")
	}
	if l.clientAuth() != ClientAuthNone {
		out += ", client certificates " + l.clientAuth()
	}
	return out + ")"
}
