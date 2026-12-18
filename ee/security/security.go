// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

// Package security is the Enterprise feature security (ADR 0026): the listeners, ports, bind
// addresses, TLS and SASL of the clusters Brokerium creates. bootstrap-cluster takes the listeners
// and security of a new cluster once the license covers the feature; this package uploads what the
// operator brings for a new cluster (passwords of SASL users, a CA, the certificates of single
// nodes), shows the listeners and certificates of a cluster, offers its CA certificate to clients
// and renews certificates on request.
//
// The listeners themselves are data of both editions: Brokerium renders them, issues certificates
// for new nodes and renews them whatever the license, so that clusters keep them
// (internal/nodes).
package security

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/kafkatls"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

// Service serves the security of the clusters Brokerium creates.
type Service struct {
	Store *store.Store
	Nodes *nodes.Manager
}

// ErrBadUpload is returned for uploads that cannot be used.
var ErrBadUpload = errors.New("invalid upload")

// ErrNotManaged is returned for clusters whose nodes Brokerium does not run.
var ErrNotManaged = errors.New("the nodes of this cluster are not run by Brokerium")

// User is a SASL user with its password.
type User struct {
	Name     string `json:"name"`
	Password string `json:"password"`
}

// PEMPair is a certificate with its key, PEM-encoded.
type PEMPair struct {
	CertificatePEM string `json:"certificatePem"`
	KeyPEM         string `json:"keyPem,omitempty"`
}

// NodeUpload is the certificate and key of an agent node.
type NodeUpload struct {
	Node string `json:"node"`
	PEMPair
}

// Upload is what an operator brings for the listeners of a cluster: the SASL users it is created
// with, a CA with its key that issues the certificates, or the CA certificates that issued the
// certificates of the nodes, and those certificates.
type Upload struct {
	Users            []User       `json:"users,omitempty"`
	CA               *PEMPair     `json:"ca,omitempty"`
	NodeCertificates []NodeUpload `json:"nodeCertificates,omitempty"`
}

// Registration is the connection of Brokerium to a cluster.
type Registration struct {
	Listener         string   `json:"listener"`
	BootstrapServers []string `json:"bootstrapServers"`
	Protocol         string   `json:"protocol"`
	SASLMechanism    string   `json:"saslMechanism,omitempty"`
	Username         string   `json:"username,omitempty"`
}

// CA describes the CA certificate of a cluster.
type CA struct {
	Subject  string    `json:"subject"`
	NotAfter time.Time `json:"notAfter"`
	// Issues tells whether Brokerium issues certificates with this CA.
	Issues bool `json:"issues"`
}

// View is the security of a cluster that Brokerium runs.
type View struct {
	// Custom tells whether the listeners were chosen when the cluster was created.
	Custom       bool                      `json:"custom"`
	Listeners    nodes.Listeners           `json:"listeners"`
	Security     nodes.Security            `json:"security"`
	Registration Registration              `json:"registration"`
	CA           *CA                       `json:"ca"`
	Certificates []nodes.CertificateStatus `json:"certificates"`
	// Uploaded are the names of the users with uploaded passwords.
	Uploaded []string `json:"uploadedUsers"`
	// Pending are the PLAIN users of a running cluster whose uploaded passwords the nodes get with
	// change-listeners.
	Pending []string `json:"pendingUsers"`
}

// managed returns a cluster whose nodes Brokerium runs.
func (s *Service) managed(ctx context.Context, clusterID string) (*store.Cluster, error) {
	c, err := s.Store.GetCluster(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	if c.Provider != store.ProviderDocker && c.Provider != store.ProviderAgent {
		return nil, ErrNotManaged
	}
	return c, nil
}

// View describes the listeners, the connection of Brokerium and the certificates of a cluster.
func (s *Service) View(ctx context.Context, clusterID string) (*View, error) {
	c, err := s.managed(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	ls, sec, custom := nodes.ClusterListeners(c)
	v := &View{Custom: custom, Listeners: ls, Security: sec, Uploaded: []string{}, Pending: []string{},
		Registration: Registration{Listener: nodes.RegistrationListener(c), BootstrapServers: c.BootstrapServers,
			Protocol: c.Security.Protocol, SASLMechanism: c.Security.SASLMechanism, Username: c.Security.Username}}
	if v.Registration.Protocol == "" {
		v.Registration.Protocol = "PLAINTEXT"
	}
	mat, err := s.Nodes.LoadSecurity(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	for name := range mat.Secrets.Users {
		v.Uploaded = append(v.Uploaded, name)
	}
	slices.Sort(v.Uploaded)
	for name := range mat.Secrets.PendingUsers {
		v.Pending = append(v.Pending, name)
	}
	slices.Sort(v.Pending)
	if mat.CACertPEM != "" {
		certs, err := kafkatls.ParseCerts(mat.CACertPEM)
		if err != nil {
			return nil, err
		}
		v.CA = &CA{Subject: certs[0].Subject.String(), NotAfter: certs[0].NotAfter,
			Issues: sec.Certificates == nodes.CertificatesBrokerium || mat.Secrets.CAKeyPEM != ""}
	}
	if v.Certificates, err = s.Nodes.CertificateStatuses(ctx, c.ID); err != nil {
		return nil, err
	}
	return v, nil
}

// CACertificate returns the CA certificates that clients of a cluster trust.
func (s *Service) CACertificate(ctx context.Context, clusterID string) (string, *store.Cluster, error) {
	c, err := s.managed(ctx, clusterID)
	if err != nil {
		return "", nil, err
	}
	mat, err := s.Nodes.LoadSecurity(ctx, c.ID)
	if err != nil {
		return "", nil, err
	}
	if mat.CACertPEM == "" {
		return "", nil, nodes.ErrNoTLS
	}
	return mat.CACertPEM, c, nil
}

// hasKafkaNodes reports whether a cluster has nodes that run Kafka.
func (s *Service) hasKafkaNodes(ctx context.Context, clusterID string) (bool, error) {
	ns, err := s.Store.ListNodes(ctx, clusterID)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(ns, func(n *store.Node) bool { return n.Role != "" }), nil
}

// Upload checks and stores what the operator brings for the listeners of a cluster. Users and the
// CA of a cluster that has no nodes yet are those it is created with. The users of a running
// cluster are its PLAIN users, whose passwords the nodes get with change-listeners, and its CA can
// be uploaded until it has TLS listeners. Certificates of nodes can be replaced later and are
// loaded by the nodes like renewed ones.
func (s *Service) Upload(ctx context.Context, clusterID string, u Upload, actor string) (map[string]any, error) {
	c, err := s.managed(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	running, err := s.hasKafkaNodes(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	if ls, _, _ := nodes.ClusterListeners(c); running && u.CA != nil && ls.HasTLS() {
		return nil, fmt.Errorf("%w: the cluster has TLS listeners, whose certificates keep coming from their CA", ErrBadUpload)
	}
	mat, err := s.Nodes.LoadSecurity(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	summary := map[string]any{}
	if len(u.Users) > 0 {
		users, err := checkUsers(u.Users)
		if err != nil {
			return nil, err
		}
		names := make([]string, 0, len(u.Users))
		for _, user := range u.Users {
			names = append(names, user.Name)
		}
		if running {
			if mat.Secrets.PendingUsers == nil {
				mat.Secrets.PendingUsers = map[string]string{}
			}
			maps.Copy(mat.Secrets.PendingUsers, users)
			summary["pendingUsers"] = names
		} else {
			mat.Secrets.Users = users
			summary["users"] = names
		}
	}
	if u.CA != nil {
		subject, err := setCA(mat, *u.CA)
		if err != nil {
			return nil, err
		}
		summary["ca"] = subject
	}
	var certs []*kafkatls.NodeCertificate
	if len(u.NodeCertificates) > 0 {
		if c.Provider != store.ProviderAgent {
			return nil, fmt.Errorf("%w: certificates of single nodes are for agent clusters", ErrBadUpload)
		}
		if mat.CACertPEM == "" {
			return nil, fmt.Errorf("%w: upload the CA certificates that issued the certificates of the nodes first", ErrBadUpload)
		}
		trust, err := kafkatls.ParseCerts(mat.CACertPEM)
		if err != nil {
			return nil, err
		}
		var names []string
		for i, nu := range u.NodeCertificates {
			n, err := s.Store.GetNode(ctx, nu.Node)
			if err != nil {
				return nil, fmt.Errorf("%w: nodeCertificates[%d]: node %s: %w", ErrBadUpload, i, nu.Node, err)
			}
			if n.ClusterID != nil && *n.ClusterID != c.ID {
				return nil, fmt.Errorf("%w: nodeCertificates[%d]: %s belongs to another cluster", ErrBadUpload, i, n.Name)
			}
			nc, err := kafkatls.ParseNodeCertificate(nu.CertificatePEM, nu.KeyPEM, trust)
			if err != nil {
				return nil, fmt.Errorf("%w: nodeCertificates[%d] (%s): %w", ErrBadUpload, i, n.Name, err)
			}
			certs = append(certs, nc)
			names = append(names, n.Name)
		}
		summary["nodeCertificates"] = names
	}
	if len(u.Users) > 0 || u.CA != nil {
		if err := s.Nodes.SaveSecurity(ctx, c.ID, mat, actor); err != nil {
			return nil, err
		}
	}
	for i, nc := range certs {
		if err := s.Nodes.UploadNodeCertificate(ctx, c.ID, u.NodeCertificates[i].Node, nc, running); err != nil {
			return nil, err
		}
	}
	return summary, nil
}

// checkUsers checks the SASL users of an upload.
func checkUsers(users []User) (map[string]string, error) {
	out := map[string]string{}
	for i, u := range users {
		if err := agentcfg.ValidateUser(u.Name); err != nil {
			return nil, fmt.Errorf("%w: users[%d]: %w", ErrBadUpload, i, err)
		}
		if _, dup := out[u.Name]; dup {
			return nil, fmt.Errorf("%w: users[%d]: %s is listed twice", ErrBadUpload, i, u.Name)
		}
		if strings.HasPrefix(u.Name, "brokerium-") {
			return nil, fmt.Errorf("%w: users[%d]: names starting with brokerium- belong to Brokerium", ErrBadUpload, i)
		}
		if err := agentcfg.ValidatePassword(u.Password); err != nil {
			return nil, fmt.Errorf("%w: users[%d] (%s): %w", ErrBadUpload, i, u.Name, err)
		}
		out[u.Name] = u.Password
	}
	return out, nil
}

// setCA puts the CA of an upload into the material: with a key the CA that issues the
// certificates, without one the CA certificates that issued the uploaded certificates of the
// nodes. It returns the subject of the CA.
func setCA(mat *nodes.SecurityMaterial, p PEMPair) (string, error) {
	var cert *x509.Certificate
	if p.KeyPEM != "" {
		ca, err := kafkatls.ParseCA(p.CertificatePEM, p.KeyPEM)
		if err != nil {
			return "", fmt.Errorf("%w: ca: %w", ErrBadUpload, err)
		}
		mat.CACertPEM, cert = ca.PEM(), ca.Cert
		if mat.Secrets.CAKeyPEM, err = kafkatls.KeyPEM(ca.Key); err != nil {
			return "", err
		}
	} else {
		trust, err := kafkatls.ParseTrust(p.CertificatePEM)
		if err != nil {
			return "", fmt.Errorf("%w: ca: %w", ErrBadUpload, err)
		}
		mat.CACertPEM, mat.Secrets.CAKeyPEM, cert = kafkatls.EncodeCerts(trust), "", trust[0]
	}
	return cert.Subject.String(), nil
}

// Renew renews the certificates of a cluster now and makes its nodes load them.
func (s *Service) Renew(ctx context.Context, clusterID, actor string) ([]nodes.Renewal, error) {
	c, err := s.managed(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	return s.Nodes.RenewClusterCertificates(ctx, c.ID, true, actor)
}
