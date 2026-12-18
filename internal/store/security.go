// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package store

import (
	"context"
	"time"
)

// GetKafkaCA returns the Kafka CA of the installation (ADR 0026).
func (s *Store) GetKafkaCA(ctx context.Context) (certPEM string, keySealed []byte, err error) {
	err = s.Pool.QueryRow(ctx, `SELECT cert_pem, key_ciphertext FROM kafka_certificate_authority WHERE id=1`).
		Scan(&certPEM, &keySealed)
	return certPEM, keySealed, notFound(err)
}

// SaveKafkaCA stores the Kafka CA of the installation once; a CA stored before stays.
func (s *Store) SaveKafkaCA(ctx context.Context, certPEM string, keySealed []byte) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO kafka_certificate_authority (id, cert_pem, key_ciphertext) VALUES (1,$1,$2)
		ON CONFLICT (id) DO NOTHING`, certPEM, keySealed)
	return err
}

// ClusterSecurity is the security material of a cluster that Brokerium creates: the CA
// certificates its listeners trust and, sealed, the passwords of its SASL users and the key of an
// operator CA.
type ClusterSecurity struct {
	ClusterID     string
	CACertPEM     string
	SecretsSealed []byte
	UpdatedBy     string
	UpdatedAt     time.Time
}

// GetClusterSecurity returns the security material of a cluster, or ErrNotFound.
func (s *Store) GetClusterSecurity(ctx context.Context, clusterID string) (*ClusterSecurity, error) {
	cs := ClusterSecurity{ClusterID: clusterID}
	err := s.Pool.QueryRow(ctx, `SELECT ca_cert_pem, secrets, updated_by, updated_at FROM cluster_security WHERE cluster_id=$1`,
		clusterID).Scan(&cs.CACertPEM, &cs.SecretsSealed, &cs.UpdatedBy, &cs.UpdatedAt)
	if err != nil {
		return nil, notFound(err)
	}
	return &cs, nil
}

// SetClusterSecurity stores the security material of a cluster; ErrNotFound when the cluster does
// not exist.
func (s *Store) SetClusterSecurity(ctx context.Context, cs *ClusterSecurity) error {
	err := s.Pool.QueryRow(ctx, `INSERT INTO cluster_security (cluster_id, ca_cert_pem, secrets, updated_by)
		SELECT id, $2, $3, $4 FROM clusters WHERE id=$1
		ON CONFLICT (cluster_id) DO UPDATE SET ca_cert_pem=EXCLUDED.ca_cert_pem, secrets=EXCLUDED.secrets,
		updated_by=EXCLUDED.updated_by, updated_at=now() RETURNING updated_at`,
		cs.ClusterID, cs.CACertPEM, cs.SecretsSealed, cs.UpdatedBy).Scan(&cs.UpdatedAt)
	return notFound(err)
}

// NodeCertificate is the certificate of the listeners of a node and its sealed key.
type NodeCertificate struct {
	NodeID    string
	ClusterID string
	// CertPEM is the certificate followed by the chain up to the CA.
	CertPEM   string
	KeySealed []byte
	NotAfter  time.Time
	// Uploaded certificates come from the operator; Brokerium renews only the ones it issued.
	Uploaded bool
	// ReloadPending marks a renewed certificate that the node has not loaded yet.
	ReloadPending bool
	UpdatedAt     time.Time
}

const nodeCertificateColumns = `node_id, cluster_id, cert_pem, key_ciphertext, not_after, uploaded, reload_pending, updated_at`

func scanNodeCertificate(row scanner) (*NodeCertificate, error) {
	var c NodeCertificate
	if err := row.Scan(&c.NodeID, &c.ClusterID, &c.CertPEM, &c.KeySealed, &c.NotAfter, &c.Uploaded, &c.ReloadPending,
		&c.UpdatedAt); err != nil {
		return nil, notFound(err)
	}
	return &c, nil
}

// GetNodeCertificate returns the certificate of a node, or ErrNotFound.
func (s *Store) GetNodeCertificate(ctx context.Context, nodeID string) (*NodeCertificate, error) {
	return scanNodeCertificate(s.Pool.QueryRow(ctx, `SELECT `+nodeCertificateColumns+` FROM node_certificates WHERE node_id=$1`,
		nodeID))
}

// ListNodeCertificates returns the certificates of the nodes of a cluster, or of all clusters.
func (s *Store) ListNodeCertificates(ctx context.Context, clusterID string) ([]*NodeCertificate, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+nodeCertificateColumns+` FROM node_certificates
		WHERE ($1 = '' OR cluster_id = $1) ORDER BY cluster_id, node_id`, clusterID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*NodeCertificate
	for rows.Next() {
		c, err := scanNodeCertificate(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// SetNodeCertificate stores the certificate of a node, replacing the one it had; ErrNotFound when
// the node or the cluster does not exist.
func (s *Store) SetNodeCertificate(ctx context.Context, c *NodeCertificate) error {
	err := s.Pool.QueryRow(ctx, `INSERT INTO node_certificates (node_id, cluster_id, cert_pem, key_ciphertext, not_after,
		uploaded, reload_pending)
		SELECT n.id, c.id, $3, $4, $5, $6, $7 FROM nodes n, clusters c WHERE n.id=$1 AND c.id=$2
		ON CONFLICT (node_id) DO UPDATE SET cluster_id=EXCLUDED.cluster_id, cert_pem=EXCLUDED.cert_pem,
		key_ciphertext=EXCLUDED.key_ciphertext, not_after=EXCLUDED.not_after, uploaded=EXCLUDED.uploaded,
		reload_pending=EXCLUDED.reload_pending, updated_at=now() RETURNING updated_at`,
		c.NodeID, c.ClusterID, c.CertPEM, c.KeySealed, c.NotAfter, c.Uploaded, c.ReloadPending).Scan(&c.UpdatedAt)
	return notFound(err)
}

// NodeCertificateLoaded clears the pending reload of the certificate of a node, unless the
// certificate changed again since notAfter was read.
func (s *Store) NodeCertificateLoaded(ctx context.Context, nodeID string, notAfter time.Time) error {
	_, err := s.Pool.Exec(ctx, `UPDATE node_certificates SET reload_pending=false WHERE node_id=$1 AND not_after=$2`,
		nodeID, notAfter)
	return err
}

// DeleteNodeCertificates removes the certificates of a cluster.
func (s *Store) DeleteNodeCertificates(ctx context.Context, clusterID string) error {
	_, err := s.Pool.Exec(ctx, `DELETE FROM node_certificates WHERE cluster_id=$1`, clusterID)
	return err
}
