// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package kafkatls issues the certificates of the Kafka listeners of the clusters Brokerium
// creates (ADR 0026): from the Kafka CA of the installation, which is apart from the agent CA
// (ADR 0009), or from a CA the operator uploads, and checks certificates and keys the operator
// uploads for single nodes. Certificates and keys are PEM files that Kafka reads with
// ssl.keystore.type=PEM; keys are PKCS #8 without a password.
package kafkatls

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/brokerium/brokerium/internal/secrets"
	"github.com/brokerium/brokerium/internal/store"
)

// Lifetimes of the certificates Brokerium issues.
const (
	CALifetime   = 10 * 365 * 24 * time.Hour
	CertLifetime = 365 * 24 * time.Hour
	// RenewBefore is how long before their expiry certificates are renewed.
	RenewBefore = 30 * 24 * time.Hour
)

// CA issues certificates for Kafka listeners.
type CA struct {
	Cert *x509.Certificate
	Key  crypto.Signer
	// Chain are the certificates above Cert that clients may need, for operator CAs that are
	// intermediates.
	Chain []*x509.Certificate
}

// Store keeps the Kafka CA of the installation, which is created when a cluster needs it first.
type Store struct {
	DB  *store.Store
	Box *secrets.Box

	mu sync.Mutex
	ca *CA
}

// CA returns the Kafka CA of the installation, creating it once.
func (s *Store) CA(ctx context.Context) (*CA, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ca != nil {
		return s.ca, nil
	}
	ca, err := s.load(ctx)
	if errors.Is(err, store.ErrNotFound) {
		if err := s.create(ctx); err != nil {
			return nil, err
		}
		// Another server may have stored a CA concurrently; the first one stays.
		ca, err = s.load(ctx)
	}
	if err != nil {
		return nil, fmt.Errorf("the Kafka CA: %w", err)
	}
	s.ca = ca
	return ca, nil
}

func (s *Store) load(ctx context.Context) (*CA, error) {
	certPEM, sealed, err := s.DB.GetKafkaCA(ctx)
	if err != nil {
		return nil, err
	}
	keyDER, err := s.Box.Open(sealed)
	if err != nil {
		return nil, fmt.Errorf("decrypting the key: %w", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return ParseCA(certPEM, string(keyPEM))
}

func (s *Store) create(ctx context.Context) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial(),
		Subject:               pkix.Name{CommonName: "Brokerium Kafka CA", Organization: []string{"Brokerium"}},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(CALifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	sealed, err := s.Box.Seal(keyDER)
	if err != nil {
		return err
	}
	return s.DB.SaveKafkaCA(ctx, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), sealed)
}

// PEM returns the certificate of the CA and its chain, the trust anchors of clients.
func (ca *CA) PEM() string {
	return EncodeCerts(append([]*x509.Certificate{ca.Cert}, ca.Chain...))
}

// Request asks for a certificate.
type Request struct {
	Subject pkix.Name
	// Names are DNS names and IP addresses for the subject alternative names.
	Names []string
	// Client certificates authenticate clients only; the others serve listeners and authenticate
	// the node to the other nodes.
	Client   bool
	Lifetime time.Duration
}

// Issued is a certificate with its key, as Kafka reads them.
type Issued struct {
	// CertPEM is the certificate followed by the chain up to the CA.
	CertPEM  string
	KeyPEM   string
	NotAfter time.Time
}

// Issue signs a certificate with a new ECDSA P-256 key.
func (ca *CA) Issue(r Request) (*Issued, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	lifetime := r.Lifetime
	if lifetime <= 0 {
		lifetime = CertLifetime
	}
	now := time.Now()
	notAfter := now.Add(lifetime).Truncate(time.Second)
	if notAfter.After(ca.Cert.NotAfter) {
		notAfter = ca.Cert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial(),
		Subject:      r.Subject,
		NotBefore:    now.Add(-min(time.Hour, lifetime/10)),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if r.Client {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	for _, n := range r.Names {
		if ip := net.ParseIP(n); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else if n != "" {
			tmpl.DNSNames = append(tmpl.DNSNames, n)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.Cert, &key.PublicKey, ca.Key)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &Issued{
		CertPEM:  EncodeCerts(append([]*x509.Certificate{leaf, ca.Cert}, ca.Chain...)),
		KeyPEM:   string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})),
		NotAfter: leaf.NotAfter,
	}, nil
}

// Subjects of the certificates Brokerium issues for a cluster. The organizational unit is the
// cluster, so that the nodes of one cluster are no super users of another one with the same CA.
func NodeSubject(cluster string) pkix.Name {
	return pkix.Name{Organization: []string{"Brokerium"}, OrganizationalUnit: []string{cluster}, CommonName: "kafka-node"}
}

// AdminSubject is the subject of the client certificate of Brokerium for a cluster.
func AdminSubject(cluster string) pkix.Name {
	return pkix.Name{Organization: []string{"Brokerium"}, OrganizationalUnit: []string{cluster}, CommonName: "brokerium-admin"}
}

// Principal is the Kafka principal of a certificate subject with the default
// ssl.principal.mapping.rules: User: and the distinguished name in RFC 2253 form.
func Principal(subject pkix.Name) string {
	return "User:" + subject.ToRDNSequence().String()
}

// CertificatePrincipal is the Kafka principal of a certificate, from its subject as encoded.
func CertificatePrincipal(c *x509.Certificate) (string, error) {
	var rdns pkix.RDNSequence
	if _, err := asn1.Unmarshal(c.RawSubject, &rdns); err != nil {
		return "", fmt.Errorf("the subject of the certificate: %w", err)
	}
	for _, rdn := range rdns {
		for _, atv := range rdn {
			if !slices.ContainsFunc(principalAttributes, atv.Type.Equal) {
				return "", fmt.Errorf("the subject %s has the attribute %s; Brokerium names principals of subjects with CN, OU, O, L, ST and C only",
					rdns, atv.Type)
			}
		}
	}
	return "User:" + rdns.String(), nil
}

// principalAttributes are the attributes whose names Go and Java write alike in RFC 2253 form.
var principalAttributes = []asn1.ObjectIdentifier{
	{2, 5, 4, 3}, {2, 5, 4, 11}, {2, 5, 4, 10}, {2, 5, 4, 7}, {2, 5, 4, 8}, {2, 5, 4, 6},
}

// RenewAt is when a certificate is renewed: RenewBefore its expiry, or after two thirds of a
// shorter lifetime.
func RenewAt(notBefore, notAfter time.Time) time.Time {
	return notAfter.Add(-min(RenewBefore, notAfter.Sub(notBefore)/3))
}

// EncodeCerts writes certificates as PEM.
func EncodeCerts(certs []*x509.Certificate) string {
	var b bytes.Buffer
	for _, c := range certs {
		_ = pem.Encode(&b, &pem.Block{Type: "CERTIFICATE", Bytes: c.Raw})
	}
	return b.String()
}

// ParseCerts reads the certificates of a PEM text; other blocks are refused.
func ParseCerts(text string) ([]*x509.Certificate, error) {
	var out []*x509.Certificate
	rest := []byte(text)
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("a %s block where certificates are expected", block.Type)
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	if len(out) == 0 {
		return nil, errors.New("no PEM certificate")
	}
	if strings.TrimSpace(string(rest)) != "" {
		return nil, errors.New("text after the last PEM certificate")
	}
	return out, nil
}

// ParseKey reads a private key without a password in PKCS #8, PKCS #1 or SEC 1 form.
func ParseKey(text string) (crypto.Signer, error) {
	block, rest := pem.Decode([]byte(text))
	if block == nil || strings.TrimSpace(string(rest)) != "" {
		return nil, errors.New("not one PEM private key")
	}
	if block.Type == "ENCRYPTED PRIVATE KEY" || block.Headers["Proc-Type"] != "" {
		return nil, errors.New("the private key is encrypted; upload it without a password")
	}
	var (
		key any
		err error
	)
	switch block.Type {
	case "PRIVATE KEY":
		key, err = x509.ParsePKCS8PrivateKey(block.Bytes)
	case "RSA PRIVATE KEY":
		key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	case "EC PRIVATE KEY":
		key, err = x509.ParseECPrivateKey(block.Bytes)
	default:
		return nil, fmt.Errorf("a %s block where a private key is expected", block.Type)
	}
	if err != nil {
		return nil, fmt.Errorf("the private key: %w", err)
	}
	signer, ok := key.(crypto.Signer)
	if !ok {
		return nil, errors.New("the private key cannot sign")
	}
	return signer, nil
}

// KeyPEM writes a key in the PKCS #8 form that Kafka reads.
func KeyPEM(key crypto.Signer) (string, error) {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return "", err
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})), nil
}

// matches reports whether key belongs to the certificate.
func matches(key crypto.Signer, c *x509.Certificate) bool {
	pub, ok := key.Public().(interface{ Equal(crypto.PublicKey) bool })
	return ok && pub.Equal(c.PublicKey)
}

// ParseCA reads the certificate and key of a CA, as an operator uploads them: the CA certificate
// first, optionally followed by the certificates above it.
func ParseCA(certPEM, keyPEM string) (*CA, error) {
	certs, err := ParseCerts(certPEM)
	if err != nil {
		return nil, fmt.Errorf("the CA certificate: %w", err)
	}
	ca := certs[0]
	if err := checkCA(ca); err != nil {
		return nil, err
	}
	key, err := ParseKey(keyPEM)
	if err != nil {
		return nil, fmt.Errorf("the CA key: %w", err)
	}
	if !matches(key, ca) {
		return nil, errors.New("the CA key does not belong to the CA certificate")
	}
	return &CA{Cert: ca, Key: key, Chain: certs[1:]}, nil
}

// checkCA refuses certificates that cannot sign certificates now.
func checkCA(c *x509.Certificate) error {
	switch {
	case !c.IsCA || !c.BasicConstraintsValid:
		return fmt.Errorf("%s is not a CA certificate", c.Subject)
	case c.KeyUsage != 0 && c.KeyUsage&x509.KeyUsageCertSign == 0:
		return fmt.Errorf("%s may not sign certificates (key usage)", c.Subject)
	case time.Now().After(c.NotAfter):
		return fmt.Errorf("%s expired on %s", c.Subject, c.NotAfter.UTC().Format(time.DateOnly))
	case time.Until(c.NotAfter) < RenewBefore:
		return fmt.Errorf("%s expires on %s, in less than 30 days", c.Subject, c.NotAfter.UTC().Format(time.DateOnly))
	}
	return nil
}

// ParseTrust reads the CA certificates that the listeners trust when the operator uploads the
// certificates of the nodes.
func ParseTrust(certPEM string) ([]*x509.Certificate, error) {
	certs, err := ParseCerts(certPEM)
	if err != nil {
		return nil, fmt.Errorf("the CA certificates: %w", err)
	}
	for _, c := range certs {
		if !c.IsCA || !c.BasicConstraintsValid {
			return nil, fmt.Errorf("%s is not a CA certificate", c.Subject)
		}
	}
	return certs, nil
}

// NodeCertificate is a certificate and key that the operator uploads for a node.
type NodeCertificate struct {
	Leaf    *x509.Certificate
	CertPEM string
	KeyPEM  string
}

// ParseNodeCertificate checks the certificate and key of a node against the CA certificates the
// listeners trust: the key belongs to the certificate, which chains to one of them, serves TLS
// and authenticates clients, and is valid for more than 30 days. The certificate PEM may carry
// the intermediate certificates after the certificate of the node.
func ParseNodeCertificate(certPEM, keyPEM string, trust []*x509.Certificate) (*NodeCertificate, error) {
	certs, err := ParseCerts(certPEM)
	if err != nil {
		return nil, fmt.Errorf("the certificate: %w", err)
	}
	leaf := certs[0]
	key, err := ParseKey(keyPEM)
	if err != nil {
		return nil, err
	}
	if !matches(key, leaf) {
		return nil, errors.New("the key does not belong to the certificate")
	}
	roots, inter := x509.NewCertPool(), x509.NewCertPool()
	for _, c := range trust {
		roots.AddCert(c)
	}
	for _, c := range certs[1:] {
		inter.AddCert(c)
	}
	// Nodes serve their listeners and authenticate to the other nodes with the same certificate.
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
			return nil, fmt.Errorf("the certificate %s: %w", leaf.Subject, err)
		}
	}
	if time.Until(leaf.NotAfter) < RenewBefore {
		return nil, fmt.Errorf("the certificate %s expires on %s, in less than 30 days", leaf.Subject,
			leaf.NotAfter.UTC().Format(time.DateOnly))
	}
	if _, err := CertificatePrincipal(leaf); err != nil {
		return nil, err
	}
	normalized, err := KeyPEM(key)
	if err != nil {
		return nil, err
	}
	return &NodeCertificate{Leaf: leaf, CertPEM: EncodeCerts(certs), KeyPEM: normalized}, nil
}

// Covers reports whether a certificate names all of names in its subject alternative names.
func Covers(c *x509.Certificate, names []string) bool {
	for _, n := range names {
		if ip := net.ParseIP(n); ip != nil {
			if !slices.ContainsFunc(c.IPAddresses, ip.Equal) {
				return false
			}
		} else if n != "" && !slices.Contains(c.DNSNames, n) {
			return false
		}
	}
	return true
}

// Names lists the subject alternative names of a certificate.
func Names(c *x509.Certificate) []string {
	out := slices.Clone(c.DNSNames)
	for _, ip := range c.IPAddresses {
		out = append(out, ip.String())
	}
	return out
}

func serial() *big.Int {
	n, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	return n
}
