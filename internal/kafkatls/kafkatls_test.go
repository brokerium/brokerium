// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package kafkatls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"net"
	"slices"
	"strings"
	"testing"
	"time"
)

// testCA creates a CA like the Kafka CA of an installation.
func testCA(t *testing.T, lifetime time.Duration) *CA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: serial(), Subject: pkix.Name{CommonName: "test CA"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(lifetime), KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &CA{Cert: cert, Key: key}
}

func TestIssueNodeCertificate(t *testing.T) {
	t.Parallel()
	ca := testCA(t, CALifetime)
	issued, err := ca.Issue(Request{Subject: NodeSubject("orders"), Names: []string{"kafka-1.example.com", "kafka-1", "10.0.0.7", "2001:db8::7"}})
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair([]byte(issued.CertPEM), []byte(issued.KeyPEM))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(issued.KeyPEM, "-----BEGIN PRIVATE KEY-----") {
		t.Errorf("the key is not PKCS #8 without a password: %.40q", issued.KeyPEM)
	}
	certs, err := ParseCerts(issued.CertPEM)
	if err != nil || len(certs) != 2 || !certs[1].Equal(ca.Cert) {
		t.Fatalf("the certificate PEM holds %d certificates (%v), want the certificate and the CA", len(certs), err)
	}
	leaf := certs[0]
	roots := x509.NewCertPool()
	roots.AddCert(ca.Cert)
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: "kafka-1.example.com", KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
			t.Errorf("usage %v: %v", usage, err)
		}
	}
	if !Covers(leaf, []string{"kafka-1", "10.0.0.7", "2001:db8::7"}) || Covers(leaf, []string{"kafka-2"}) {
		t.Errorf("SANs %v", Names(leaf))
	}
	if want := []string{"kafka-1.example.com", "kafka-1", "10.0.0.7", "2001:db8::7"}; !slices.Equal(Names(leaf), want) {
		t.Errorf("Names = %v, want %v", Names(leaf), want)
	}
	if got := leaf.NotAfter.Sub(time.Now()); got < CertLifetime-time.Minute || got > CertLifetime {
		t.Errorf("lifetime %v, want %v", got, CertLifetime)
	}
	if !issued.NotAfter.Equal(leaf.NotAfter) || pair.Leaf == nil {
		t.Errorf("NotAfter %v, certificate %v", issued.NotAfter, leaf.NotAfter)
	}
	principal, err := CertificatePrincipal(leaf)
	if err != nil || principal != "User:CN=kafka-node,OU=orders,O=Brokerium" || Principal(NodeSubject("orders")) != principal {
		t.Errorf("principal %q (%v), Principal %q", principal, err, Principal(NodeSubject("orders")))
	}
}

func TestIssueClientCertificateAndCAExpiry(t *testing.T) {
	t.Parallel()
	ca := testCA(t, 90*24*time.Hour)
	issued, err := ca.Issue(Request{Subject: AdminSubject("orders"), Client: true})
	if err != nil {
		t.Fatal(err)
	}
	certs, _ := ParseCerts(issued.CertPEM)
	leaf := certs[0]
	if !slices.Equal(leaf.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}) || len(leaf.DNSNames) != 0 {
		t.Errorf("client certificate: usages %v, names %v", leaf.ExtKeyUsage, leaf.DNSNames)
	}
	if !leaf.NotAfter.Equal(ca.Cert.NotAfter.Truncate(time.Second)) && leaf.NotAfter.After(ca.Cert.NotAfter) {
		t.Errorf("the certificate outlives its CA: %v > %v", leaf.NotAfter, ca.Cert.NotAfter)
	}
	if Principal(AdminSubject("orders")) != "User:CN=brokerium-admin,OU=orders,O=Brokerium" {
		t.Errorf("admin principal %q", Principal(AdminSubject("orders")))
	}
}

func TestRenewAt(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name     string
		lifetime time.Duration
		want     time.Time
	}{
		{"a year", CertLifetime, start.Add(CertLifetime - RenewBefore)},
		{"90 days", 90 * 24 * time.Hour, start.Add(60 * 24 * time.Hour)},
		{"30 days", 30 * 24 * time.Hour, start.Add(20 * 24 * time.Hour)},
		{"a day", 24 * time.Hour, start.Add(16 * time.Hour)},
	}
	for _, tt := range tests {
		if got := RenewAt(start, start.Add(tt.lifetime)); !got.Equal(tt.want) {
			t.Errorf("%s: RenewAt = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func pemOf(t *testing.T, typ string, der []byte) string {
	t.Helper()
	return string(pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}))
}

func TestParseCA(t *testing.T) {
	t.Parallel()
	ca := testCA(t, CALifetime)
	certPEM := EncodeCerts([]*x509.Certificate{ca.Cert})
	keyDER, _ := x509.MarshalECPrivateKey(ca.Key.(*ecdsa.PrivateKey))
	sec1 := pemOf(t, "EC PRIVATE KEY", keyDER)
	parsed, err := ParseCA(certPEM, sec1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parsed.Issue(Request{Subject: NodeSubject("c"), Names: []string{"kafka-1"}}); err != nil {
		t.Errorf("issuing from an uploaded CA: %v", err)
	}
	other := testCA(t, CALifetime)
	otherKey, _ := KeyPEM(other.Key)
	leaf, _ := ca.Issue(Request{Subject: NodeSubject("c")})
	refused := map[string][2]string{
		"a key of another CA":  {certPEM, otherKey},
		"no CA certificate":    {leaf.CertPEM, leaf.KeyPEM},
		"no key":               {certPEM, ""},
		"an expiring CA":       {EncodeCerts([]*x509.Certificate{testCA(t, 10*24*time.Hour).Cert}), otherKey},
		"an encrypted key":     {certPEM, "-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIB\n-----END ENCRYPTED PRIVATE KEY-----\n"},
		"text after the chain": {certPEM + "junk", sec1},
	}
	for name, in := range refused {
		if _, err := ParseCA(in[0], in[1]); err == nil {
			t.Errorf("%s: ParseCA accepted it", name)
		}
	}
}

func TestParseNodeCertificate(t *testing.T) {
	t.Parallel()
	ca := testCA(t, CALifetime)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: serial(), Subject: pkix.Name{CommonName: "kafka-1.example.com", Organization: []string{"Example"}},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(200 * 24 * time.Hour), DNSNames: []string{"kafka-1.example.com"},
		IPAddresses: []net.IP{net.ParseIP("10.0.0.7")}, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.Cert, &rsaKey.PublicKey, ca.Key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pemOf(t, "CERTIFICATE", der)
	pkcs1 := pemOf(t, "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(rsaKey))
	trust := []*x509.Certificate{ca.Cert}
	nc, err := ParseNodeCertificate(certPEM, pkcs1, trust)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(nc.KeyPEM, "-----BEGIN PRIVATE KEY-----") {
		t.Errorf("the key is not written as PKCS #8: %.40q", nc.KeyPEM)
	}
	if p, _ := CertificatePrincipal(nc.Leaf); p != "User:CN=kafka-1.example.com,O=Example" {
		t.Errorf("principal %q", p)
	}
	serverOnly := *tmpl
	serverOnly.SerialNumber, serverOnly.ExtKeyUsage = serial(), []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	serverDER, _ := x509.CreateCertificate(rand.Reader, &serverOnly, ca.Cert, &rsaKey.PublicKey, ca.Key)
	other := testCA(t, CALifetime)
	otherKey, _ := KeyPEM(other.Key)
	refused := map[string]struct {
		cert, key string
		trust     []*x509.Certificate
	}{
		"a key of another certificate": {certPEM, otherKey, trust},
		"another CA":                   {certPEM, pkcs1, []*x509.Certificate{other.Cert}},
		"no client authentication":     {pemOf(t, "CERTIFICATE", serverDER), pkcs1, trust},
	}
	for name, r := range refused {
		if _, err := ParseNodeCertificate(r.cert, r.key, r.trust); err == nil {
			t.Errorf("%s: ParseNodeCertificate accepted it", name)
		}
	}
	if _, err := ParseTrust(certPEM); err == nil {
		t.Error("ParseTrust accepted a certificate that is no CA")
	}
}
