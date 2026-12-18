// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package security

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/kafkatls"
	"github.com/brokerium/brokerium/internal/nodes"
)

func TestCheckUsers(t *testing.T) {
	t.Parallel()
	users, err := checkUsers([]User{{Name: "alice", Password: "alice-secret"}, {Name: "svc.orders", Password: "s3cr3t;pass"}})
	if err != nil || len(users) != 2 || users["alice"] != "alice-secret" {
		t.Fatalf("checkUsers = %v, %v", users, err)
	}
	refused := map[string][]User{
		"a user of Brokerium":    {{Name: "brokerium-admin", Password: "long-enough"}},
		"a name with a space":    {{Name: "al ice", Password: "long-enough"}},
		"a short password":       {{Name: "alice", Password: "short"}},
		"a quote in a password":  {{Name: "alice", Password: `long"enough`}},
		"a user listed twice":    {{Name: "alice", Password: "long-enough"}, {Name: "alice", Password: "other-pass"}},
		"a comma in a password":  {{Name: "alice", Password: "long,enough"}},
		"a backslash in a name":  {{Name: `al\ice`, Password: "long-enough"}},
		"no name":                {{Password: "long-enough"}},
		"a password with spaces": {{Name: "alice", Password: "long enough"}},
	}
	for name, us := range refused {
		if _, err := checkUsers(us); !errors.Is(err, ErrBadUpload) {
			t.Errorf("%s: %v, want ErrBadUpload", name, err)
		}
	}
}

func testCA(t *testing.T) (certPEM, keyPEM string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(7), Subject: pkix.Name{CommonName: "Example Kafka CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(365 * 24 * time.Hour), KeyUsage: x509.KeyUsageCertSign,
		BasicConstraintsValid: true, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyText, err := kafkatls.KeyPEM(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), keyText
}

func TestSetCA(t *testing.T) {
	t.Parallel()
	certPEM, keyPEM := testCA(t)
	mat := &nodes.SecurityMaterial{}
	subject, err := setCA(mat, PEMPair{CertificatePEM: certPEM, KeyPEM: keyPEM})
	if err != nil || subject != "CN=Example Kafka CA" || mat.CACertPEM != certPEM || mat.Secrets.CAKeyPEM == "" {
		t.Fatalf("a CA with its key: %q, %v, material %+v", subject, err, mat)
	}
	if _, err := setCA(mat, PEMPair{CertificatePEM: certPEM}); err != nil || mat.Secrets.CAKeyPEM != "" {
		t.Errorf("CA certificates without a key keep a key: %v", err)
	}
	other, otherKey := testCA(t)
	if _, err := setCA(mat, PEMPair{CertificatePEM: certPEM, KeyPEM: otherKey}); !errors.Is(err, ErrBadUpload) ||
		!strings.Contains(err.Error(), "does not belong") {
		t.Errorf("a key of another CA: %v", err)
	}
	if _, err := setCA(mat, PEMPair{CertificatePEM: other[:40]}); !errors.Is(err, ErrBadUpload) {
		t.Errorf("a damaged certificate: %v", err)
	}
}
