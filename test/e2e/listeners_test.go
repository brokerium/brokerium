// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e && enterprise

package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/brokerium/brokerium/internal/edition"
)

// securityView is the answer of GET /clusters/{id}/security.
type securityView struct {
	Custom       bool `json:"custom"`
	Registration struct {
		Listener         string   `json:"listener"`
		BootstrapServers []string `json:"bootstrapServers"`
		Protocol         string   `json:"protocol"`
		SASLMechanism    string   `json:"saslMechanism"`
		Username         string   `json:"username"`
	} `json:"registration"`
	CA *struct {
		Subject string `json:"subject"`
	} `json:"ca"`
	Certificates []struct {
		Node     string    `json:"node"`
		NotAfter time.Time `json:"notAfter"`
	} `json:"certificates"`
	Uploaded []string `json:"uploadedUsers"`
}

// servedSerial returns the serial number of the certificate a TLS listener serves, also when the
// listener then refuses the client for want of a client certificate.
func servedSerial(t *testing.T, addr string) string {
	t.Helper()
	var serial string
	cfg := &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12, //nolint:gosec // only reads the certificate
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			if c, err := x509.ParseCertificate(raw[0]); err == nil {
				serial = c.SerialNumber.String()
			}
			return nil
		}}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, cfg)
	if err == nil {
		_ = conn.Close()
	}
	if serial == "" {
		t.Fatalf("%s serves no certificate: %v", addr, err)
	}
	return serial
}

// kafkaClient connects to the published listener of a node with TLS and, given a user, SCRAM.
func kafkaClient(t *testing.T, seeds []string, caPEM, user, password string, tlsOn bool) (*kgo.Client, error) {
	t.Helper()
	opts := []kgo.Opt{kgo.SeedBrokers(seeds...), kgo.DialTimeout(5 * time.Second), kgo.RetryTimeout(10 * time.Second),
		kgo.RequestRetries(1)}
	if tlsOn {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(caPEM)) {
			t.Fatal("the CA certificate of the cluster is no PEM")
		}
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}))
	}
	if user != "" {
		opts = append(opts, kgo.SASL(scram.Auth{User: user, Pass: password}.AsSha512Mechanism()))
	}
	return kgo.NewClient(opts...)
}

// TestEnterpriseSecurity covers the Enterprise feature security (ADR 0026): without a license the
// server refuses listeners of your choice; with one it creates a Docker cluster with a SASL_SSL
// client listener with SCRAM, a TLS inter-broker listener and a TLS controller listener with
// client certificates, moves its own connection to the secure listener, lets a client in with
// TLS and SCRAM, refuses clients without them and renews the certificates of the nodes without a
// restart. Run it against a server built with -tags enterprise,licensetest:
//
//	BROKERIUM_E2E_HEAVY=1 go test -tags e2e,enterprise -run TestEnterpriseSecurity ./test/e2e
func TestEnterpriseSecurity(t *testing.T) {
	c := newClient(t)
	withoutLicense(t, c)
	name := uniqueName("e2e-tls-")
	id := dockerRegistration(t, c, name)
	base := "/api/v1/clusters/" + id

	listeners := map[string]any{
		"clients": []map[string]any{
			{"name": "CLIENT", "port": 9092, "protocol": "SASL_SSL", "mechanisms": []string{"SCRAM-SHA-512"}},
			{"name": "INTERNAL", "port": 9094, "protocol": "SSL", "clientAuth": "required"},
		},
		"interBroker": "INTERNAL",
		"controller":  map[string]any{"port": 9093, "protocol": "SSL", "clientAuth": "required"},
	}
	// Two controllers and a combined node make a quorum whose leader is one of three voters, so
	// that renewals reach controllers that do not lead it and the controller listener of a combined
	// node.
	params := map[string]any{"controllers": 2, "combined": 1, "brokers": 1, "version": labKafkaVersion, "racks": []string{"r1", "r2"},
		"listeners": listeners, "security": map[string]any{"users": []string{"e2e-client"}}}
	if b := os.Getenv("BROKERIUM_E2E_PORT_BASE"); b != "" {
		params["portBase"], _ = strconv.Atoi(b)
	}
	const password = "e2e-client-secret-1"
	upload := map[string]any{"users": []map[string]string{{"name": "e2e-client", "password": password}}}

	refused := func(status int, raw []byte, what string) {
		t.Helper()
		if status != http.StatusForbidden || errorCode(raw) != "license_required" {
			t.Errorf("%s without a license: %d %s, want 403 license_required", what, status, raw)
		}
	}
	status, raw := c.send("PUT", base+"/security/uploads", upload)
	refused(status, raw, "uploading the users")
	status, raw = c.send("GET", base+"/security", nil)
	refused(status, raw, "the security of the cluster")
	status, raw = c.send("POST", base+"/operations", map[string]any{"type": "bootstrap-cluster", "params": params})
	if status != http.StatusForbidden || errorCode(raw) != "license_required" {
		t.Errorf("planning listeners without a license: %d %s, want 403 license_required", status, raw)
	}

	if status, raw := c.send("PUT", "/api/v1/license", map[string]string{"key": signLicense(t, testSigningKey(t), edition.Security)}); status != http.StatusOK {
		t.Fatalf("adding a key of the test key: %d %s; is the server built with -tags enterprise,licensetest?", status, raw)
	}
	t.Cleanup(func() { c.do("DELETE", "/api/v1/license", nil, nil) })
	heavy(t)

	c.must(http.StatusOK, "PUT", base+"/security/uploads", upload, nil)
	status, raw = c.send("POST", base+"/operations", map[string]any{"type": "bootstrap-cluster", "params": map[string]any{
		"controllers": 1, "brokers": 1, "listeners": map[string]any{"clients": listeners["clients"], "interBroker": "INTERNAL",
			"controller": map[string]any{"port": 9093, "protocol": "SASL_SSL", "mechanisms": []string{"SCRAM-SHA-512"}}}}})
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "KAFKA-15513") {
		t.Errorf("SCRAM on the controller listener: %d %s, want 400 naming KAFKA-15513", status, raw)
	}

	c.run(id, name, "bootstrap-cluster", params, 6*time.Minute)
	waitView(t, c, id, 3*time.Minute, "a healthy cluster", healthy)

	var sv securityView
	c.must(http.StatusOK, "GET", base+"/security", nil, &sv)
	if !sv.Custom || sv.Registration.Listener != "CLIENT" || sv.Registration.Protocol != "SASL_SSL" ||
		sv.Registration.SASLMechanism != "SCRAM-SHA-512" || sv.Registration.Username != "brokerium-admin" ||
		len(sv.Registration.BootstrapServers) != 2 {
		t.Fatalf("the connection of Brokerium did not move to the secure listener: %+v", sv.Registration)
	}
	if sv.CA == nil || len(sv.Certificates) != 4 || len(sv.Uploaded) != 1 {
		t.Errorf("CA %+v, %d certificates, uploaded users %v", sv.CA, len(sv.Certificates), sv.Uploaded)
	}
	status, raw = c.send("GET", base+"/security/ca.pem", nil)
	caPEM := string(raw)
	if status != http.StatusOK || !strings.HasPrefix(caPEM, "-----BEGIN CERTIFICATE-----") {
		t.Fatalf("CA certificate: %d %.80s", status, raw)
	}

	// Brokerium administers the cluster as brokerium-admin over the secure listener.
	topic := "e2e-secure"
	c.must(http.StatusCreated, "POST", base+"/topics", map[string]any{"name": topic, "partitions": 2, "replicationFactor": 2}, nil)
	for _, acl := range []map[string]any{
		{"resourceType": "TOPIC", "resourceName": topic, "operation": "ALL"},
		{"resourceType": "GROUP", "resourceName": "e2e-secure-group", "operation": "READ"},
	} {
		acl["patternType"], acl["principal"], acl["host"], acl["permission"] = "LITERAL", "User:e2e-client", "*", "ALLOW"
		c.must(http.StatusCreated, "POST", base+"/acls", acl, nil)
	}

	seeds := sv.Registration.BootstrapServers
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl, err := kafkaClient(t, seeds, caPEM, "e2e-client", password, true)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var produceErr error
	for range 10 {
		if produceErr = cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("over TLS and SCRAM")}).FirstErr(); produceErr == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if produceErr != nil {
		t.Fatalf("producing as e2e-client with TLS and SCRAM: %v", produceErr)
	}

	refusedClients := []struct {
		name           string
		user, password string
		tls            bool
	}{
		{"a client without TLS", "", "", false},
		{"a client with TLS without SASL", "", "", true},
		{"a client with a wrong password", "e2e-client", "wrong-password", true},
	}
	for _, rc := range refusedClients {
		bad, err := kafkaClient(t, seeds, caPEM, rc.user, rc.password, rc.tls)
		if err != nil {
			t.Fatal(err)
		}
		pctx, pcancel := context.WithTimeout(ctx, 15*time.Second)
		err = bad.Ping(pctx)
		pcancel()
		bad.Close()
		if err == nil {
			t.Errorf("%s connected", rc.name)
		} else if errors.Is(err, context.Canceled) {
			t.Errorf("%s: %v", rc.name, err)
		}
	}

	// Renewed certificates are loaded without a restart: the listeners serve new certificates.
	var record struct {
		Cluster struct {
			Settings struct {
				ControllerBootstrapServers []string `json:"controllerBootstrapServers"`
			} `json:"settings"`
		} `json:"cluster"`
	}
	c.must(http.StatusOK, "GET", base, nil, &record)
	listenersOf := append(seeds, record.Cluster.Settings.ControllerBootstrapServers...)
	if len(listenersOf) != 5 {
		t.Fatalf("listeners %v, want 2 brokers and 3 controllers", listenersOf)
	}
	before := map[string]string{}
	for _, addr := range listenersOf {
		before[addr] = servedSerial(t, addr)
	}
	var renewed struct {
		Renewals []struct {
			Node    string `json:"node"`
			Renewed bool   `json:"renewed"`
			Loaded  bool   `json:"loaded"`
			Error   string `json:"error"`
		} `json:"renewals"`
	}
	c.must(http.StatusOK, "POST", base+"/security/renew", nil, &renewed)
	loaded := 0
	for _, r := range renewed.Renewals {
		if r.Error != "" || !r.Renewed || !r.Loaded {
			t.Errorf("renewing %s: %+v", r.Node, r)
		}
		if r.Loaded {
			loaded++
		}
	}
	if loaded < 4 {
		t.Errorf("%d nodes loaded a renewed certificate, want 4: %+v", loaded, renewed.Renewals)
	}
	// The nodes apply the keystore location when they read it from the metadata log.
	for addr, serial := range before {
		deadline := time.Now().Add(30 * time.Second)
		for servedSerial(t, addr) == serial {
			if time.Now().After(deadline) {
				t.Errorf("%s still serves certificate %s 30 seconds after the renewal", addr, serial)
				break
			}
			time.Sleep(time.Second)
		}
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("after the renewal")}).FirstErr(); err != nil {
		t.Errorf("producing after the renewal: %v", err)
	}
}
