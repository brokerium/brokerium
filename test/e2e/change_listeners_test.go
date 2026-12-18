// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e && enterprise

package e2e

import (
	"context"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/brokerium/brokerium/internal/edition"
)

// TestEnterpriseChangeListeners covers change-listeners (ADR 0026): it creates a PLAINTEXT Docker
// cluster with a controller and two brokers, moves it in phases to SASL_SSL with SCRAM for clients
// and TLS with client certificates between the brokers, and checks that a client gets in on the
// new listener, that the old one is gone and that the connection of Brokerium moved. Run it
// against a server built with -tags enterprise,licensetest:
//
//	BROKERIUM_E2E_HEAVY=1 go test -tags e2e,enterprise -run TestEnterpriseChangeListeners ./test/e2e
func TestEnterpriseChangeListeners(t *testing.T) {
	c := newClient(t)
	withoutLicense(t, c)
	name := uniqueName("e2e-move-")
	id := dockerRegistration(t, c, name)
	base := "/api/v1/clusters/" + id
	target := map[string]any{"listeners": map[string]any{
		"clients": []map[string]any{
			{"name": "CLIENT", "port": 9094, "protocol": "SASL_SSL", "mechanisms": []string{"SCRAM-SHA-512"}},
			{"name": "BROKERS", "port": 9095, "protocol": "SSL", "clientAuth": "required"},
		},
		"interBroker": "BROKERS",
		"controller":  map[string]any{"port": 9093, "protocol": "PLAINTEXT"},
	}}
	status, raw := c.send("POST", base+"/operations", map[string]any{"type": "change-listeners", "params": target})
	if status != http.StatusForbidden || errorCode(raw) != "license_required" {
		t.Errorf("change-listeners without a license: %d %s, want 403 license_required", status, raw)
	}
	if status, raw := c.send("PUT", "/api/v1/license", map[string]string{"key": signLicense(t, testSigningKey(t), edition.Security)}); status != http.StatusOK {
		t.Fatalf("adding a key of the test key: %d %s; is the server built with -tags enterprise,licensetest?", status, raw)
	}
	t.Cleanup(func() { c.do("DELETE", "/api/v1/license", nil, nil) })
	heavy(t)

	params := map[string]any{"controllers": 1, "brokers": 2, "version": labKafkaVersion}
	if b := os.Getenv("BROKERIUM_E2E_PORT_BASE"); b != "" {
		params["portBase"], _ = strconv.Atoi(b)
	}
	c.run(id, name, "bootstrap-cluster", params, 6*time.Minute)
	waitView(t, c, id, 3*time.Minute, "a healthy cluster", healthy)

	// The client of the new listener exists before the change: SCRAM users stay in the Security tab.
	const topic, user, password = "e2e-moving", "e2e-mover", "e2e-mover-secret-1"
	c.must(http.StatusCreated, "POST", base+"/topics", map[string]any{"name": topic, "partitions": 2, "replicationFactor": 2}, nil)
	c.must(http.StatusCreated, "POST", base+"/scram-users", map[string]any{"user": user, "mechanism": "SCRAM-SHA-512", "password": password}, nil)
	for _, acl := range []map[string]any{
		{"resourceType": "TOPIC", "resourceName": topic, "operation": "ALL"},
		{"resourceType": "GROUP", "resourceName": "e2e-moving-group", "operation": "READ"},
	} {
		acl["patternType"], acl["principal"], acl["host"], acl["permission"] = "LITERAL", "User:"+user, "*", "ALLOW"
		c.must(http.StatusCreated, "POST", base+"/acls", acl, nil)
	}

	moved := map[string]any{"listeners": map[string]any{"clients": target["listeners"].(map[string]any)["clients"],
		"interBroker": "BROKERS", "controller": map[string]any{"name": "CONTROLLER_TLS", "port": 9096, "protocol": "SSL", "clientAuth": "required"}}}
	status, raw = c.send("POST", base+"/operations", map[string]any{"type": "change-listeners", "params": moved})
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "publish the controller listener") {
		t.Errorf("moving the controller listener of a Docker cluster: %d %s, want 400", status, raw)
	}

	op := c.plan(id, "change-listeners", target)
	if !strings.Contains(op.Summary, "add, switch, register, remove") {
		t.Errorf("summary %q, want the phases add, switch, register and remove", op.Summary)
	}
	if !slices.ContainsFunc(op.Plan.Warnings, func(w string) bool { return strings.Contains(w, "clients outside Brokerium move") }) {
		t.Errorf("warnings %v do not tell clients to move", op.Plan.Warnings)
	}
	t.Logf("change-listeners: %s", op.Summary)
	c.must(http.StatusOK, "POST", "/api/v1/operations/"+op.ID+"/confirm", map[string]string{}, &op)
	started := time.Now()
	c.wait(op.ID, 15*time.Minute)
	t.Logf("change-listeners took %s", time.Since(started).Round(time.Second))
	waitView(t, c, id, 3*time.Minute, "a healthy cluster", healthy)

	var sv struct {
		securityView
		Listeners struct {
			Clients []struct {
				Name string `json:"name"`
			} `json:"clients"`
			InterBroker string `json:"interBroker"`
			Transition  any    `json:"transition"`
		} `json:"listeners"`
	}
	c.must(http.StatusOK, "GET", base+"/security", nil, &sv)
	if sv.Registration.Listener != "CLIENT" || sv.Registration.Protocol != "SASL_SSL" || sv.Registration.SASLMechanism != "SCRAM-SHA-512" ||
		sv.Registration.Username != "brokerium-admin" || len(sv.Registration.BootstrapServers) != 2 {
		t.Fatalf("the connection of Brokerium did not move to CLIENT: %+v", sv.Registration)
	}
	if len(sv.Listeners.Clients) != 2 || sv.Listeners.InterBroker != "BROKERS" || sv.Listeners.Transition != nil {
		t.Errorf("listeners after the change: %+v", sv.Listeners)
	}
	status, raw = c.send("GET", base+"/security/ca.pem", nil)
	caPEM := string(raw)
	if status != http.StatusOK {
		t.Fatalf("CA certificate: %d %.80s", status, raw)
	}

	// Brokerium administers the cluster over the new connection.
	c.must(http.StatusCreated, "POST", base+"/topics", map[string]any{"name": "e2e-moved", "partitions": 1, "replicationFactor": 2}, nil)
	for _, b := range []int{101, 102} {
		var cfg struct {
			Configs []struct {
				Name  string `json:"name"`
				Value string `json:"value"`
			} `json:"configs"`
		}
		c.must(http.StatusOK, "GET", base+"/brokers/"+strconv.Itoa(b)+"/configs", nil, &cfg)
		for _, e := range cfg.Configs {
			if e.Name == "listeners" && (strings.Contains(e.Value, "INTERNAL") || !strings.Contains(e.Value, "CLIENT://")) {
				t.Errorf("broker %d listens on %s; INTERNAL should be gone", b, e.Value)
			}
			if e.Name == "inter.broker.listener.name" && e.Value != "BROKERS" {
				t.Errorf("broker %d: inter.broker.listener.name %s", b, e.Value)
			}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	seeds := sv.Registration.BootstrapServers
	cl, err := kafkaClient(t, seeds, caPEM, user, password, true)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var produceErr error
	for range 10 {
		if produceErr = cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("on the new listener")}).FirstErr(); produceErr == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if produceErr != nil {
		t.Fatalf("producing as %s with TLS and SCRAM after the change: %v", user, produceErr)
	}
	old, err := kafkaClient(t, seeds, "", "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	pctx, pcancel := context.WithTimeout(ctx, 15*time.Second)
	defer pcancel()
	if err := old.Ping(pctx); err == nil {
		t.Error("a PLAINTEXT client still connects after the change")
	}
	old.Close()
}
