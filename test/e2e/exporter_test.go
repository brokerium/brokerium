// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e && enterprise

package e2e

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/edition"
)

// targetGroup is a group of the HTTP service discovery of GET /metrics/targets.
type targetGroup struct {
	Targets []string          `json:"targets"`
	Labels  map[string]string `json:"labels"`
}

// TestEnterpriseJMXExporter installs the JMX exporter on a Docker cluster with
// install-jmx-exporter (feature monitoring), scrapes it on the nodes, reads the service discovery
// for Prometheus and the selector of the cluster, and removes it again with remove-jmx-exporter.
// It needs BROKERIUM_E2E_HEAVY=1 and BROKERIUM_E2E_METRICS_TOKEN. The agents download the exporter
// below BROKERIUM_KAFKA_MIRROR of the server first, which the enterprise job serves from a cache.
func TestEnterpriseJMXExporter(t *testing.T) {
	heavy(t)
	token := os.Getenv("BROKERIUM_E2E_METRICS_TOKEN")
	if token == "" {
		t.Skip("set BROKERIUM_E2E_METRICS_TOKEN to the BROKERIUM_METRICS_TOKEN of the server")
	}
	c := newClient(t)
	withoutLicense(t, c)
	if status, raw := c.send("PUT", "/api/v1/license", map[string]string{"key": signLicense(t, testSigningKey(t), edition.Monitoring)}); status != http.StatusOK {
		t.Fatalf("adding a key of the test key: %d %s; is the server built with -tags enterprise,licensetest?", status, raw)
	}
	t.Cleanup(func() { c.do("DELETE", "/api/v1/license", nil, nil) })

	var clusters struct {
		Clusters []summary `json:"clusters"`
	}
	c.must(http.StatusOK, "GET", "/api/v1/clusters", nil, &clusters)
	for _, s := range clusters.Clusters {
		if s.Cluster.Name != "alpha" {
			continue
		}
		if status, raw := c.send("POST", "/api/v1/clusters/"+s.Cluster.ID+"/operations", map[string]any{"type": "install-jmx-exporter",
			"params": map[string]any{}}); status < 400 || !strings.Contains(string(raw), "do not run brokerium-agent") {
			t.Errorf("installing the exporter on alpha, whose brokers run no agent: %d %s", status, raw)
		}
	}

	name := uniqueName("e2e-jmx-")
	id := dockerCluster(t, c, name, map[string]any{"controllers": 1, "brokers": 1, "version": labKafkaVersion})
	waitView(t, c, id, 2*time.Minute, "a healthy cluster", healthy)
	controller, broker := name+"-c1", name+"-b101"
	if groups := discover(t, c, token, id); len(groups) != 0 {
		t.Fatalf("the service discovery lists %v before the exporter is installed", groups)
	}

	op := c.run(id, name, "install-jmx-exporter", map[string]any{}, 10*time.Minute)
	var kinds []string
	for _, s := range op.Steps {
		kinds = append(kinds, s.Kind)
	}
	if !slices.Equal(kinds[:3], []string{"node-install-exporter", "node-install-exporter", "monitoring-save-exporter"}) ||
		kinds[len(kinds)-1] != "node-clean-exporter" || countOf(kinds, "node-restart") != 2 {
		t.Errorf("steps of install-jmx-exporter: %v", kinds)
	}
	for node, metric := range map[string]string{broker: "kafka_server_replicamanager_partitioncount",
		controller: "kafka_server_raft_metrics_current_leader"} {
		var body string
		waitFor(t, time.Minute, "the exporter of "+node, func() bool {
			out, err := scrapeExporter(node)
			body = out
			return err == nil
		})
		if !strings.Contains(body, metric) || !strings.Contains(body, "jvm_memory_used_bytes") {
			t.Errorf("the exporter of %s does not export %s and the JVM metrics of exporter 1.x:\n%.2000s", node, metric, body)
		}
	}

	groups := discover(t, c, token, id)
	want := map[string]string{broker + ":9141": "broker", controller + ":9141": "controller"}
	if len(groups) != 2 {
		t.Fatalf("service discovery of the cluster: %+v", groups)
	}
	for _, g := range groups {
		if len(g.Targets) != 1 || want[g.Targets[0]] != g.Labels["brokerium_role"] || g.Labels["brokerium_cluster"] != name ||
			!strings.HasPrefix(g.Targets[0], g.Labels["brokerium_node"]+":") || g.Labels["brokerium_kafka_node_id"] == "" {
			t.Errorf("target group %+v", g)
		}
	}

	var m struct {
		Selector struct {
			Default      string `json:"default"`
			ExporterPort int    `json:"exporterPort"`
			Installed    bool   `json:"installed"`
		} `json:"selector"`
		Exporter struct {
			Installed bool `json:"installed"`
			Port      int  `json:"port"`
			Targets   []struct {
				Address string `json:"address"`
			} `json:"targets"`
		} `json:"exporter"`
	}
	c.must(http.StatusOK, "GET", "/api/v1/clusters/"+id+"/monitoring", nil, &m)
	if !m.Selector.Installed || m.Selector.ExporterPort != 9141 || !strings.Contains(m.Selector.Default, controller+`:9141`) ||
		!strings.Contains(m.Selector.Default, broker+`:9141`) || !m.Exporter.Installed || len(m.Exporter.Targets) != 2 {
		t.Errorf("monitoring of the cluster: %+v", m)
	}

	c.run(id, name, "remove-jmx-exporter", map[string]any{}, 10*time.Minute)
	for _, node := range []string{broker, controller} {
		if out, err := scrapeExporter(node); err == nil {
			t.Errorf("%s still serves the exporter after its removal:\n%.500s", node, out)
		}
	}
	if groups := discover(t, c, token, id); len(groups) != 0 {
		t.Errorf("the service discovery lists %v after the removal", groups)
	}
	var nodes struct {
		Nodes []struct {
			Name   string `json:"name"`
			Status struct {
				Artifacts []struct {
					Kind string `json:"kind"`
				} `json:"artifacts"`
			} `json:"status"`
		} `json:"nodes"`
	}
	c.must(http.StatusOK, "GET", "/api/v1/nodes?clusterId="+id, nil, &nodes)
	for _, n := range nodes.Nodes {
		if len(n.Status.Artifacts) != 0 {
			t.Errorf("%s keeps the artifacts %+v", n.Name, n.Status.Artifacts)
		}
	}
}

// scrapeExporter reads the exporter of a Docker node on its own address.
func scrapeExporter(node string) (string, error) {
	out, err := exec.Command("docker", "exec", node, "wget", "-q", "-T", "5", "-O", "-", "http://"+node+":9141/metrics").CombinedOutput()
	return string(out), err
}

// discover returns the groups of the service discovery for the exporters of a cluster.
func discover(t *testing.T, c *client, token, clusterID string) []targetGroup {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, c.base+"/metrics/targets", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("GET /metrics/targets: %d %s %s", resp.StatusCode, resp.Header.Get("Content-Type"), raw)
	}
	var all, out []targetGroup
	if err := json.Unmarshal(raw, &all); err != nil {
		t.Fatalf("GET /metrics/targets: %v: %s", err, raw)
	}
	for _, g := range all {
		if g.Labels["brokerium_cluster_id"] == clusterID {
			out = append(out, g)
		}
	}
	return out
}

func countOf(list []string, v string) int {
	n := 0
	for _, x := range list {
		if x == v {
			n++
		}
	}
	return n
}
