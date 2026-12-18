// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e && enterprise

package e2e

import (
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/kafkacompat"
)

type upgradeHints struct {
	Hints []struct {
		Kind    string   `json:"kind"`
		Version string   `json:"version"`
		Why     []string `json:"why"`
		Blocked bool     `json:"blocked"`
		Todo    []string `json:"todo"`
	} `json:"hints"`
	Note string `json:"note"`
}

// TestEnterpriseUpgradeHints covers the upgrade hints of Brokerium Enterprise: the server refuses
// them without a license that covers node-takeover; for the KRaft lab cluster alpha they propose
// newer releases in order, each with its reasons, up to Kafka 4.x; for the ZooKeeper-based delta
// they say that its hints come with the feature zookeeper. Run it against a server built with
// -tags enterprise,licensetest:
//
//	go test -tags e2e,enterprise -run TestEnterpriseUpgradeHints ./test/e2e
func TestEnterpriseUpgradeHints(t *testing.T) {
	c := newClient(t)
	withoutLicense(t, c)
	alpha := c.clusterID("alpha")
	path := "/api/v1/clusters/" + alpha + "/upgrade-hints"
	if status, raw := c.send("GET", path, nil); status != http.StatusForbidden || errorCode(raw) != "license_required" {
		t.Errorf("without a license: GET %s = %d %s, want 403 license_required", path, status, raw)
	}
	key := signLicense(t, testSigningKey(t), edition.NodeTakeover)
	if status, raw := c.send("PUT", "/api/v1/license", map[string]string{"key": key}); status != http.StatusOK {
		t.Fatalf("adding a key of the test key: %d %s; is the server built with -tags enterprise,licensetest?", status, raw)
	}
	t.Cleanup(func() { c.do("DELETE", "/api/v1/license", nil, nil) })

	var targets upgradeTargets
	c.must(http.StatusOK, "GET", "/api/v1/clusters/"+alpha+"/upgrade-targets", nil, &targets)
	var hints upgradeHints
	c.must(http.StatusOK, "GET", path, nil, &hints)
	t.Logf("alpha: %d upgrade targets, hints %+v", len(targets.Targets), hints)
	if len(targets.Targets) == 0 {
		if len(hints.Hints) != 0 || hints.Note == "" {
			t.Errorf("hints without targets: %+v", hints)
		}
	} else if len(hints.Hints) == 0 {
		t.Errorf("no hints for %d targets: %+v", len(targets.Targets), hints)
	}
	var prev kafkacompat.Version
	for i, h := range hints.Hints {
		v, ok := kafkacompat.ParseVersion(h.Version)
		switch {
		case !ok || v.Major > 4 || (i > 0 && !prev.Less(v)):
			t.Errorf("hint %d: %s after %s, want newer releases in order up to 4.x", i, h.Version, prev)
		case h.Kind != "patch" && h.Kind != "line", len(h.Why) == 0:
			t.Errorf("hint %d: %+v", i, h)
		case h.Kind == "patch" && i != 0:
			t.Errorf("the latest patch of the line is hint %d, want the first", i)
		case h.Blocked || len(h.Todo) > 0:
			t.Errorf("hint %d of alpha, a cluster without agents and Java checks, is blocked: %+v", i, h)
		}
		prev = v
	}

	conn, err := net.DialTimeout("tcp", "localhost:61101", 2*time.Second)
	if err != nil {
		t.Skipf("the lab cluster delta is not running (%v); start it with deploy/lab/lab.sh up delta", err)
	}
	_ = conn.Close()
	delta := c.registered("delta", "localhost:61101")
	var zk upgradeHints
	c.must(http.StatusOK, "GET", "/api/v1/clusters/"+delta+"/upgrade-hints", nil, &zk)
	if len(zk.Hints) != 0 || !strings.Contains(zk.Note, "the Enterprise feature zookeeper") {
		t.Errorf("hints of the ZooKeeper-based delta: %+v", zk)
	}
}
