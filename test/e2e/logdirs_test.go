// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e && enterprise

package e2e

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/brokerium/brokerium/internal/edition"
)

// The data volumes of the nodes of Docker clusters; log.dirs lists the second once move-log-dirs
// adds it.
const (
	firstDockerDataDir  = "/var/lib/kafka/data"
	secondDockerDataDir = "/var/lib/kafka/data-2"
)

// logDirPartitions returns the partitions of topic in each log directory of a broker, as
// DescribeLogDirs reports them.
func logDirPartitions(t *testing.T, adm *kadm.Client, broker int32, topic string) map[string][]int32 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	described, err := adm.DescribeBrokerLogDirs(ctx, broker, nil)
	if err != nil {
		t.Fatalf("DescribeLogDirs of broker %d: %v", broker, err)
	}
	out := map[string][]int32{}
	for dir, d := range described {
		if d.Err != nil {
			t.Fatalf("broker %d reports its log directory %s offline: %v", broker, dir, d.Err)
		}
		out[dir] = slices.Sorted(maps.Keys(d.Topics[topic]))
	}
	return out
}

func sameLogDirs(got, want map[string][]int32) bool {
	return maps.EqualFunc(got, want, slices.Equal[[]int32])
}

// TestEnterpriseLogDirs covers move-log-dirs of the Enterprise feature configuration (ADR 0027):
// the server refuses it without a license. With BROKERIUM_E2E_HEAVY=1 it creates a Docker cluster,
// whose nodes have a second data volume that log.dirs leaves out, refuses a directory its nodes do
// not have and a change that leaves a broker without a log directory, then adds the second volume
// to log.dirs of a broker, moves the replicas of the broker there and retires the first volume,
// with two restarts of the broker behind health gates. DescribeLogDirs then reports the replicas
// of the broker in the second volume only, the other broker keeps its directory and the records
// stay. Run it against a server built with -tags enterprise,licensetest:
//
//	BROKERIUM_E2E_HEAVY=1 go test -tags e2e,enterprise -run TestEnterpriseLogDirs ./test/e2e
func TestEnterpriseLogDirs(t *testing.T) {
	c := newClient(t)
	withoutLicense(t, c)
	name := uniqueName("e2e-logdirs-")
	id := dockerRegistration(t, c, name)
	move := func(params map[string]any) (int, []byte) {
		return c.send("POST", "/api/v1/clusters/"+id+"/operations", map[string]any{"type": "move-log-dirs", "params": params})
	}
	const broker, other = 101, 102
	swap := map[string]any{"brokerId": broker, "addDirs": []string{secondDockerDataDir}, "retireDirs": []string{firstDockerDataDir}}
	if status, raw := move(swap); status != http.StatusForbidden || errorCode(raw) != "license_required" {
		t.Errorf("move-log-dirs without a license: %d %s, want 403 license_required", status, raw)
	}
	heavy(t)
	if status, raw := c.send("PUT", "/api/v1/license", map[string]string{"key": signLicense(t, testSigningKey(t), edition.Configuration)}); status != http.StatusOK {
		t.Fatalf("adding a key of the test key: %d %s; is the server built with -tags enterprise,licensetest?", status, raw)
	}
	t.Cleanup(func() { c.do("DELETE", "/api/v1/license", nil, nil) })

	params := map[string]any{"controllers": 1, "brokers": 2, "version": labKafkaVersion}
	if b := os.Getenv("BROKERIUM_E2E_PORT_BASE"); b != "" {
		params["portBase"], _ = strconv.Atoi(b)
	}
	c.run(id, name, "bootstrap-cluster", params, 6*time.Minute)
	waitView(t, c, id, 2*time.Minute, "a healthy cluster", healthy)
	const topic, records = "e2e-logdirs", 40
	all := []int32{0, 1, 2, 3}
	c.must(http.StatusCreated, "POST", "/api/v1/clusters/"+id+"/topics",
		map[string]any{"name": topic, "partitions": len(all), "replicationFactor": 2}, nil)
	value := strings.Repeat("x", 2048)
	for i := range records {
		c.must(http.StatusCreated, "POST", "/api/v1/clusters/"+id+"/topics/"+topic+"/messages",
			map[string]any{"key": fmt.Sprintf("k%d", i), "value": value}, nil)
	}

	var registered struct {
		Cluster struct {
			BootstrapServers []string `json:"bootstrapServers"`
		} `json:"cluster"`
	}
	c.must(http.StatusOK, "GET", "/api/v1/clusters/"+id, nil, &registered)
	kc, err := kgo.NewClient(kgo.SeedBrokers(registered.Cluster.BootstrapServers...))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	adm := kadm.NewClient(kc)
	first := map[string][]int32{firstDockerDataDir: all}
	for _, b := range []int32{broker, other} {
		if got := logDirPartitions(t, adm, b, topic); !sameLogDirs(got, first) {
			t.Fatalf("broker %d holds %v before the move, want %v", b, got, first)
		}
	}

	for _, r := range []struct {
		params map[string]any
		want   string
	}{
		{map[string]any{"brokerId": broker, "addDirs": []string{"/srv/kafka"}}, "/srv/kafka is not one of them"},
		{map[string]any{"brokerId": broker, "retireDirs": []string{firstDockerDataDir}}, "no log directory of broker 101 would keep its replicas"},
	} {
		if status, raw := move(r.params); status != http.StatusBadRequest || errorCode(raw) != "plan_failed" || !strings.Contains(string(raw), r.want) {
			t.Errorf("move-log-dirs %v: %d %s, want 400 plan_failed with %q", r.params, status, raw, r.want)
		}
	}

	op := c.plan(id, "move-log-dirs", swap)
	t.Logf("move-log-dirs: %s", op.Summary)
	var planned struct {
		Plan struct {
			Details struct {
				LogDirs    []string `json:"logDirs"`
				NewLogDirs []string `json:"newLogDirs"`
				Removable  []string `json:"removable"`
			} `json:"details"`
		} `json:"plan"`
		Steps []struct {
			Kind string `json:"kind"`
		} `json:"steps"`
	}
	c.must(http.StatusOK, "GET", "/api/v1/operations/"+op.ID, nil, &planned)
	kinds := make([]string, 0, len(planned.Steps))
	for _, s := range planned.Steps {
		kinds = append(kinds, s.Kind)
	}
	phases := []string{"health-gate",
		"log-dirs-save", "node-configure", "node-format", "node-restart", "health-gate",
		"log-dirs-throttle", "log-dirs-move", "log-dirs-wait-moves", "log-dirs-clear-throttle", "health-gate",
		"log-dirs-save", "node-restart", "health-gate",
		"elect-preferred"}
	if d := planned.Plan.Details; !slices.Equal(kinds, phases) || !slices.Equal(d.LogDirs, []string{firstDockerDataDir}) ||
		!slices.Equal(d.NewLogDirs, []string{secondDockerDataDir}) || !slices.Equal(d.Removable, []string{firstDockerDataDir}) {
		t.Fatalf("plan of move-log-dirs: details %+v, steps %v", d, kinds)
	}
	c.must(http.StatusOK, "POST", "/api/v1/operations/"+op.ID+"/confirm", map[string]string{}, nil)
	c.wait(op.ID, 10*time.Minute)
	waitView(t, c, id, 2*time.Minute, "a healthy cluster", healthy)

	if got, want := logDirPartitions(t, adm, broker, topic), map[string][]int32{secondDockerDataDir: all}; !sameLogDirs(got, want) {
		t.Errorf("broker %d holds %v after the move, want %v", broker, got, want)
	}
	if got := logDirPartitions(t, adm, other, topic); !sameLogDirs(got, first) {
		t.Errorf("broker %d holds %v after the move of broker %d, want %v", other, got, broker, first)
	}
	if value, source := brokerConfig(c, id, broker, "log.dirs"); value != secondDockerDataDir || source != "STATIC_BROKER_CONFIG" {
		t.Errorf("broker %d reports log.dirs = %q from %s, want %s from server.properties", broker, value, source, secondDockerDataDir)
	}
	if value, source := brokerConfig(c, id, broker, "replica.alter.log.dirs.io.max.bytes.per.second"); source == "DYNAMIC_BROKER_CONFIG" {
		t.Errorf("broker %d keeps the throttle of the moves: %s", broker, value)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatalf("ListOffsets: %v", err)
	}
	var total int64
	ends.Each(func(o kadm.ListedOffset) { total += o.Offset })
	if total != records {
		t.Errorf("the partitions of %s end at %d records in all, want %d", topic, total, records)
	}
}
