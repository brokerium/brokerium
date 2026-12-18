// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/brokerium/brokerium/internal/agentcfg"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// artifactServer serves the jar of every version below /<name>/, except below /broken/ and
// /missing/, and counts the requests.
func artifactServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch {
		case strings.HasPrefix(r.URL.Path, "/missing/"):
			http.NotFound(w, r)
		case strings.HasPrefix(r.URL.Path, "/broken/"):
			_, _ = w.Write([]byte("not the jar"))
		default:
			_, _ = w.Write([]byte("jar of " + filepath.Base(r.URL.Path)))
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func jarSHA256(version string) string {
	sum := sha256.Sum256([]byte("jar of jmx_prometheus_javaagent-" + version + ".jar"))
	return hex.EncodeToString(sum[:])
}

func installCommand(srv *httptest.Server, version string, mirrors ...string) *agentv1.InstallArtifact {
	var urls []string
	for _, m := range append(mirrors, "official") {
		urls = append(urls, srv.URL+"/"+m+"/"+version+"/jmx_prometheus_javaagent-"+version+".jar")
	}
	return &agentv1.InstallArtifact{Kind: "jmx-exporter", Version: version, Urls: urls, Sha256: jarSHA256(version)}
}

// newArtifactKafka returns a Kafka that runs as a child process, with its state directory.
func newArtifactKafka(t *testing.T) *Kafka {
	t.Helper()
	dir := t.TempDir()
	k := newKafka(Config{DataDir: filepath.Join(dir, "agent"), KafkaDir: filepath.Join(dir, "kafka"),
		KafkaDataDir: filepath.Join(dir, "data"), ArtifactsDir: filepath.Join(dir, "artifacts")})
	if err := os.MkdirAll(k.cfg.DataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	return k
}

func TestInstallArtifact(t *testing.T) {
	t.Parallel()
	srv, hits := artifactServer(t)
	k := newArtifactKafka(t)
	// The mirror of the server answers 404, the next one a wrong file; the official source has it.
	out, err := k.InstallArtifact(context.Background(), installCommand(srv, "1.7.0", "missing", "broken"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(k.cfg.ArtifactsDir, "jmx-exporter", "1.7.0", "jmx_prometheus_javaagent-1.7.0.jar")
	if !strings.Contains(out, "installed jmx-exporter 1.7.0 to "+path) {
		t.Errorf("output %q", out)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "jar of jmx_prometheus_javaagent-1.7.0.jar" {
		t.Fatalf("installed %q (%v)", got, err)
	}
	if info, _ := os.Stat(path); info.Mode().Perm() != 0o644 {
		t.Errorf("the jar has mode %v; Kafka loads it as its own account", info.Mode().Perm())
	}
	entries, _ := os.ReadDir(filepath.Dir(path))
	if len(entries) != 1 {
		t.Errorf("the version directory holds %v, want the jar only", entries)
	}
	if hits.Load() != 3 {
		t.Errorf("%d requests, want 3", hits.Load())
	}
	out, err = k.InstallArtifact(context.Background(), installCommand(srv, "1.7.0"))
	if err != nil || !strings.HasPrefix(out, "already installed") || hits.Load() != 3 {
		t.Errorf("installing again: %q, %v after %d requests", out, err, hits.Load())
	}
	if _, err := k.InstallArtifact(context.Background(), installCommand(srv, "1.6.0")); err != nil {
		t.Fatal(err)
	}
	st := k.Status()
	if len(st.GetArtifacts()) != 2 || st.GetArtifacts()[0].GetPath() != path || st.GetArtifacts()[0].GetSha256() != jarSHA256("1.7.0") {
		t.Errorf("status artifacts %v", st.GetArtifacts())
	}
	if st.GetPaths().GetArtifactsDir() != k.cfg.ArtifactsDir {
		t.Errorf("artifacts directory %q", st.GetPaths().GetArtifactsDir())
	}
}

func TestInstallArtifactRefusals(t *testing.T) {
	t.Parallel()
	srv, _ := artifactServer(t)
	k := newArtifactKafka(t)
	good := installCommand(srv, "1.7.0")
	tests := []struct {
		name   string
		change func(a *agentv1.InstallArtifact)
		want   string
	}{
		{"an unknown kind", func(a *agentv1.InstallArtifact) { a.Kind = "shell" }, "unknown artifact kind"},
		{"a version with a path", func(a *agentv1.InstallArtifact) { a.Version = "../1.7.0" }, "invalid version"},
		{"no checksum", func(a *agentv1.InstallArtifact) { a.Sha256 = "" }, "SHA-256"},
		{"no URL", func(a *agentv1.InstallArtifact) { a.Urls = nil }, "download URLs"},
		{"a file URL", func(a *agentv1.InstallArtifact) { a.Urls = []string{"file:///etc/passwd"} }, "use http or https"},
		{"another checksum everywhere", func(a *agentv1.InstallArtifact) { a.Sha256 = jarSHA256("1.6.0") }, "checksum mismatch"},
		{"no mirror has it", func(a *agentv1.InstallArtifact) { a.Urls = []string{srv.URL + "/missing/x.jar"} }, "HTTP 404"},
	}
	for _, tt := range tests {
		a := &agentv1.InstallArtifact{Kind: good.Kind, Version: good.Version, Urls: good.Urls, Sha256: good.Sha256}
		tt.change(a)
		if _, err := k.InstallArtifact(context.Background(), a); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
	}
	if len(k.Status().GetArtifacts()) != 0 {
		t.Error("a refused artifact was recorded")
	}
	if _, err := os.Stat(filepath.Join(k.cfg.ArtifactsDir, "jmx-exporter", "1.7.0", "jmx_prometheus_javaagent-1.7.0.jar")); !os.IsNotExist(err) {
		t.Errorf("a file with the wrong checksum was kept: %v", err)
	}
}

func TestKafkaOptsAndRemoveArtifacts(t *testing.T) {
	t.Parallel()
	srv, _ := artifactServer(t)
	k := newArtifactKafka(t)
	for _, v := range []string{"1.5.0", "1.6.0", "1.7.0"} {
		if _, err := k.InstallArtifact(context.Background(), installCommand(srv, v)); err != nil {
			t.Fatal(err)
		}
	}
	config := filepath.Join(k.managedDir(), "jmx-exporter.yaml")
	opts := agentcfg.JavaAgent(k.artifactPath("jmx-exporter", "1.6.0"), "0.0.0.0", 9141, config)
	write := func(opts string) error {
		return k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "1"}, KafkaOpts: opts}, nil)
	}
	if err := write(opts); err == nil || !strings.Contains(err.Error(), "javaagent configuration") {
		t.Fatalf("KAFKA_OPTS without its configuration file: %v", err)
	}
	if err := k.writeManaged("jmx-exporter.yaml", []byte("rules: []\n")); err != nil {
		t.Fatal(err)
	}
	if err := write(agentcfg.JavaAgent(k.artifactPath("jmx-exporter", "1.4.0"), "0.0.0.0", 9141, config)); err == nil ||
		!strings.Contains(err.Error(), "not an installed artifact") {
		t.Fatalf("KAFKA_OPTS with a version that is not installed: %v", err)
	}
	if err := write("-javaagent:/tmp/evil.jar=0.0.0.0:9141:" + config); err == nil {
		t.Fatal("KAFKA_OPTS with a jar outside the artifacts were accepted")
	}
	if err := write(opts); err != nil {
		t.Fatal(err)
	}
	env, err := k.kafkaEnv("4.4.0")
	if err != nil || !strings.Contains(strings.Join(env, "\n"), "KAFKA_OPTS="+opts) {
		t.Errorf("environment %q (%v)", env, err)
	}

	// 1.6.0 stays because KAFKA_OPTS uses it, 1.7.0 because it is kept.
	out, err := k.RemoveArtifacts("jmx-exporter", []string{"1.7.0"})
	if err != nil || out != "removed jmx-exporter 1.5.0" {
		t.Fatalf("RemoveArtifacts = %q, %v", out, err)
	}
	for v, kept := range map[string]bool{"1.5.0": false, "1.6.0": true, "1.7.0": true} {
		if _, err := os.Stat(k.artifactPath("jmx-exporter", v)); (err == nil) != kept {
			t.Errorf("%s: kept %v, want %v", v, err == nil, kept)
		}
	}
	if len(k.Status().GetArtifacts()) != 2 {
		t.Errorf("artifacts after the removal: %v", k.Status().GetArtifacts())
	}
	if _, err := k.RemoveArtifacts("shell", nil); err == nil {
		t.Error("an unknown kind was removed")
	}
}
