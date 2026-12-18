// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

func TestConfigDirectories(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  Config
		want []string
		err  string
	}{
		{"one data directory", Config{DataDir: "/var/lib/brokerium-agent", KafkaDataDir: "/var/lib/kafka/data"},
			[]string{"/var/lib/kafka/data"}, ""},
		{"a data directory with a trailing slash", Config{DataDir: "/state", KafkaDataDir: "/data/kafka/"}, []string{"/data/kafka"}, ""},
		{"JBOD replaces the single directory", Config{DataDir: "/state", KafkaDataDir: "/var/lib/kafka/data",
			KafkaDataDirs: []string{"/data/1", "/data/2"}, KafkaMetadataDir: "/meta", KafkaLogDir: "/var/log/kafka"},
			[]string{"/data/1", "/data/2"}, ""},
		{"overlapping data directories", Config{DataDir: "/state", KafkaDataDirs: []string{"/data", "/data/2"}}, nil, "overlap"},
		{"logs in a data directory", Config{DataDir: "/state", KafkaDataDir: "/data", KafkaLogDir: "/data/logs"}, nil, "overlaps"},
		{"a relative metadata directory", Config{DataDir: "/state", KafkaDataDir: "/data", KafkaMetadataDir: "meta"}, nil, "metadata"},
		{"an adopted node keeps its directories", Config{DataDir: "/state", KafkaDataDir: "/data", KafkaLogDir: "/data/logs",
			KafkaConfig: "/etc/kafka/server.properties"}, []string{"/data"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := tt.cfg
			err := cfg.Check()
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("Check = %v, want %q", err, tt.err)
				}
				return
			}
			if err != nil || !slices.Equal(cfg.KafkaDataDirs, tt.want) || cfg.KafkaDataDir != tt.want[0] {
				t.Fatalf("Check = %v, data directories %q (%s), want %q", err, cfg.KafkaDataDirs, cfg.KafkaDataDir, tt.want)
			}
			if tt.cfg.KafkaLogDir == "" && cfg.KafkaLogDir != filepath.Join(cfg.DataDir, "logs") {
				t.Errorf("log directory %q, want logs in the state directory", cfg.KafkaLogDir)
			}
		})
	}
}

// newJBODKafka returns a Kafka under the unit of the installer with two data directories and a
// metadata directory apart from them.
func newJBODKafka(t *testing.T) (*Kafka, *commands) {
	t.Helper()
	k, cmds := newUnitKafka(t, false)
	base := t.TempDir()
	k.cfg.KafkaDataDirs = []string{filepath.Join(base, "data1"), filepath.Join(base, "data2")}
	k.cfg.KafkaDataDir, k.cfg.KafkaMetadataDir = k.cfg.KafkaDataDirs[0], filepath.Join(base, "meta")
	for _, d := range k.storageDirs() {
		if err := os.MkdirAll(d, 0o770); err != nil {
			t.Fatal(err)
		}
	}
	return k, cmds
}

func TestStatusReportsEveryDirectory(t *testing.T) {
	t.Parallel()
	k, _ := newJBODKafka(t)
	files := map[string]string{
		filepath.Join(k.cfg.KafkaDataDirs[0], "topic-0", "00000000000000000000.log"): "12345",
		filepath.Join(k.cfg.KafkaDataDirs[1], "topic-1", "00000000000000000000.log"): "123",
		filepath.Join(k.cfg.KafkaMetadataDir, "meta.properties"):                     "node.id=1\ncluster.id=c1\ndirectory.id=meta-dir\n",
		filepath.Join(k.cfg.KafkaDataDirs[0], "meta.properties"):                     "node.id=1\ncluster.id=c1\ndirectory.id=data-dir\n",
	}
	for path, content := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0o770); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	st := k.Status()
	p := st.GetPaths()
	if !slices.Equal(p.GetDataDirs(), k.cfg.KafkaDataDirs) || p.GetMetadataDir() != k.cfg.KafkaMetadataDir || p.GetLogDir() != k.logDir() ||
		p.GetKafkaDir() != k.cfg.KafkaDir || p.GetManagedDir() != filepath.Join(k.cfg.DataDir, "kafka") {
		t.Errorf("paths %v", p)
	}
	if st.GetKafkaDataDir() != k.cfg.KafkaDataDirs[0] {
		t.Errorf("kafka_data_dir %q, want the first data directory for servers before 0.5.0", st.GetKafkaDataDir())
	}
	// The directory id of a controller is the one of its metadata log.
	if st.GetMeta().GetDirectoryId() != "meta-dir" {
		t.Errorf("meta.properties of %q, want the metadata directory", st.GetMeta().GetDirectoryId())
	}
	dirs := st.GetDirectories()
	var paths []string
	for _, d := range dirs {
		paths = append(paths, d.GetPath())
		if d.GetTotalBytes() <= 0 || d.GetFreeBytes() <= 0 {
			t.Errorf("%s: free %d of %d bytes", d.GetPath(), d.GetFreeBytes(), d.GetTotalBytes())
		}
	}
	if !slices.Equal(paths, k.storageDirs()) || len(dirs) != 3 {
		t.Fatalf("directories %q, want %q", paths, k.storageDirs())
	}
	used := dirs[0].GetUsedBytes() + dirs[1].GetUsedBytes() + dirs[2].GetUsedBytes()
	if dirs[1].GetUsedBytes() != 3 || st.GetDataBytes() != used || used != int64(5+3+len(files[filepath.Join(k.cfg.KafkaMetadataDir, "meta.properties")])+
		len(files[filepath.Join(k.cfg.KafkaDataDirs[0], "meta.properties")])) {
		t.Errorf("used bytes %v, data bytes %d", dirs, st.GetDataBytes())
	}
}

func TestWipeAndFormatEveryDirectory(t *testing.T) {
	t.Parallel()
	k, cmds := newJBODKafka(t)
	for _, d := range k.storageDirs() {
		if err := os.WriteFile(filepath.Join(d, "meta.properties"), []byte("node.id=1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := k.Wipe("kafka-1", "kafka-1"); err != nil {
		t.Fatal(err)
	}
	for _, d := range k.storageDirs() {
		if entries, err := os.ReadDir(d); err != nil || len(entries) != 0 {
			t.Errorf("%s still holds %v (%v)", d, entries, err)
		}
	}
	cmds.take()
	k.root = true
	if _, err := k.Format(context.Background(), "id", agentv1.FormatMode_FORMAT_MODE_JOIN, "", nil); err != nil {
		t.Fatal(err)
	}
	calls := cmds.take()
	for _, d := range k.storageDirs() {
		if !slices.Contains(calls, "chown -R kafka "+d) {
			t.Errorf("Format as root ran %q, without chown of %s", calls, d)
		}
	}
}

func TestAdoptedDirectories(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	config := filepath.Join(dir, "server.properties")
	if err := os.WriteFile(config, []byte("log.dirs=/data/a, /data/b\nmetadata.log.dir=/data/meta\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	k := newKafka(Config{DataDir: dir, KafkaDataDir: "/var/lib/kafka/data", KafkaConfig: config})
	if got := k.dataDirs(); !slices.Equal(got, []string{"/data/a", "/data/b"}) || k.metadataDir() != "/data/meta" || k.dataDir() != "/data/a" {
		t.Errorf("adopted directories %q, metadata %q", got, k.metadataDir())
	}
	if got := k.storageDirs(); !slices.Equal(got, []string{"/data/a", "/data/b", "/data/meta"}) {
		t.Errorf("storage directories %q", got)
	}
}
