// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"
	"time"
)

const limits = `Limit                     Soft Limit           Hard Limit           Units
Max cpu time              unlimited            unlimited            seconds
Max processes             unlimited            unlimited            processes
Max open files            1000000              1000000              files
`

func TestHostFacts(t *testing.T) {
	t.Parallel()
	k, cmds := newUnitKafka(t, false)
	libs := filepath.Join(k.currentLink(), "libs")
	if err := os.MkdirAll(filepath.Join(k.state.Installed["4.3.1"], "libs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(k.state.Installed["4.3.1"], k.currentLink()); err != nil {
		t.Fatal(err)
	}
	for _, jar := range []string{"kafka-clients-4.3.1.jar", "kafka-clients-4.2.0.jar", "kafka_2.13-4.3.1.jar", "zstd-jni-1.5.6.jar", "kafka-notes.txt"} {
		if err := os.WriteFile(filepath.Join(libs, jar), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(k.logDir(), "old"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, size := range map[string]int{"server.log": 100, "controller.log": 20, "old/server.log.2026-12-01-10": 5} {
		if err := os.WriteFile(filepath.Join(k.logDir(), name), make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	proc := newFakeProc(1763625600)
	proc.add(4242, 1, 500, "54321", kafkaArgs(jars(libs, "kafka-clients-4.3.1.jar", "kafka_2.13-4.3.1.jar"))...)
	for name, content := range map[string]string{
		"meminfo":               "MemTotal:       16384000 kB\nMemFree:  100 kB\nSwapTotal:       2097148 kB\n",
		"sys/kernel/osrelease":  "6.12.48-1-amd64\n",
		"sys/net/core/rmem_max": "212992\n",
		"sys/net/core/wmem_max": "4194304\n",
		"sys/vm/max_map_count":  "262144\n",
		"sys/vm/swappiness":     "1\n",
		"4242/limits":           limits,
	} {
		proc.fs[name] = &fstest.MapFile{Data: []byte(content)}
	}
	k.proc = proc.fs
	k.host = fstest.MapFS{
		"etc/os-release": {Data: []byte("NAME=\"Debian GNU/Linux\"\nPRETTY_NAME=\"Debian GNU/Linux 13 (trixie)\"\n")},
		"sys/kernel/mm/transparent_hugepage/enabled": {Data: []byte("always [madvise] never\n")},
	}
	cmds.reply = func(_ string, args []string) ([]byte, error) {
		switch {
		case slices.Contains(args, "MainPID"):
			return []byte("4242\n"), nil
		case slices.Contains(args, "is-enabled"):
			return []byte("enabled\n"), nil
		}
		return nil, nil
	}
	now := time.UnixMilli(1797589100295)
	f := k.collectFacts(now)
	switch {
	case f.GetCollectedMs() != now.UnixMilli() || f.GetOs() != "Debian GNU/Linux 13 (trixie)" || f.GetKernel() != "6.12.48-1-amd64":
		t.Errorf("system %d %q %q", f.GetCollectedMs(), f.GetOs(), f.GetKernel())
	case f.GetMemoryBytes() != 16384000*1024 || f.GetSwapBytes() != 2097148*1024 || f.GetTransparentHugepages() != "madvise":
		t.Errorf("memory %d, swap %d, transparent huge pages %q", f.GetMemoryBytes(), f.GetSwapBytes(), f.GetTransparentHugepages())
	case f.GetNetCoreRmemMax() != 212992 || f.GetNetCoreWmemMax() != 4194304 || f.GetVmMaxMapCount() != 262144 || f.GetVmSwappiness() != 1:
		t.Errorf("kernel settings %d %d %d %d", f.GetNetCoreRmemMax(), f.GetNetCoreWmemMax(), f.GetVmMaxMapCount(), f.GetVmSwappiness())
	case f.GetKafkaOpenFilesLimit() != 1000000 || f.GetKafkaProcessesLimit() != -1:
		t.Errorf("limits of the Kafka process: %d files, %d processes", f.GetKafkaOpenFilesLimit(), f.GetKafkaProcessesLimit())
	case f.GetKafkaUnitEnabled() != "enabled":
		t.Errorf("unit %q", f.GetKafkaUnitEnabled())
	case !slices.Equal(f.GetKafkaJars(), []string{"kafka-clients-4.2.0.jar", "kafka-clients-4.3.1.jar", "kafka_2.13-4.3.1.jar"}):
		t.Errorf("Kafka jars %q", f.GetKafkaJars())
	case f.GetLogDirBytes() != 125 || f.GetLogDirFiles() != 3:
		t.Errorf("log directory: %d bytes in %d files", f.GetLogDirBytes(), f.GetLogDirFiles())
	}
}

func TestHostFactsWithoutKafka(t *testing.T) {
	t.Parallel()
	k := newArtifactKafka(t)
	k.proc, k.host = fstest.MapFS{}, fstest.MapFS{}
	f := k.collectFacts(time.Now())
	if f.GetKafkaOpenFilesLimit() != 0 || f.GetKafkaUnitEnabled() != "" || f.GetVmSwappiness() != -1 || f.GetOs() != "" || len(f.GetKafkaJars()) != 0 {
		t.Errorf("facts of a host without Kafka and without a readable proc file system: %v", f)
	}
}

func TestSelectedModeAndLimits(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"always [madvise] never\n": "madvise", "[always] madvise never": "always", "never": "never", "": ""} {
		if got := selectedMode(in); got != want {
			t.Errorf("selectedMode(%q) = %q, want %q", in, got, want)
		}
	}
	if softLimit(limits, "Max locked memory") != 0 || softLimit(limits, "Max cpu time") != -1 {
		t.Error("softLimit reads absent or unlimited limits wrong")
	}
}
