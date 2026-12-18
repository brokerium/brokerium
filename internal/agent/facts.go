// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"context"
	"io/fs"
	"net"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// factsInterval is how often the agent reads the host facts and the Java version again and
// deletes old Kafka log files.
const factsInterval = 5 * time.Minute

// maintain reads the host facts and deletes old log files of Kafka every factsInterval until ctx
// ends, whether the agent is connected or not.
func (k *Kafka) maintain(ctx context.Context) {
	t := time.NewTicker(factsInterval)
	defer t.Stop()
	for {
		k.pruneLogs(time.Now())
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			k.refreshFacts()
		}
	}
}

// facts returns the host facts read last.
func (k *Kafka) facts() *agentv1.HostFacts {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.hostFacts
}

// refreshFacts reads the host facts and the Java version again. The limits and jars come from the
// Kafka JVM, which starts a moment after its unit or child process: when Kafka should run but no
// JVM was found, as right after a start, the facts are read once more after k.factsRetry.
func (k *Kafka) refreshFacts() *agentv1.HostFacts {
	f := k.readFacts()
	k.mu.Lock()
	running := k.state.Running
	k.mu.Unlock()
	if running && f.GetKafkaOpenFilesLimit() == 0 {
		time.AfterFunc(k.factsRetry, func() { k.readFacts() })
	}
	return f
}

func (k *Kafka) readFacts() *agentv1.HostFacts {
	k.readJavaVersion()
	f := k.collectFacts(time.Now())
	k.mu.Lock()
	k.hostFacts = f
	k.mu.Unlock()
	return f
}

// collectFacts reads the facts of the host and of the Kafka process the agent runs.
func (k *Kafka) collectFacts(now time.Time) *agentv1.HostFacts {
	f := &agentv1.HostFacts{CollectedMs: now.UnixMilli(), Os: osName(k.host), Kernel: strings.TrimSpace(k.procFile("sys/kernel/osrelease")),
		NetCoreRmemMax: k.procNumber("sys/net/core/rmem_max"), NetCoreWmemMax: k.procNumber("sys/net/core/wmem_max"),
		VmMaxMapCount: k.procNumber("sys/vm/max_map_count"), VmSwappiness: k.procNumber("sys/vm/swappiness"),
		TransparentHugepages: selectedMode(readFS(k.host, "sys/kernel/mm/transparent_hugepage/enabled")),
		KafkaUnitEnabled:     k.unitState()}
	meminfo := k.procFile("meminfo")
	f.MemoryBytes, f.SwapBytes = meminfoBytes(meminfo, "MemTotal"), meminfoBytes(meminfo, "SwapTotal")

	pid := 0
	if k.cfg.Process == "systemd" {
		pid = int(k.mainPID())
	} else {
		k.mu.Lock()
		if k.cmd != nil && k.cmd.Process != nil {
			pid = k.cmd.Process.Pid
		}
		k.mu.Unlock()
	}
	proc := procFS{k.proc}
	own, _ := proc.kafkaProcesses(pid)
	libs := ""
	if own.GetPid() > 0 {
		limits := k.procFile(strconv.FormatInt(own.GetPid(), 10) + "/limits")
		f.KafkaOpenFilesLimit, f.KafkaProcessesLimit = softLimit(limits, "Max open files"), softLimit(limits, "Max processes")
		libs = libsDir(proc.args(int(own.GetPid())))
	}
	if libs == "" {
		if home, err := k.home(""); err == nil {
			libs = filepath.Join(home, "libs")
		} else if k.cfg.Preinstalled != "" {
			libs = filepath.Join(k.cfg.Preinstalled, "libs")
		}
	}
	f.KafkaJars = kafkaJars(libs)
	f.LogDirBytes, f.LogDirFiles = treeUsage(k.logDir())
	f.Addresses = hostAddresses()
	return f
}

// hostAddresses lists the addresses of the network interfaces that are up.
func hostAddresses() []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var addrs []net.Addr
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		if a, err := iface.Addrs(); err == nil {
			addrs = append(addrs, a...)
		}
	}
	return bindable(addrs)
}

// bindable keeps the unicast addresses that a listener can bind to without a zone: no loopback,
// link-local, multicast or unspecified addresses. IPv4 addresses come first.
func bindable(addrs []net.Addr) []string {
	var v4, v6 []string
	for _, a := range addrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if ip == nil || !ip.IsGlobalUnicast() {
			continue
		}
		if ip4 := ip.To4(); ip4 != nil {
			v4 = append(v4, ip4.String())
		} else {
			v6 = append(v6, ip.String())
		}
	}
	slices.Sort(v4)
	slices.Sort(v6)
	return slices.Compact(append(v4, v6...))
}

func (k *Kafka) procFile(name string) string { return readFS(k.proc, name) }

// procNumber reads a number of the proc file system, -1 when it cannot be read.
func (k *Kafka) procNumber(name string) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(k.procFile(name)), 10, 64)
	if err != nil {
		return -1
	}
	return n
}

func readFS(fsys fs.FS, name string) string {
	raw, err := fs.ReadFile(fsys, name)
	if err != nil {
		return ""
	}
	return string(raw)
}

// osName is PRETTY_NAME of os-release.
func osName(host fs.FS) string {
	for _, name := range []string{"etc/os-release", "usr/lib/os-release"} {
		for line := range strings.Lines(readFS(host, name)) {
			if v, ok := strings.CutPrefix(strings.TrimSpace(line), "PRETTY_NAME="); ok {
				return strings.Trim(v, `"'`)
			}
		}
	}
	return ""
}

// selectedMode returns the bracketed choice of a sysfs setting such as "always [madvise] never".
func selectedMode(setting string) string {
	_, rest, ok := strings.Cut(setting, "[")
	mode, _, closed := strings.Cut(rest, "]")
	if !ok || !closed {
		return strings.TrimSpace(setting)
	}
	return mode
}

// meminfoBytes reads a field of /proc/meminfo, which counts kilobytes.
func meminfoBytes(meminfo, field string) int64 {
	for line := range strings.Lines(meminfo) {
		if v, ok := strings.CutPrefix(line, field+":"); ok {
			kb, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 10, 64)
			if err == nil {
				return kb * 1024
			}
		}
	}
	return 0
}

// softLimit reads a soft limit of /proc/<pid>/limits: -1 for unlimited, 0 when absent.
func softLimit(limits, name string) int64 {
	for line := range strings.Lines(limits) {
		rest, ok := strings.CutPrefix(line, name)
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return 0
		}
		if fields[0] == "unlimited" {
			return -1
		}
		n, _ := strconv.ParseInt(fields[0], 10, 64)
		return n
	}
	return 0
}

// libsDir is the directory of the Kafka jars on the classpath of a Kafka command line.
func libsDir(args []string) string {
	for _, entry := range strings.Split(classpath(args), ":") {
		name := path.Base(entry)
		if clientsJarRe.MatchString(name) || coreJarRe.MatchString(name) {
			return path.Dir(entry)
		}
	}
	return ""
}

// kafkaJars lists the jars of a libs directory whose names start with kafka.
func kafkaJars(dir string) []string {
	if dir == "" {
		return nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		if name := e.Name(); strings.HasPrefix(name, "kafka") && strings.HasSuffix(name, ".jar") {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}
