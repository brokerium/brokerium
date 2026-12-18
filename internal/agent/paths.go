// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"os"
	"path/filepath"
	"slices"
	"time"

	"golang.org/x/sys/unix"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/agenthost"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// dataDirs are the log directories of Kafka: those of an adopted configuration, kept when the node
// was taken over, else the agent settings.
func (k *Kafka) dataDirs() []string {
	if t := k.takenOver(); t != nil {
		return t.DataDirs
	}
	if k.Adopted() {
		if dirs := agentcfg.ParseDirs(readProperty(k.cfg.KafkaConfig, "log.dirs")); len(dirs) > 0 {
			return dirs
		}
		if dir := readProperty(k.cfg.KafkaConfig, "log.dir"); dir != "" {
			return []string{dir}
		}
	}
	return k.cfg.KafkaDataDirs
}

// dataDir is the first log directory.
func (k *Kafka) dataDir() string {
	if dirs := k.dataDirs(); len(dirs) > 0 {
		return dirs[0]
	}
	return ""
}

// metadataDir is metadata.log.dir: of an adopted configuration, else the agent setting; empty
// when the metadata log lives in the first log directory.
func (k *Kafka) metadataDir() string {
	if t := k.takenOver(); t != nil {
		return t.MetadataDir
	}
	if k.Adopted() {
		return readProperty(k.cfg.KafkaConfig, "metadata.log.dir")
	}
	return k.cfg.KafkaMetadataDir
}

// metaDir holds the meta.properties of the metadata log, whose directory.id identifies a
// controller in the quorum.
func (k *Kafka) metaDir() string {
	if dir := k.metadataDir(); dir != "" {
		return dir
	}
	return k.dataDir()
}

// storageDirs are the directories that formatting fills: the data directories and a metadata
// directory apart from them.
func (k *Kafka) storageDirs() []string {
	dirs := slices.Clone(k.dataDirs())
	if m := k.metadataDir(); m != "" && !slices.Contains(dirs, m) {
		dirs = append(dirs, m)
	}
	return dirs
}

// logDir is LOG_DIR of Kafka.
func (k *Kafka) logDir() string { return k.cfg.KafkaLogDir }

// managedDir holds the files the agent writes for Kafka.
func (k *Kafka) managedDir() string { return filepath.Join(k.cfg.DataDir, agenthost.ManagedDir) }

func (k *Kafka) paths() *agentv1.NodePaths {
	return &agentv1.NodePaths{DataDirs: k.dataDirs(), MetadataDir: k.metadataDir(), LogDir: k.logDir(), KafkaDir: k.cfg.KafkaDir,
		ManagedDir: k.managedDir(), ArtifactsDir: k.cfg.ArtifactsDir}
}

// directories reports the disk use of every storage directory. The sizes of their files are
// measured at most once a minute; the free space every time.
func (k *Kafka) directories() []*agentv1.DirectoryUsage {
	dirs := k.storageDirs()
	k.mu.Lock()
	usage := k.usage
	fresh := time.Since(k.usageAt) < time.Minute && len(usage) == len(dirs)
	k.mu.Unlock()
	if !fresh {
		usage = map[string]int64{}
		for _, d := range dirs {
			usage[d] = treeSize(d)
		}
		k.mu.Lock()
		k.usage, k.usageAt = usage, time.Now()
		k.mu.Unlock()
	}
	out := make([]*agentv1.DirectoryUsage, 0, len(dirs))
	for _, d := range dirs {
		u := &agentv1.DirectoryUsage{Path: d, UsedBytes: usage[d]}
		var fs unix.Statfs_t
		if unix.Statfs(d, &fs) == nil {
			u.FreeBytes = int64(uint64(fs.Bavail) * uint64(fs.Bsize))  //nolint:unconvert,gosec // field types differ between Linux and macOS; disks are far below 2^63 bytes
			u.TotalBytes = int64(uint64(fs.Blocks) * uint64(fs.Bsize)) //nolint:unconvert,gosec // as above
		}
		out = append(out, u)
	}
	return out
}

// treeSize adds up the sizes of the files below dir.
func treeSize(dir string) int64 {
	size, _ := treeUsage(dir)
	return size
}

// treeUsage adds up the sizes of the regular files below dir and counts them.
func treeUsage(dir string) (size, files int64) {
	_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, err := d.Info(); err == nil {
				size += info.Size()
				files++
			}
		}
		return nil
	})
	return size, files
}
