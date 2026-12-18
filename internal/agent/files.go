// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/user"
	"path"
	"strconv"
	"syscall"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/agenthost"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// Modes of the managed directory and its files: the agent writes them, Kafka reads them through
// its group.
const (
	managedDirMode  = 0o750 | fs.ModeSetgid
	managedFileMode = 0o640
)

// maxManagedFile is the largest file that WriteFiles writes.
const maxManagedFile = 1 << 20

// fileGroup is the group of managed files: kafka for the unit of the installer, the group of the
// Kafka account for an agent running as root, and -1 for Kafka as a child process, which runs as
// the agent.
func (k *Kafka) fileGroup() int {
	k.groupOnce.Do(func() {
		k.group = -1
		switch {
		case k.cfg.Process != "systemd":
		case k.root:
			if u, err := user.Lookup(k.kafkaUser()); err == nil {
				k.group, _ = strconv.Atoi(u.Gid)
			}
		default:
			if g, err := user.LookupGroup(agenthost.KafkaAccount); err == nil {
				k.group, _ = strconv.Atoi(g.Gid)
			} else if info, err := os.Stat(k.dataDir()); err == nil {
				// The data directory of the installer belongs to the kafka group.
				if st, ok := info.Sys().(*syscall.Stat_t); ok {
					k.group = int(st.Gid)
				}
			}
		}
	})
	return k.group
}

// openManagedDir creates the managed directory, readable for the group of Kafka, and opens it.
// Its files are reached through the returned root only, which refuses links that lead outside.
func (k *Kafka) openManagedDir() (*os.Root, error) {
	dir := k.managedDir()
	if err := os.Mkdir(dir, 0o750); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("creating %s: %w", dir, err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	if err := k.shareManaged(root, "."); err != nil {
		_ = root.Close()
		return nil, err
	}
	return root, nil
}

// shareManaged gives a directory below the managed root the group of Kafka and its mode.
func (k *Kafka) shareManaged(root *os.Root, name string) error {
	gid := k.fileGroup()
	mode := managedDirMode
	if gid < 0 {
		mode = 0o750
	}
	if gid >= 0 {
		if err := root.Chown(name, -1, gid); err != nil {
			return fmt.Errorf("giving %s the group of Kafka: %w", path.Join(root.Name(), name), err)
		}
	}
	if err := root.Chmod(name, mode); err != nil {
		return fmt.Errorf("chmod %s: %w", path.Join(root.Name(), name), err)
	}
	return nil
}

// writeManaged replaces a file below the managed directory atomically: a crash leaves the old or
// the new content, with mode 0640 and the group of Kafka.
func (k *Kafka) writeManaged(name string, data []byte) error {
	if err := agentcfg.ValidateManagedName(name); err != nil {
		return err
	}
	root, err := k.openManagedDir()
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if dir := path.Dir(name); dir != "." {
		if err := root.MkdirAll(dir, 0o750); err != nil {
			return err
		}
		for d := dir; d != "."; d = path.Dir(d) {
			if err := k.shareManaged(root, d); err != nil {
				return err
			}
		}
	}
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	tmp := path.Join(path.Dir(name), "."+path.Base(name)+"."+hex.EncodeToString(suffix))
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, managedFileMode)
	if err != nil {
		return err
	}
	defer func() { _ = root.Remove(tmp) }()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if gid := k.fileGroup(); gid >= 0 {
		if err := f.Chown(-1, gid); err != nil {
			_ = f.Close()
			return fmt.Errorf("giving %s the group of Kafka: %w", name, err)
		}
	}
	if err := f.Chmod(managedFileMode); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return root.Rename(tmp, name)
}

// WriteFiles writes files below the managed directory, decrypting sealed content with open, and
// removes the files no longer wanted. Every name and every content is checked before anything is
// written.
func (k *Kafka) WriteFiles(files []*agentv1.ManagedFile, remove []string, open func([]byte) ([]byte, error)) (string, error) {
	type file struct {
		name string
		data []byte
	}
	out := make([]file, 0, len(files))
	for _, f := range files {
		name := f.GetName()
		if err := checkManagedName(name); err != nil {
			return "", err
		}
		var data []byte
		switch c := f.GetContent().(type) {
		case *agentv1.ManagedFile_Plain:
			data = c.Plain
		case *agentv1.ManagedFile_Sealed:
			plain, err := open(c.Sealed)
			if err != nil {
				return "", fmt.Errorf("file %s: %w", name, err)
			}
			data = plain
		default:
			return "", fmt.Errorf("file %s has no content", name)
		}
		if len(data) > maxManagedFile {
			return "", fmt.Errorf("file %s has %d bytes; at most %d are allowed", name, len(data), maxManagedFile)
		}
		out = append(out, file{name, data})
	}
	for _, name := range remove {
		if err := checkManagedName(name); err != nil {
			return "", err
		}
	}
	for _, f := range out {
		if err := k.writeManaged(f.name, f.data); err != nil {
			return "", fmt.Errorf("writing %s: %w", f.name, err)
		}
	}
	removed := 0
	if len(remove) > 0 {
		root, err := k.openManagedDir()
		if err != nil {
			return "", err
		}
		defer func() { _ = root.Close() }()
		for _, name := range remove {
			switch err := root.Remove(name); {
			case err == nil:
				removed++
			case !errors.Is(err, fs.ErrNotExist):
				return "", fmt.Errorf("removing %s: %w", name, err)
			}
		}
	}
	return fmt.Sprintf("wrote %d and removed %d file(s) in %s", len(out), removed, k.managedDir()), nil
}

// checkManagedName allows the names of WriteFiles: valid names other than the files the agent
// writes itself.
func checkManagedName(name string) error {
	if err := agentcfg.ValidateManagedName(name); err != nil {
		return err
	}
	if reservedFiles[name] {
		return fmt.Errorf("%s is the logging configuration that brokerium-agent writes itself", name)
	}
	return nil
}
