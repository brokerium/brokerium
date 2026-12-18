// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/agentcfg"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// artifactFiles name the file of each kind of artifact for a version.
var artifactFiles = map[string]func(version string) string{
	"jmx-exporter": func(v string) string { return "jmx_prometheus_javaagent-" + v + ".jar" },
}

// Limits of artifact downloads: no mirror may take longer, or send a larger file.
const (
	artifactTimeout = 10 * time.Minute
	maxArtifactSize = 256 << 20
	maxArtifactURLs = 8
)

var sha256Re = regexp.MustCompile(`^[0-9a-f]{64}$`)

// artifact is an installed artifact in the agent state.
type artifact struct {
	Kind    string `json:"kind"`
	Version string `json:"version"`
	Path    string `json:"path"`
	SHA256  string `json:"sha256"`
}

func (k *Kafka) artifactPath(kind, version string) string {
	return filepath.Join(k.cfg.ArtifactsDir, kind, version, artifactFiles[kind](version))
}

// InstallArtifact downloads an artifact from the first URL that serves it, checks its SHA-256 and
// keeps it in the artifacts directory next to its other versions.
func (k *Kafka) InstallArtifact(ctx context.Context, a *agentv1.InstallArtifact) (string, error) {
	kind, version, want := a.GetKind(), a.GetVersion(), a.GetSha256()
	switch {
	case artifactFiles[kind] == nil:
		return "", fmt.Errorf("unknown artifact kind %q", kind)
	case !versionRe.MatchString(version):
		return "", fmt.Errorf("invalid version %q", version)
	case !sha256Re.MatchString(want):
		return "", errors.New("the SHA-256 must be 64 lowercase hex digits")
	case len(a.GetUrls()) == 0 || len(a.GetUrls()) > maxArtifactURLs:
		return "", fmt.Errorf("give 1 to %d download URLs", maxArtifactURLs)
	}
	for _, u := range a.GetUrls() {
		if p, err := url.Parse(u); err != nil || (p.Scheme != "https" && p.Scheme != "http") || p.Host == "" {
			return "", fmt.Errorf("download URL %q: use http or https", u)
		}
	}
	dest := k.artifactPath(kind, version)
	k.mu.Lock()
	for _, have := range k.state.Artifacts {
		if have.Kind == kind && have.Version == version && have.SHA256 == want {
			k.mu.Unlock()
			if fileSHA256(dest) == want {
				return "already installed at " + dest, nil
			}
			break
		}
	}
	k.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil { //nolint:gosec // Kafka loads artifacts as the kafka account
		return "", fmt.Errorf("%w; the artifacts directory %s must be writable for the agent: run the install command again", err, k.cfg.ArtifactsDir)
	}
	var errs []error
	for _, u := range a.GetUrls() {
		err := downloadArtifact(ctx, u, dest, want)
		if err == nil {
			k.mu.Lock()
			k.state.Artifacts = slices.DeleteFunc(k.state.Artifacts, func(x artifact) bool { return x.Kind == kind && x.Version == version })
			k.state.Artifacts = append(k.state.Artifacts, artifact{Kind: kind, Version: version, Path: dest, SHA256: want})
			k.saveState()
			k.mu.Unlock()
			return fmt.Sprintf("installed %s %s to %s (sha256 verified)", kind, version, dest), nil
		}
		errs = append(errs, err)
	}
	return "", fmt.Errorf("downloading %s %s: %w", kind, version, errors.Join(errs...))
}

// downloadArtifact fetches url into dest if its content has the SHA-256 want. The file appears
// only once complete.
func downloadArtifact(ctx context.Context, url, dest, want string) error {
	ctx, cancel := context.WithTimeout(ctx, artifactTimeout)
	defer cancel()
	body, err := fetch(ctx, url, stallTimeout)
	if err != nil {
		return err
	}
	defer body.Close()
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".download-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(body, maxArtifactSize+1))
	if err == nil && n > maxArtifactSize {
		err = fmt.Errorf("%s: larger than %d bytes", url, maxArtifactSize)
	}
	if err == nil && hex.EncodeToString(h.Sum(nil)) != want {
		err = fmt.Errorf("%s: checksum mismatch", url)
	}
	if err == nil {
		err = tmp.Chmod(0o644)
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), dest)
}

// fileSHA256 is the SHA-256 of a file, empty when it cannot be read.
func fileSHA256(path string) string {
	f, err := os.Open(path) //nolint:gosec // an artifact the agent installed
	if err != nil {
		return ""
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}

// RemoveArtifacts deletes the installed versions of a kind except those in keep and the one that
// KAFKA_OPTS uses.
func (k *Kafka) RemoveArtifacts(kind string, keep []string) (string, error) {
	if artifactFiles[kind] == nil {
		return "", fmt.Errorf("unknown artifact kind %q", kind)
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	var removed []string
	var errs []error
	k.state.Artifacts = slices.DeleteFunc(k.state.Artifacts, func(a artifact) bool {
		if a.Kind != kind || slices.Contains(keep, a.Version) || strings.Contains(k.state.KafkaOpts, "-javaagent:"+a.Path+"=") {
			return false
		}
		if err := os.RemoveAll(filepath.Dir(a.Path)); err != nil {
			errs = append(errs, err)
			return false
		}
		removed = append(removed, a.Version)
		return true
	})
	k.saveState()
	if err := errors.Join(errs...); err != nil {
		return "", err
	}
	if len(removed) == 0 {
		return "no " + kind + " artifact removed", nil
	}
	return fmt.Sprintf("removed %s %s", kind, strings.Join(removed, ", ")), nil
}

// checkKafkaOpts allows KAFKA_OPTS of the configuration rules whose javaagent is an installed
// artifact and whose configuration exists.
func (k *Kafka) checkKafkaOpts(opts string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.checkKafkaOptsLocked(opts)
}

// checkKafkaOptsLocked is checkKafkaOpts for a caller that holds k.mu.
func (k *Kafka) checkKafkaOptsLocked(opts string) error {
	if opts == "" {
		return nil
	}
	if err := agentcfg.ValidateKafkaOpts(opts, k.cfg.ArtifactsDir, k.managedDir()); err != nil {
		return err
	}
	jar, rest, _ := strings.Cut(strings.TrimPrefix(opts, "-javaagent:"), "=")
	if !slices.ContainsFunc(k.state.Artifacts, func(a artifact) bool { return a.Path == jar }) {
		return fmt.Errorf("KAFKA_OPTS: %s is not an installed artifact", jar)
	}
	config := rest[strings.LastIndex(rest, ":")+1:]
	if _, err := os.Stat(config); err != nil {
		return fmt.Errorf("KAFKA_OPTS: the javaagent configuration: %w", err)
	}
	return nil
}
