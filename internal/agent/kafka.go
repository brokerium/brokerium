// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/agenthost"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

var versionRe = regexp.MustCompile(`^\d+\.\d+\.\d+$`)

// Kafka manages the local Kafka installation and process of a node.
type Kafka struct {
	cfg Config
	log *slog.Logger
	// root agents write the Kafka unit themselves. Agents without root control the unit of the
	// installer through sudo and reach the Kafka directories through the kafka group.
	root      bool
	run       runFunc
	systemctl string
	unitFile  string
	// proc is the proc file system the agent finds Kafka processes in, host the root of the host
	// for the other host facts.
	proc fs.FS
	host fs.FS

	mu       sync.Mutex
	cmd      *exec.Cmd
	done     chan struct{}
	lastExit string
	state    nodeState
	usageAt  time.Time
	usage    map[string]int64
	// group is the group of managed files, looked up once.
	group     int
	groupOnce sync.Once

	javaAt time.Time
	java   string
	// hostFacts were read last by refreshFacts, which reads them again after factsRetry when the
	// Kafka JVM was not up yet.
	hostFacts  *agentv1.HostFacts
	factsRetry time.Duration
	// takeover mirrors state.Takeover for readers that do not hold mu.
	takeover atomic.Pointer[takeoverState]
}

type nodeState struct {
	ActiveVersion string            `json:"activeVersion"`
	Installed     map[string]string `json:"installed"`
	HeapOpts      string            `json:"heapOpts"`
	KafkaOpts     string            `json:"kafkaOpts,omitempty"`
	Logging       *logLimits        `json:"logging,omitempty"`
	Artifacts     []artifact        `json:"artifacts,omitempty"`
	Running       bool              `json:"running"`
	Takeover      *takeoverState    `json:"takeover,omitempty"`
}

func newKafka(cfg Config) *Kafka {
	cfg.setDefaults()
	k := &Kafka{cfg: cfg, log: slog.New(slog.DiscardHandler), state: nodeState{Installed: map[string]string{}}, root: os.Geteuid() == 0,
		run: runCommand, systemctl: lookSystemctl(), unitFile: filepath.Join(agenthost.UnitDir, kafkaUnit), proc: os.DirFS("/proc"),
		host: os.DirFS("/"), factsRetry: 30 * time.Second}
	if raw, err := os.ReadFile(k.statePath()); err == nil {
		_ = json.Unmarshal(raw, &k.state)
	}
	if k.state.Installed == nil {
		k.state.Installed = map[string]string{}
	}
	k.takeover.Store(k.state.Takeover)
	// A node that was taken over runs the release from the directory of the agent.
	if v := detectVersion(cfg.Preinstalled); v != "" && k.state.Takeover == nil {
		k.state.Installed[v] = cfg.Preinstalled
		if k.state.ActiveVersion == "" {
			k.state.ActiveVersion = v
		}
	}
	return k
}

func (k *Kafka) statePath() string { return filepath.Join(k.cfg.DataDir, "state.json") }

func (k *Kafka) configPath() string {
	if k.Adopted() {
		return k.cfg.KafkaConfig
	}
	return k.ownConfigPath()
}

// errAdopted refuses changes that belong to the operator of an adopted node.
var errAdopted = errors.New("this node was adopted with --kafka-config; its configuration and storage are managed outside Brokerium")

// Adopted reports whether the node runs with an operator-owned configuration: it was adopted and
// not taken over.
func (k *Kafka) Adopted() bool { return k.cfg.KafkaConfig != "" && k.takenOver() == nil }

func (k *Kafka) saveState() {
	raw, _ := json.MarshalIndent(k.state, "", "  ")
	_ = os.WriteFile(k.statePath(), raw, 0o600)
}

// detectVersion reads the Kafka version of an installation from its kafka-clients jar.
func detectVersion(home string) string {
	if home == "" {
		return ""
	}
	matches, _ := filepath.Glob(filepath.Join(home, "libs", "kafka-clients-*.jar"))
	for _, m := range matches {
		v := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(m), "kafka-clients-"), ".jar")
		if versionRe.MatchString(v) {
			return v
		}
	}
	return ""
}

func (k *Kafka) home(version string) (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if version == "" {
		version = k.state.ActiveVersion
	}
	h, ok := k.state.Installed[version]
	if !ok {
		return "", fmt.Errorf("kafka %s is not installed", version)
	}
	return h, nil
}

// Install makes a Kafka release available, verifying the SHA-512 published by Apache. own
// installs it into the Kafka directory of the agent even when the release is the operator's
// installation of an adopted node, which the node keeps running until SwitchUnit.
func (k *Kafka) Install(ctx context.Context, version, mirror string, own bool) (string, error) {
	if !versionRe.MatchString(version) {
		return "", fmt.Errorf("invalid version %q", version)
	}
	dest := filepath.Join(k.cfg.KafkaDir, version)
	k.mu.Lock()
	h, ok := k.state.Installed[version]
	k.mu.Unlock()
	switch {
	case own && k.cfg.Preinstalled != "" && filepath.Clean(k.cfg.Preinstalled) == dest:
		return "", fmt.Errorf("the operator's Kafka installation is %s, the directory of the agent for Kafka %s: "+
			"run the install command with another BROKERIUM_AGENT_KAFKA_DIR", dest, version)
	case own && detectVersion(dest) == version:
		return "already installed at " + dest, nil
	case ok && (!own || h == dest):
		return "already installed at " + h, nil
	}
	file, archives, sumURLs := release(version, mirror)
	want, err := fetchSHA512(ctx, sumURLs, stallTimeout)
	if err != nil {
		return "", err
	}
	tmp := filepath.Join(k.cfg.KafkaDir, ".download-"+version)
	_ = os.RemoveAll(tmp)
	if err := os.MkdirAll(tmp, 0o755); err != nil { //nolint:gosec // releases must be readable by the kafka account
		return "", err
	}
	defer os.RemoveAll(tmp)
	archive := filepath.Join(tmp, file)
	var lastErr error
	for _, u := range archives {
		lastErr = download(ctx, u, archive, stallTimeout)
		if lastErr == nil {
			break
		}
	}
	if lastErr != nil {
		return "", fmt.Errorf("downloading %s: %w", file, lastErr)
	}
	got, err := fileSHA512(archive)
	if err != nil {
		return "", err
	}
	if !strings.EqualFold(got, want) {
		return "", fmt.Errorf("checksum mismatch for %s", file)
	}
	_ = os.RemoveAll(dest)
	if err := extractTarGz(archive, dest); err != nil {
		return "", err
	}
	if detectVersion(dest) != version {
		return "", fmt.Errorf("extracted archive does not contain Kafka %s", version)
	}
	k.mu.Lock()
	if _, ok := k.state.Installed[version]; !ok || !own {
		k.state.Installed[version] = dest
	}
	if k.state.ActiveVersion == "" {
		// The first release on a fresh host is what formatting and the first start use.
		k.state.ActiveVersion = version
	}
	k.saveState()
	k.mu.Unlock()
	return "installed " + version + " to " + dest + " (sha512 verified)", nil
}

// release names the archive of a Kafka release and lists the URLs of the archive, the mirror
// first, and of its SHA-512 checksum, which only Apache publishes. A mirror has the layout of the
// Apache mirrors: <mirror>/<version>/kafka_2.13-<version>.tgz.
func release(version, mirror string) (file string, archives, checksums []string) {
	file = fmt.Sprintf("kafka_2.13-%s.tgz", version)
	bases := []string{"https://dlcdn.apache.org/kafka", "https://downloads.apache.org/kafka", "https://archive.apache.org/dist/kafka"}
	if mirror != "" {
		bases = append([]string{strings.TrimRight(mirror, "/")}, bases...)
	}
	for _, b := range bases {
		archives = append(archives, fmt.Sprintf("%s/%s/%s", b, version, file))
	}
	checksums = []string{
		fmt.Sprintf("https://downloads.apache.org/kafka/%s/%s.sha512", version, file),
		fmt.Sprintf("https://archive.apache.org/dist/kafka/%s/%s.sha512", version, file),
	}
	return file, archives, checksums
}

// stallTimeout is how long a download may receive no data before the agent gives up on the
// mirror and tries the next one.
const stallTimeout = time.Minute

var errStalled = errors.New("no data received")

// fetch starts a GET request that fails when no data arrives for the stall duration, also
// while it waits for the response. The caller closes the body.
func fetch(ctx context.Context, url string, stall time.Duration) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(stall, func() { cancel(fmt.Errorf("%s: %w for %s", url, errStalled, stall)) })
	fail := func(err error) (io.ReadCloser, error) {
		timer.Stop()
		cancel(nil)
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fail(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fail(stallCause(ctx, err))
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return fail(fmt.Errorf("%s: HTTP %d", url, resp.StatusCode))
	}
	return &watchedBody{body: resp.Body, ctx: ctx, cancel: cancel, timer: timer, stall: stall}, nil
}

// stallCause reports a stall instead of the bare cancellation it caused.
func stallCause(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); errors.Is(cause, errStalled) {
		return cause
	}
	return err
}

// watchedBody restarts the stall timer whenever data arrives.
type watchedBody struct {
	body   io.ReadCloser
	ctx    context.Context
	cancel context.CancelCauseFunc
	timer  *time.Timer
	stall  time.Duration
}

func (w *watchedBody) Read(p []byte) (int, error) {
	n, err := w.body.Read(p)
	if n > 0 {
		w.timer.Reset(w.stall)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		err = stallCause(w.ctx, err)
	}
	return n, err
}

func (w *watchedBody) Close() error {
	w.timer.Stop()
	w.cancel(nil)
	return w.body.Close()
}

func fetchSHA512(ctx context.Context, urls []string, stall time.Duration) (string, error) {
	var lastErr error
	for _, u := range urls {
		body, err := fetch(ctx, u, stall)
		if err != nil {
			lastErr = err
			continue
		}
		data, err := io.ReadAll(io.LimitReader(body, 4096))
		_ = body.Close()
		if err != nil {
			lastErr = err
			continue
		}
		text := string(data)
		if i := strings.Index(text, ":"); i >= 0 {
			text = text[i+1:]
		}
		var hexOnly strings.Builder
		for _, r := range text {
			if strings.ContainsRune("0123456789abcdefABCDEF", r) {
				hexOnly.WriteRune(r)
			}
		}
		if hexOnly.Len() != 128 {
			lastErr = fmt.Errorf("%s: unexpected checksum format", u)
			continue
		}
		return strings.ToLower(hexOnly.String()), nil
	}
	return "", fmt.Errorf("fetching checksum: %w", lastErr)
}

func download(ctx context.Context, url, dest string, stall time.Duration) error {
	body, err := fetch(ctx, url, stall)
	if err != nil {
		return err
	}
	defer body.Close()
	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, body); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func fileSHA512(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha512.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// extractTarGz extracts an archive, stripping its top-level directory and refusing paths that
// escape the destination.
func extractTarGz(archive, dest string) error {
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		parts := strings.SplitN(h.Name, "/", 2)
		if len(parts) < 2 || parts[1] == "" {
			continue
		}
		target := filepath.Join(dest, filepath.Clean(parts[1]))
		if !strings.HasPrefix(target, filepath.Clean(dest)+string(os.PathSeparator)) {
			return fmt.Errorf("archive entry %q escapes the destination", h.Name)
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			perm := os.FileMode(0o644)
			if h.Mode&0o111 != 0 {
				perm = 0o755
			}
			out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
			if err != nil {
				return err
			}
			if _, err := io.Copy(out, io.LimitReader(tr, 2<<30)); err != nil {
				_ = out.Close()
				return err
			}
			_ = out.Close()
		}
	}
}

// WriteConfig replaces server.properties and the settings of the Kafka process: the heap,
// KAFKA_OPTS and the limits of its log files. They take effect at the next start. secret are the
// properties the server sealed; with them, only the group of Kafka reads server.properties.
func (k *Kafka) WriteConfig(c *agentv1.WriteConfig, secret map[string]string) error {
	path := k.ownConfigPath()
	switch {
	case c.GetTakeover() && !k.Adopted():
		return errNotAdopted
	case !c.GetTakeover() && k.Adopted():
		return errAdopted
	}
	props, heap := c.GetProperties(), c.GetHeapOpts()
	if err := agentcfg.Validate(props, heap); err != nil {
		return err
	}
	if err := agentcfg.Validate(secret, ""); err != nil {
		return fmt.Errorf("sealed %w", err)
	}
	for key := range secret {
		if _, ok := props[key]; ok {
			return fmt.Errorf("property %s is both plain and sealed", key)
		}
	}
	if err := k.checkKafkaOpts(c.GetKafkaOpts()); err != nil {
		return err
	}
	var limits *logLimits
	if l := c.GetLogging(); l != nil {
		if err := agentcfg.ValidateLogging(l.GetMaxAgeDays(), l.GetMaxFiles()); err != nil {
			return err
		}
		limits = &logLimits{MaxAgeDays: l.GetMaxAgeDays(), MaxFiles: l.GetMaxFiles()}
	}
	if dir := c.GetLogDir(); dir != "" && dir != k.logDir() {
		return fmt.Errorf("the Kafka log directory of this host is %s, not %s: run the install command with BROKERIUM_AGENT_KAFKA_LOG_DIR=%s to move it",
			k.logDir(), dir, dir)
	}
	all := maps.Clone(props)
	maps.Copy(all, secret)
	var b strings.Builder
	b.WriteString("# Managed by brokerium-agent; changes are overwritten.\n")
	for _, key := range slices.Sorted(maps.Keys(all)) {
		fmt.Fprintf(&b, "%s=%s\n", key, escapeProperty(all[key]))
	}
	if err := k.writeServerProperties(path, []byte(b.String()), len(secret) > 0); err != nil {
		return err
	}
	k.mu.Lock()
	k.state.HeapOpts, k.state.KafkaOpts, k.state.Logging = heap, c.GetKafkaOpts(), limits
	k.saveState()
	k.mu.Unlock()
	return nil
}

// writeServerProperties replaces server.properties atomically: readable for everyone, or with
// secrets for the group of Kafka only, like the managed files.
func (k *Kafka) writeServerProperties(path string, data []byte, secret bool) error {
	mode := os.FileMode(0o644)
	if secret {
		mode = managedFileMode
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if secret {
		if gid := k.fileGroup(); gid >= 0 {
			if err := tmp.Chown(-1, gid); err != nil {
				_ = tmp.Close()
				return fmt.Errorf("giving %s the group of Kafka: %w", path, err)
			}
		}
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// Format runs kafka-storage.sh format with --ignore-formatted. With SCRAM credentials the
// arguments go into a file that only the account of the agent reads, and the output leaves out
// the bootstrap records that hold them.
func (k *Kafka) Format(ctx context.Context, clusterID string, mode agentv1.FormatMode, initial string, scram []*agentv1.ScramCredential) (string, error) {
	if k.Adopted() {
		return "", errAdopted
	}
	home, err := k.home("")
	if err != nil {
		return "", err
	}
	for _, c := range scram {
		if err := agentcfg.ValidateScram(c.GetMechanism(), c.GetName(), c.GetPassword()); err != nil {
			return "", err
		}
	}
	args := formatArgs(clusterID, k.configPath(), mode, initial)
	if len(scram) > 0 {
		file, err := k.writeArgsFile(append(args, scramArgs(scram)...))
		if err != nil {
			return "", err
		}
		defer func() { _ = os.Remove(file) }()
		args = []string{"@" + file}
	}
	name := filepath.Join(home, "bin", "kafka-storage.sh")
	if k.unprivileged() {
		name, args = "/bin/sh", append([]string{"-c", `umask 0007 && exec "$0" "$@"`, name}, args...)
	}
	out, err := k.run(ctx, []string{"KAFKA_HEAP_OPTS=-Xmx256m"}, name, args...)
	if len(scram) > 0 {
		out = withoutCredentials(out)
	}
	if err != nil {
		return strings.TrimSpace(string(out)), err
	}
	for _, dir := range k.storageDirs() {
		switch {
		case k.unprivileged():
			if err := shareWithGroup(dir); err != nil {
				return strings.TrimSpace(string(out)), fmt.Errorf("opening %s to the kafka group: %w", dir, err)
			}
		case k.cfg.Process == "systemd" && k.root:
			// The agent formats as root; the Kafka unit runs as the kafka account.
			if chown, cerr := k.run(ctx, nil, "chown", "-R", k.kafkaUser(), dir); cerr != nil {
				return strings.TrimSpace(string(chown)), fmt.Errorf("chown %s: %w", dir, cerr)
			}
		}
	}
	return strings.TrimSpace(string(out)), nil
}

// kafkaUser is the account the unit of an agent running as root runs Kafka as.
func (k *Kafka) kafkaUser() string {
	if k.cfg.KafkaUser == "" {
		return agenthost.KafkaAccount
	}
	return k.cfg.KafkaUser
}

// scramArgs are the --add-scram arguments of kafka-storage.sh format for SCRAM credentials.
func scramArgs(scram []*agentv1.ScramCredential) []string {
	var args []string
	for _, c := range scram {
		args = append(args, "--add-scram", fmt.Sprintf("%s=[name=%s,password=%s]", c.GetMechanism(), c.GetName(), c.GetPassword()))
	}
	return args
}

// writeArgsFile writes an argument file of kafka-storage.sh, one argument per line, readable for
// the account of the agent only, and returns its path.
func (k *Kafka) writeArgsFile(args []string) (string, error) {
	f, err := os.CreateTemp(k.cfg.DataDir, ".format-*.args")
	if err != nil {
		return "", err
	}
	if _, err := f.WriteString(strings.Join(args, "\n") + "\n"); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// withoutCredentials drops the lines of the output of kafka-storage.sh format that print the
// bootstrap records with the salted SCRAM credentials.
func withoutCredentials(out []byte) []byte {
	var kept []string
	for _, line := range strings.Split(string(out), "\n") {
		if strings.Contains(line, "UserScramCredentialRecord") {
			line = "Bootstrap metadata with SCRAM credentials (not shown)"
		}
		kept = append(kept, line)
	}
	return []byte(strings.Join(kept, "\n"))
}

// formatArgs builds the kafka-storage.sh format arguments. The cluster id is joined with "=" so
// that an id starting with "-" is not read as an option.
func formatArgs(clusterID, config string, mode agentv1.FormatMode, initial string) []string {
	args := []string{"format", "--cluster-id=" + clusterID, "--config", config, "--ignore-formatted"}
	switch mode {
	case agentv1.FormatMode_FORMAT_MODE_INITIAL:
		args = append(args, "--initial-controllers", initial)
	case agentv1.FormatMode_FORMAT_MODE_STANDALONE:
		args = append(args, "--standalone")
	case agentv1.FormatMode_FORMAT_MODE_JOIN:
		args = append(args, "--no-initial-controllers")
	}
	return args
}

// Start launches Kafka as a child process (or through systemd).
func (k *Kafka) Start(version string) error {
	if version != "" {
		if _, err := k.home(version); err != nil {
			return err
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if version != "" {
		k.state.ActiveVersion = version
	}
	home, ok := k.state.Installed[k.state.ActiveVersion]
	if !ok {
		return fmt.Errorf("kafka %s is not installed", k.state.ActiveVersion)
	}
	if k.cfg.Process == "systemd" {
		if !k.root {
			if err := k.startUnit(k.state.ActiveVersion, home); err != nil {
				return err
			}
			k.setAutostart(true)
			return nil
		}
		if err := k.writeUnit(k.state.ActiveVersion, home); err != nil {
			return err
		}
		k.state.Running = true
		k.saveState()
		if err := k.controlUnit("restart"); err != nil {
			return err
		}
		k.setAutostart(true)
		return nil
	}
	if k.cmd != nil {
		return nil
	}
	env, err := k.kafkaEnv(k.state.ActiveVersion)
	if err != nil {
		return err
	}
	_ = os.MkdirAll(k.logDir(), 0o755)
	out, err := os.Create(filepath.Join(k.cfg.DataDir, "kafka.out"))
	if err != nil {
		return err
	}
	cmd := exec.Command(filepath.Join(home, "bin", "kafka-server-start.sh"), k.configPath()) //nolint:gosec // the installed Kafka release
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_ = out.Close()
		return err
	}
	done := make(chan struct{})
	k.cmd, k.done = cmd, done
	k.state.Running = true
	k.saveState()
	go func() {
		err := cmd.Wait()
		_ = out.Close()
		k.mu.Lock()
		if err != nil {
			k.lastExit = err.Error()
		} else {
			k.lastExit = "exited normally"
		}
		if k.cmd == cmd {
			k.cmd = nil
		}
		k.mu.Unlock()
		close(done)
	}()
	return nil
}

// Stop shuts Kafka down gracefully (controlled shutdown), killing it after the timeout, and
// records that it should stay stopped.
func (k *Kafka) Stop(timeout time.Duration) error { return k.stop(timeout, false) }

// Shutdown stops a child-process Kafka because the agent itself exits; it starts again with
// the agent. Under systemd Kafka does not depend on the agent and keeps running.
func (k *Kafka) Shutdown(timeout time.Duration) error {
	if k.cfg.Process == "systemd" {
		return nil
	}
	return k.stop(timeout, true)
}

func (k *Kafka) stop(timeout time.Duration, keepDesired bool) error {
	k.mu.Lock()
	if k.cfg.Process == "systemd" {
		k.state.Running = false
		k.saveState()
		k.mu.Unlock()
		// Disabled first: a reboot must not start a node that Brokerium stopped.
		k.setAutostart(false)
		return k.controlUnit("stop")
	}
	cmd, done := k.cmd, k.done
	if !keepDesired {
		k.state.Running = false
		k.saveState()
	}
	k.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-done
		return fmt.Errorf("kafka did not stop within %s and was killed", timeout)
	}
}

// Wipe deletes the contents of every data directory and of the metadata directory after stopping
// Kafka.
func (k *Kafka) Wipe(confirm, nodeName string) error {
	if confirm != nodeName || nodeName == "" {
		return errors.New("wipe requires confirm to equal the node name")
	}
	if k.Adopted() {
		return errAdopted
	}
	if err := k.Stop(2 * time.Minute); err != nil {
		return err
	}
	for _, dir := range k.storageDirs() {
		entries, err := os.ReadDir(dir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		for _, e := range entries {
			if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
				if k.unprivileged() && errors.Is(err, fs.ErrPermission) {
					return fmt.Errorf("%w: the agent deletes Kafka data through the kafka group; run the install script again to give the group access to %s",
						err, dir)
				}
				return err
			}
		}
	}
	k.mu.Lock()
	k.usageAt = time.Time{}
	k.mu.Unlock()
	return nil
}

// Status reports the node state.
func (k *Kafka) Status() *agentv1.NodeStatus {
	host, _ := os.Hostname()
	k.mu.Lock()
	st := &agentv1.NodeStatus{ActiveVersion: k.state.ActiveVersion, Hostname: host, LastExit: k.lastExit}
	if k.cmd != nil && k.cmd.Process != nil {
		st.Running, st.Pid = true, int64(k.cmd.Process.Pid)
	}
	for v := range k.state.Installed {
		st.InstalledVersions = append(st.InstalledVersions, v)
	}
	systemd := k.cfg.Process == "systemd"
	artifacts := slices.Clone(k.state.Artifacts)
	logging := k.state.Logging
	k.mu.Unlock()
	if systemd {
		_, err := k.run(context.Background(), nil, k.systemctl, "is-active", "--quiet", kafkaUnit)
		st.Running = err == nil
		st.Pid = k.mainPID()
	}
	sort.Strings(st.InstalledVersions)
	st.KafkaDataDir = k.dataDir()
	st.Paths = k.paths()
	st.Meta = readMeta(filepath.Join(k.metaDir(), "meta.properties"))
	st.ProcessRoles = readProperty(k.configPath(), "process.roles")
	st.Directories = k.directories()
	for i, d := range st.Directories {
		st.DataBytes += d.GetUsedBytes()
		if i == 0 || d.GetFreeBytes() < st.DiskFreeBytes {
			st.DiskFreeBytes = d.GetFreeBytes()
		}
	}
	st.JavaVersion = k.javaVersion()
	st.Adopted = k.Adopted()
	st.KafkaProcess, st.ForeignKafka = procFS{k.proc}.kafkaProcesses(int(st.Pid))
	for _, a := range artifacts {
		st.Artifacts = append(st.Artifacts, &agentv1.InstalledArtifact{Kind: a.Kind, Version: a.Version, Path: a.Path, Sha256: a.SHA256})
	}
	if logging != nil && !st.Adopted {
		st.Logging = &agentv1.KafkaLogging{MaxAgeDays: logging.MaxAgeDays, MaxFiles: logging.MaxFiles}
	}
	return st
}

var javaVersionRe = regexp.MustCompile(`version "([^"]+)"`)

// javaVersion reports the runtime the Kafka scripts pick (JAVA_HOME first, then PATH). It is
// read again with the host facts, so a Java update shows up without restarting the agent.
func (k *Kafka) javaVersion() string {
	k.mu.Lock()
	cached, at := k.java, k.javaAt
	k.mu.Unlock()
	if !at.IsZero() && time.Since(at) < factsInterval {
		return cached
	}
	return k.readJavaVersion()
}

// readJavaVersion runs java -version.
func (k *Kafka) readJavaVersion() string {
	bin := "java"
	if home := os.Getenv("JAVA_HOME"); home != "" {
		bin = filepath.Join(home, "bin", "java")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var java string
	if out, err := exec.CommandContext(ctx, bin, "-version").CombinedOutput(); err == nil { //nolint:gosec // the Java runtime the Kafka scripts use
		java = parseJavaVersion(string(out))
	}
	k.mu.Lock()
	k.java, k.javaAt = java, time.Now()
	k.mu.Unlock()
	return java
}

func parseJavaVersion(out string) string {
	if m := javaVersionRe.FindStringSubmatch(out); m != nil {
		return m[1]
	}
	return ""
}

func readMeta(path string) *agentv1.MetaProperties {
	f, err := os.Open(path)
	if err != nil {
		return &agentv1.MetaProperties{}
	}
	defer f.Close()
	m := &agentv1.MetaProperties{Formatted: true}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key, value, ok := strings.Cut(sc.Text(), "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "cluster.id":
			m.ClusterId = strings.TrimSpace(value)
		case "node.id":
			id, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 32)
			m.NodeId = int32(id)
		case "directory.id":
			m.DirectoryId = strings.TrimSpace(value)
		}
	}
	return m
}

func readProperty(path, name string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if key, value, ok := strings.Cut(line, "="); ok && strings.TrimSpace(key) == name {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// Resume starts Kafka after an agent or host restart if it was running before. Kafka under
// systemd outlives agent restarts, and its enabled unit starts with the host, so the unit starts
// only when it is not active: after a reboot of a host whose unit is not enabled, for example
// because the sudo rules for autostart are missing.
func (k *Kafka) Resume() error {
	k.mu.Lock()
	running, systemd := k.state.Running, k.cfg.Process == "systemd"
	k.mu.Unlock()
	if !running {
		return nil
	}
	if _, err := os.Stat(k.configPath()); err != nil {
		return nil
	}
	if systemd {
		if _, err := k.run(context.Background(), nil, k.systemctl, "is-active", "--quiet", kafkaUnit); err == nil {
			return nil
		}
	}
	return k.Start("")
}
