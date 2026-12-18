// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/agentseal"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// takeoverState records that Kafka of an adopted node moved to brokerium-kafka.service (ADR 0028):
// the agent writes its configuration and runs the release from its own directory, while the data
// directories of the operator's configuration stay where they are.
type takeoverState struct {
	// Unit is the operator's unit that ran Kafka before; empty when brokerium-kafka.service did.
	Unit        string   `json:"unit,omitempty"`
	DataDirs    []string `json:"dataDirs"`
	MetadataDir string   `json:"metadataDir,omitempty"`
}

// errNotAdopted refuses the takeover commands on nodes that run with the configuration of the agent.
var errNotAdopted = errors.New("this node runs with the configuration of brokerium-agent; only adopted nodes are taken over")

// takenOver is the takeover of an adopted node; nil before it and on other nodes.
func (k *Kafka) takenOver() *takeoverState { return k.takeover.Load() }

// ownConfigPath is the server.properties the agent writes.
func (k *Kafka) ownConfigPath() string { return filepath.Join(k.cfg.DataDir, "server.properties") }

// secretWords mark the names of properties, variables and system properties that hold secrets.
var secretWords = []string{"password", "secret", "jaas", "credential", "private"}

func secretName(name string) bool {
	n := strings.ToLower(name)
	return strings.HasSuffix(n, ".key") || strings.HasSuffix(n, "_key") ||
		slices.ContainsFunc(secretWords, func(w string) bool { return strings.Contains(n, w) })
}

// secretValue replaces the values that InspectKafka leaves out.
const secretValue = "(secret)"

// redactOption leaves out the value of a system property that holds a secret, as in
// -Djavax.net.ssl.keyStorePassword=....
func redactOption(opt string) string {
	name, _, ok := strings.Cut(strings.TrimPrefix(opt, "-D"), "=")
	if ok && strings.HasPrefix(opt, "-D") && secretName(name) {
		return "-D" + name + "=" + secretValue
	}
	return opt
}

func redactOptions(opts string) string {
	fields := strings.Fields(opts)
	for i, f := range fields {
		fields[i] = redactOption(f)
	}
	return strings.Join(fields, " ")
}

// redactAssignment leaves out the value of an environment variable that holds a secret and the
// secrets among the options in the value of the others.
func redactAssignment(kv string) string {
	name, value, _ := strings.Cut(kv, "=")
	if secretName(name) {
		return name + "=" + secretValue
	}
	return name + "=" + redactOptions(value)
}

// Inspect reads how the operator runs Kafka on an adopted node and changes nothing. The
// properties that hold secrets are sealed for the key of the server, or left out without one.
func (k *Kafka) Inspect(ctx context.Context, c *agentv1.InspectKafka, nodeID string) (*agentv1.KafkaInspection, error) {
	if k.cfg.KafkaConfig == "" {
		return nil, errNotAdopted
	}
	if k.takenOver() != nil {
		return nil, errors.New("this node was taken over already; brokerium-agent writes its configuration")
	}
	if key := c.GetSealPublicKey(); len(key) != 0 && len(key) != agentseal.KeySize {
		return nil, fmt.Errorf("the seal key has %d bytes, not %d", len(key), agentseal.KeySize)
	}
	in := &agentv1.KafkaInspection{TakeoverUnit: k.cfg.TakeoverUnit, KafkaUser: k.kafkaUser(), Process: &agentv1.KafkaProcess{}}
	var execArgs []string
	if unit := cmp.Or(c.GetUnit(), k.cfg.TakeoverUnit); unit != "" {
		if err := agentcfg.ValidateTakeoverUnit(unit); err != nil {
			return nil, err
		}
		u, err := k.showUnit(ctx, unit)
		if err != nil {
			return nil, err
		}
		in.Unit = u
		execArgs = strings.Fields(u.GetExecStart())
	}
	procs := procFS{k.proc}
	own, foreign := procs.kafkaProcesses(int(k.mainPID()))
	switch main := int(in.GetUnit().GetMainPid()); {
	case main > 0:
		for _, p := range foreign {
			if procs.descends(int(p.GetPid()), main) {
				in.Process = p
			}
		}
	case own.GetPid() > 0:
		in.Process, in.AgentUnit = own, true
	case len(foreign) == 1:
		in.Process = foreign[0]
	}
	pid := int(in.GetProcess().GetPid())
	var args []string
	if pid > 0 {
		args = procs.args(pid)
	}
	in.Jvm = jvmOptions(args)
	if env, err := procs.read(pid, "environ"); err == nil && pid > 0 {
		environOptions(in.Jvm, env)
	}
	path, overrides := kafkaArguments(args)
	if path == "" {
		path = propertiesArgument(execArgs)
	}
	path = cmp.Or(c.GetConfigPath(), path, k.cfg.KafkaConfig)
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("the server.properties %q of Kafka is not an absolute path", path)
	}
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("reading the server.properties of Kafka: %w; brokerium-agent reads it as a member of the kafka group", err)
	}
	sum := sha256.Sum256(raw)
	in.ConfigPath, in.ConfigSha256 = filepath.Clean(path), hex.EncodeToString(sum[:])
	props := parseProperties(string(raw))
	maps.Copy(props, overrides)
	secret := map[string]string{}
	for name, value := range props {
		if secretName(name) {
			secret[name] = value
			delete(props, name)
		}
	}
	in.Properties, in.SecretKeys = props, slices.Sorted(maps.Keys(secret))
	if key := c.GetSealPublicKey(); len(key) > 0 && len(secret) > 0 {
		plain, err := proto.Marshal(&agentv1.SecretProperties{Properties: secret})
		if err != nil {
			return nil, err
		}
		if in.SealedSecretProperties, err = agentseal.Seal(key, nodeID, plain); err != nil {
			return nil, err
		}
	}
	if dirs := agentcfg.ParseDirs(props["log.dirs"]); len(dirs) > 0 {
		in.DataDirs = dirs
	} else if dir := props["log.dir"]; dir != "" {
		in.DataDirs = []string{dir}
	}
	in.MetadataDir = props["metadata.log.dir"]
	in.KafkaHome = kafkaHome(args, execArgs)
	in.KafkaVersion = cmp.Or(in.GetProcess().GetVersion(), detectVersion(in.GetKafkaHome()))
	return in, nil
}

// showUnit reads a unit with systemctl show, which needs no privileges.
func (k *Kafka) showUnit(ctx context.Context, unit string) (*agentv1.KafkaUnit, error) {
	args := []string{"show", unit, "--no-pager"}
	for _, p := range []string{"ExecStart", "User", "Environment", "EnvironmentFiles", "FragmentPath", "ActiveState", "UnitFileState", "MainPID"} {
		args = append(args, "-p", p)
	}
	out, err := k.run(ctx, nil, k.systemctl, args...)
	if err != nil {
		return nil, fmt.Errorf("systemctl show %s: %w: %s", unit, err, strings.TrimSpace(string(out)))
	}
	u := parseUnit(string(out))
	u.Name = unit
	if u.GetFragmentPath() == "" {
		return nil, fmt.Errorf("systemd knows no unit %s (BROKERIUM_AGENT_TAKEOVER_UNIT)", unit)
	}
	return u, nil
}

// parseUnit reads the properties of systemctl show.
func parseUnit(out string) *agentv1.KafkaUnit {
	u := &agentv1.KafkaUnit{}
	for line := range strings.Lines(out) {
		key, value, ok := strings.Cut(strings.TrimRight(line, "\n"), "=")
		if !ok {
			continue
		}
		switch key {
		case "ExecStart":
			if _, argv, ok := strings.Cut(value, "argv[]="); ok {
				u.ExecStart, _, _ = strings.Cut(argv, " ;")
			}
		case "User":
			u.User = value
		case "Environment":
			for _, kv := range splitWords(value) {
				u.Environment = append(u.Environment, redactAssignment(kv))
			}
		case "EnvironmentFiles":
			if file, _, _ := strings.Cut(value, " ("); file != "" {
				u.EnvironmentFiles = append(u.EnvironmentFiles, file)
			}
		case "FragmentPath":
			u.FragmentPath = value
		case "ActiveState":
			u.ActiveState = value
		case "UnitFileState":
			u.UnitFileState = value
		case "MainPID":
			u.MainPid, _ = strconv.ParseInt(value, 10, 64)
		}
	}
	return u
}

// splitWords splits a list of systemd words: separated by spaces, double quotes around words with
// spaces and backslash escapes.
func splitWords(s string) []string {
	var out []string
	var w strings.Builder
	quoted, inWord := false, false
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\\' && i+1 < len(s):
			i++
			w.WriteByte(s[i])
			inWord = true
		case c == '"':
			quoted, inWord = !quoted, true
		case c == ' ' && !quoted:
			if inWord {
				out = append(out, w.String())
				w.Reset()
				inWord = false
			}
		default:
			w.WriteByte(c)
			inWord = true
		}
	}
	if inWord {
		out = append(out, w.String())
	}
	return out
}

// kafkaArguments are the arguments of kafka.Kafka in a command line: the server.properties and
// the --override options.
func kafkaArguments(args []string) (path string, overrides map[string]string) {
	i := slices.Index(args, kafkaMainClass)
	if i < 0 || mainClass(args) != kafkaMainClass || i+1 >= len(args) {
		return "", nil
	}
	overrides = map[string]string{}
	for j := i + 2; j+1 < len(args); j++ {
		if args[j] == "--override" {
			if key, value, ok := strings.Cut(args[j+1], "="); ok {
				overrides[key] = value
			}
			j++
		}
	}
	return args[i+1], overrides
}

// propertiesArgument is the last argument of ExecStart that names a properties file.
func propertiesArgument(args []string) string {
	for i := len(args) - 1; i > 0; i-- {
		if strings.HasSuffix(args[i], ".properties") {
			return args[i]
		}
	}
	return ""
}

// kafkaHome is the installation of a Kafka process: the parent of the libs directory in its class
// path, else of the bin directory of ExecStart.
func kafkaHome(args, execArgs []string) string {
	for entry := range strings.SplitSeq(classpath(args), ":") {
		if dir := filepath.Dir(entry); filepath.Base(dir) == "libs" && filepath.IsAbs(dir) {
			return filepath.Dir(dir)
		}
	}
	if len(execArgs) > 0 && filepath.Base(filepath.Dir(execArgs[0])) == "bin" {
		return filepath.Dir(filepath.Dir(execArgs[0]))
	}
	return ""
}

// jvmOptions splits the command line of a Kafka JVM the way kafka-run-class.sh assembles it:
// java $KAFKA_HEAP_OPTS $KAFKA_JVM_PERFORMANCE_OPTS $KAFKA_GC_LOG_OPTS $KAFKA_JMX_OPTS
// $KAFKA_LOG4J_OPTS -cp <class path> $KAFKA_OPTS kafka.Kafka <server.properties>.
func jvmOptions(args []string) *agentv1.JvmOptions {
	o := &agentv1.JvmOptions{}
	if len(args) == 0 {
		return o
	}
	o.Java = args[0]
	var heap, perf, opts []string
	afterClasspath := false
loop:
	for i := 1; i < len(args); i++ {
		a := args[i]
		switch {
		case a == kafkaMainClass:
			break loop
		case a == "-cp" || a == "-classpath" || a == "--class-path":
			i++
			afterClasspath = true
		case strings.HasPrefix(a, "--class-path="):
			afterClasspath = true
		case afterClasspath:
			opts = append(opts, redactOption(a))
		case strings.HasPrefix(a, "-Xmx") || strings.HasPrefix(a, "-Xms"):
			heap = append(heap, a)
		case otherOption(a):
			o.Other = append(o.Other, redactOption(a))
		case javaValueOptions[a] && i+1 < len(args):
			perf = append(perf, a, args[i+1])
			i++
		default:
			perf = append(perf, redactOption(a))
		}
	}
	o.HeapOpts, o.PerformanceOpts, o.KafkaOpts = strings.Join(heap, " "), strings.Join(perf, " "), strings.Join(opts, " ")
	o.JavaAgents = javaAgents(o.KafkaOpts)
	return o
}

// otherPrefixes start the options of kafka-run-class.sh for GC logging, JMX and the logging
// configuration.
var otherPrefixes = []string{"-Xlog:gc", "-Xloggc:", "-verbose:gc", "-XX:+PrintGC", "-XX:+UseGCLogFileRotation",
	"-XX:NumberOfGCLogFiles=", "-XX:GCLogFileSize=", "-Dcom.sun.management.jmxremote", "-Djava.rmi.server.hostname=",
	"-Dkafka.logs.dir=", "-Dlog4j.configuration=", "-Dlog4j2.configurationFile="}

func otherOption(a string) bool {
	return slices.ContainsFunc(otherPrefixes, func(p string) bool { return strings.HasPrefix(a, p) })
}

func javaAgents(opts string) []string {
	var out []string
	for _, f := range strings.Fields(opts) {
		if strings.HasPrefix(f, "-javaagent:") {
			out = append(out, f)
		}
	}
	return out
}

// environOptions takes the options from /proc/<pid>/environ of the process, which the agent reads
// when it runs as root or as the account of Kafka.
func environOptions(o *agentv1.JvmOptions, environ string) {
	env := map[string]string{}
	for _, kv := range strings.Split(environ, "\x00") {
		if name, value, ok := strings.Cut(kv, "="); ok {
			env[name] = value
		}
	}
	for name, field := range map[string]*string{"KAFKA_HEAP_OPTS": &o.HeapOpts, "KAFKA_OPTS": &o.KafkaOpts,
		"KAFKA_JVM_PERFORMANCE_OPTS": &o.PerformanceOpts} {
		if v, ok := env[name]; ok {
			*field = redactOptions(v)
			o.FromEnvironment = true
		}
	}
	o.JavaAgents = javaAgents(o.KafkaOpts)
}

// parseProperties reads a Java properties file: key=value, key:value or key value lines, # and !
// comments, lines continued with a backslash and backslash escapes. Values lose the trailing
// blanks that Kafka trims.
func parseProperties(data string) map[string]string {
	out := map[string]string{}
	var logical strings.Builder
	for line := range strings.Lines(strings.ReplaceAll(data, "\r\n", "\n")) {
		line = strings.TrimLeft(strings.TrimRight(line, "\r\n"), " \t\f")
		if logical.Len() == 0 && (line == "" || line[0] == '#' || line[0] == '!') {
			continue
		}
		if n := len(line) - len(strings.TrimRight(line, `\`)); n%2 == 1 {
			logical.WriteString(line[:len(line)-1])
			continue
		}
		logical.WriteString(line)
		key, value := splitProperty(logical.String())
		out[key] = value
		logical.Reset()
	}
	if logical.Len() > 0 {
		key, value := splitProperty(logical.String())
		out[key] = value
	}
	return out
}

// splitProperty splits a logical line at the first unescaped =, : or blank.
func splitProperty(line string) (key, value string) {
	i := 0
	for i < len(line) {
		c := line[i]
		if c == '\\' {
			i += 2
			continue
		}
		if c == '=' || c == ':' || c == ' ' || c == '\t' || c == '\f' {
			break
		}
		i++
	}
	key = unescapeProperty(line[:min(i, len(line))])
	rest := strings.TrimLeft(line[min(i, len(line)):], " \t\f")
	if rest != "" && (rest[0] == '=' || rest[0] == ':') {
		rest = strings.TrimLeft(rest[1:], " \t\f")
	}
	return key, strings.TrimRight(unescapeProperty(rest), " \t\f")
}

func unescapeProperty(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' || i+1 >= len(s) {
			b.WriteByte(s[i])
			continue
		}
		i++
		switch s[i] {
		case 't':
			b.WriteByte('\t')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 'f':
			b.WriteByte('\f')
		case 'u':
			if code, err := hex.DecodeString(s[i+1 : min(i+5, len(s))]); err == nil && len(code) == 2 {
				b.WriteRune(rune(uint16(code[0])<<8 | uint16(code[1])))
				i += 4
			} else {
				b.WriteByte('u')
			}
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// escapeProperty writes a value so that Java reads it back unchanged: backslashes doubled and a
// leading blank escaped.
func escapeProperty(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	if strings.HasPrefix(v, " ") {
		v = `\` + v
	}
	return v
}

// SwitchUnit moves Kafka of an adopted node from the operator's unit to brokerium-kafka.service, or
// back with rollback (ADR 0028). The node keeps the data directories of the operator's
// configuration; the agent writes its configuration and runs the release from its own directory.
func (k *Kafka) SwitchUnit(c *agentv1.SwitchUnit) error {
	if k.cfg.Process != "systemd" {
		return errors.New("a takeover needs brokerium-agent with Kafka as a systemd unit")
	}
	if k.cfg.KafkaConfig == "" {
		return errNotAdopted
	}
	if unit := c.GetUnit(); unit != "" && unit != k.cfg.TakeoverUnit {
		return fmt.Errorf("the install script lets brokerium-agent control %s, not %s: run it again with BROKERIUM_AGENT_TAKEOVER_UNIT=%s",
			cmp.Or(k.cfg.TakeoverUnit, "no unit of the operator"), unit, unit)
	}
	timeout := time.Duration(c.GetStopTimeoutSeconds()) * time.Second
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	if c.GetRollback() {
		return k.rollbackTakeover(c.GetUnit(), timeout)
	}
	if k.takenOver() != nil {
		return errors.New("this node was taken over already")
	}
	version := c.GetVersion()
	home := filepath.Join(k.cfg.KafkaDir, version)
	if !versionRe.MatchString(version) || detectVersion(home) != version {
		return fmt.Errorf("Kafka %q is not installed in %s: install it into the directory of the agent first", version, home)
	}
	if _, err := os.Stat(k.ownConfigPath()); err != nil {
		return fmt.Errorf("the configuration for brokerium-kafka.service is missing: %w", err)
	}
	t := &takeoverState{Unit: c.GetUnit(), DataDirs: slices.Clone(k.dataDirs()), MetadataDir: k.metadataDir()}
	if t.Unit != "" {
		if err := k.control("stop", t.Unit); err != nil {
			return err
		}
		if err := k.control("disable", t.Unit); err != nil {
			return err
		}
	} else if err := k.Stop(timeout); err != nil {
		return err
	}
	k.mu.Lock()
	k.state.Takeover, k.state.Installed[version] = t, home
	k.takeover.Store(t)
	k.saveState()
	k.mu.Unlock()
	return k.Start(version)
}

// rollbackTakeover stops brokerium-kafka.service and runs the node on the operator's unit and
// configuration again.
func (k *Kafka) rollbackTakeover(unit string, timeout time.Duration) error {
	stopped := k.Stop(timeout)
	k.mu.Lock()
	k.state.Takeover = nil
	k.takeover.Store(nil)
	// Adopted nodes get no WriteConfig but the one for the takeover.
	k.state.HeapOpts, k.state.KafkaOpts, k.state.Logging = "", "", nil
	if v := detectVersion(k.cfg.Preinstalled); v != "" {
		k.state.Installed[v], k.state.ActiveVersion = k.cfg.Preinstalled, v
	}
	k.saveState()
	k.mu.Unlock()
	if unit == "" {
		return errors.Join(stopped, k.Start(""))
	}
	enabled := k.control("enable", unit)
	return errors.Join(stopped, enabled, k.control("start", unit))
}
