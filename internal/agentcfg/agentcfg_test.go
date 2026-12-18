// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agentcfg

import (
	"slices"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		props map[string]string
		heap  string
		ok    bool
	}{
		{"defaults", map[string]string{"node.id": "101", "listener.security.protocol.map": "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT"}, "-Xmx512m -Xms512m", true},
		{"jaas config", map[string]string{"listener.name.sasl.plain.sasl.jaas.config": `org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="a b;c";`}, "", true},
		{"heap in gigabytes", nil, "-Xms2G -Xmx2G", true},
		{"newline in a value", map[string]string{"log.dirs": "/var/lib/kafka\nauthorizer.class.name=x"}, "", false},
		{"newline in a key", map[string]string{"a\nb": "c"}, "", false},
		{"key with spaces", map[string]string{"log dirs": "/x"}, "", false},
		{"unit directive in the heap", nil, "-Xmx512m\nExecStartPre=/bin/sh -c id", false},
		{"other JVM option", nil, "-Xmx512m -XX:OnOutOfMemoryError=id", false},
		{"java agent", nil, "-javaagent:/tmp/a.jar", false},
		{"double space", nil, "-Xmx512m  -Xms512m", false},
		{"zero size", nil, "-Xmx0", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := Validate(tt.props, tt.heap); (err == nil) != tt.ok {
				t.Errorf("Validate() = %v, want ok=%v", err, tt.ok)
			}
		})
	}
}

func TestValidateHost(t *testing.T) {
	t.Parallel()
	tests := []struct {
		host string
		ok   bool
	}{
		{"kafka-17.example.com", true},
		{"Kafka-17", true},
		{"k", true},
		{"1kafka.example.com", true},
		{"broker.1", true},
		{"192.0.2.10", true},
		{"2001:db8::10", true},
		{"::1", true},
		{"", false},
		{"kafka_17", false},
		{"-kafka", false},
		{"kafka-", false},
		{"kafka..example.com", false},
		{"kafka.example.com.", false},
		{"kafka.example.com:9092", false},
		{"[2001:db8::10]", false},
		{"fe80::1%eth0", false},
		{"10.0.0.256", false},
		{"12345", false},
		{"kafka 17", false},
		{"kafka\n17", false},
		{strings.Repeat("a", 64) + ".example.com", false},
		{strings.Repeat(strings.Repeat("a", 60)+".", 4) + "com", true},
		{strings.Repeat(strings.Repeat("a", 62)+".", 4) + "com", false},
	}
	for _, tt := range tests {
		if err := ValidateHost(tt.host); (err == nil) != tt.ok {
			t.Errorf("ValidateHost(%q) = %v, want ok=%v", tt.host, err, tt.ok)
		}
	}
}

func TestValidateDataDir(t *testing.T) {
	t.Parallel()
	for dir, ok := range map[string]bool{"/var/lib/kafka/data": true, "/data/kafka-1": true, "/mnt/disk@2/kafka+logs:a": true,
		"": false, "data/kafka": false, "/data/a,/data/b": false, "/data/kafka 1": false, "/data/kafka\nx": false, "/data/ü": false} {
		if err := ValidateDataDir(dir); (err == nil) != ok {
			t.Errorf("ValidateDataDir(%q) = %v, want ok=%v", dir, err, ok)
		}
	}
}

func TestValidateDir(t *testing.T) {
	t.Parallel()
	for dir, ok := range map[string]bool{"/var/lib/kafka/data": true, "/data/kafka-1": true, "/mnt/disk@2/kafka+logs:a": true,
		"/": false, "": false, "data/kafka": false, "/data/kafka/": false, "/data//kafka": false, "/data/./kafka": false,
		"/data/../etc": false, "/data/..": false, "/data/a,/data/b": false, "/data/kafka 1": false, "/data/kafka\nx": false,
		"/" + strings.Repeat("d", 1024): false} {
		if err := ValidateDir(dir); (err == nil) != ok {
			t.Errorf("ValidateDir(%q) = %v, want ok=%v", dir, err, ok)
		}
	}
}

func TestParseDirs(t *testing.T) {
	t.Parallel()
	got := ParseDirs(" /data/1,/data/2 ,,/data/3")
	if strings.Join(got, "|") != "/data/1|/data/2|/data/3" {
		t.Errorf("ParseDirs = %q", got)
	}
	if ParseDirs("") != nil {
		t.Error("an empty list has directories")
	}
}

func TestValidateLayout(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		data     []string
		metadata string
		logs     string
		want     string
	}{
		{"one data directory", []string{"/var/lib/kafka/data"}, "", "/var/lib/brokerium-agent/logs", ""},
		{"JBOD with metadata and logs apart", []string{"/data/1", "/data/2"}, "/meta/kafka", "/var/log/kafka", ""},
		{"metadata in a data directory", []string{"/data/1", "/data/2"}, "/data/2", "", ""},
		{"no data directory", nil, "", "", "no Kafka data directory"},
		{"a relative data directory", []string{"data"}, "", "", "data directory"},
		{"the same data directory twice", []string{"/data/1", "/data/1"}, "", "", "overlap"},
		{"a data directory inside another", []string{"/data", "/data/2"}, "", "", "/data and /data/2 overlap"},
		{"metadata inside a data directory", []string{"/data/1"}, "/data/1/meta", "", "metadata directory /data/1/meta overlaps"},
		{"a data directory inside the metadata directory", []string{"/meta/data"}, "/meta", "", "overlaps"},
		{"an invalid metadata directory", []string{"/data/1"}, "/meta/../x", "", "metadata directory"},
		{"logs inside a data directory", []string{"/data/1"}, "", "/data/1/logs", "log directory /data/1/logs overlaps"},
		{"logs in the metadata directory", []string{"/data/1"}, "/meta", "/meta", "overlaps the Kafka data in /meta"},
		{"an invalid log directory", []string{"/data/1"}, "", "logs", "log directory"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateLayout(tt.data, tt.metadata, tt.logs)
			if (tt.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.want)) {
				t.Fatalf("ValidateLayout = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestHostPathsClean(t *testing.T) {
	t.Parallel()
	got := HostPaths{DataDirs: []string{" /data/1/ ", "", "/data/2//"}, MetadataDir: "/meta/", LogDir: " /logs", KafkaDir: "//"}.Clean()
	want := HostPaths{DataDirs: []string{"/data/1", "/data/2"}, MetadataDir: "/meta", LogDir: "/logs", KafkaDir: "/"}
	if !slices.Equal(got.DataDirs, want.DataDirs) || got.MetadataDir != want.MetadataDir || got.LogDir != want.LogDir ||
		got.KafkaDir != want.KafkaDir {
		t.Fatalf("Clean = %+v, want %+v", got, want)
	}
	if !(HostPaths{DataDirs: []string{""}}).Clean().Empty() || got.Empty() {
		t.Error("Empty")
	}
}

func TestHostPathsVariables(t *testing.T) {
	t.Parallel()
	got := HostPaths{DataDirs: []string{"/data/1", "/data/2"}, LogDir: "/var/log/kafka"}.Variables()
	want := []string{"BROKERIUM_AGENT_KAFKA_DATA_DIRS=/data/1,/data/2", "BROKERIUM_AGENT_KAFKA_LOG_DIR=/var/log/kafka"}
	if !slices.Equal(got, want) {
		t.Fatalf("Variables = %q, want %q", got, want)
	}
	if v := (HostPaths{}).Variables(); len(v) != 0 {
		t.Errorf("no directories: %q", v)
	}
}

func TestHostLayoutCheck(t *testing.T) {
	t.Parallel()
	tests := []struct {
		Name  string
		Paths HostPaths
		Want  string
	}{
		{"the defaults", HostPaths{}, ""},
		{"JBOD with every directory", HostPaths{DataDirs: []string{"/data/1", "/data/2"}, MetadataDir: "/meta/kafka",
			LogDir: "/var/log/kafka", KafkaDir: "/opt/kafka-releases"}, ""},
		{"the metadata directory in a data directory", HostPaths{DataDirs: []string{"/data/1", "/data/2"}, MetadataDir: "/data/2"}, ""},
		{"trailing slashes", HostPaths{DataDirs: []string{"/data/1/"}, LogDir: "/var/log/kafka/"}, ""},
		{"a log directory entry of the agent state", HostPaths{LogDir: "/var/lib/brokerium-agent/kafka-logs"}, ""},
		{"a relative data directory", HostPaths{DataDirs: []string{"data"}}, "data directory"},
		{"a parent part", HostPaths{DataDirs: []string{"/data/../etc"}}, "data directory"},
		{"a space", HostPaths{LogDir: "/kafka logs"}, "log directory"},
		{"the root", HostPaths{KafkaDir: "/"}, "the Kafka directory"},
		{"the same data directory twice", HostPaths{DataDirs: []string{"/data/1", "/data/1"}}, "data directories"},
		{"nested data directories", HostPaths{DataDirs: []string{"/data", "/data/2"}}, "data directories /data and /data/2 overlap"},
		{"the metadata directory inside a data directory", HostPaths{DataDirs: []string{"/data"}, MetadataDir: "/data/meta"},
			"the metadata directory /data/meta overlaps"},
		{"the log directory inside a data directory", HostPaths{DataDirs: []string{"/data"}, LogDir: "/data/logs"},
			"the log directory /data/logs overlaps"},
		{"the log directory in the metadata directory", HostPaths{MetadataDir: "/meta", LogDir: "/meta/logs"},
			"the log directory /meta/logs overlaps"},
		{"the releases inside a data directory", HostPaths{DataDirs: []string{"/data"}, KafkaDir: "/data/kafka"},
			"the Kafka directory /data/kafka overlaps"},
		{"a data directory inside the releases", HostPaths{DataDirs: []string{"/opt/brokerium/kafka/data"}},
			"the Kafka directory /opt/brokerium/kafka overlaps"},
		{"the releases around the log directory", HostPaths{LogDir: "/srv/kafka/logs", KafkaDir: "/srv/kafka"},
			"the log directory /srv/kafka/logs and the Kafka directory /srv/kafka overlap"},
		{"data in the agent state", HostPaths{DataDirs: []string{"/var/lib/brokerium-agent/data"}},
			"the Kafka data in /var/lib/brokerium-agent/data must be outside"},
		{"the metadata directory in the agent state", HostPaths{MetadataDir: "/var/lib/brokerium-agent/meta"},
			"the Kafka data in /var/lib/brokerium-agent/meta must be outside"},
		{"the releases in the agent state", HostPaths{KafkaDir: "/var/lib/brokerium-agent/kafka-releases"},
			"the Kafka directory /var/lib/brokerium-agent/kafka-releases must be outside"},
		{"a nested log directory in the agent state", HostPaths{LogDir: "/var/lib/brokerium-agent/logs/kafka"},
			"a log directory in /var/lib/brokerium-agent must be one of its entries"},
		{"the agent state as the log directory", HostPaths{LogDir: "/var/lib/brokerium-agent"},
			"a log directory in /var/lib/brokerium-agent must be one of its entries"},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			t.Parallel()
			err := AgentHost.Check(tt.Paths)
			if (tt.Want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.Want)) {
				t.Fatalf("Check = %v, want %q", err, tt.Want)
			}
		})
	}
}

func TestValidateManagedName(t *testing.T) {
	t.Parallel()
	for name, ok := range map[string]bool{"log4j2.yaml": true, "tls/node.pem": true, "jmx/exporter-config.yaml": true, "_x": true,
		"": false, "/etc/passwd": false, "../agent.pem": false, "tls/../../agent.pem": false, "tls//node.pem": false,
		".hidden": false, "tls/.key": false, "tls/": false, "a b": false, "a\nb": false, "ä": false, strings.Repeat("a", 256): false} {
		if err := ValidateManagedName(name); (err == nil) != ok {
			t.Errorf("ValidateManagedName(%q) = %v, want ok=%v", name, err, ok)
		}
	}
}

func TestValidateLogging(t *testing.T) {
	t.Parallel()
	tests := []struct {
		days, files int32
		ok          bool
	}{{7, 100, true}, {1, 1, true}, {3650, 10000, true}, {0, 100, false}, {7, 0, false}, {3651, 1, false}, {1, 10001, false}, {-1, 5, false}}
	for _, tt := range tests {
		if err := ValidateLogging(tt.days, tt.files); (err == nil) != tt.ok {
			t.Errorf("ValidateLogging(%d, %d) = %v, want ok=%v", tt.days, tt.files, err, tt.ok)
		}
	}
}

func TestValidateKafkaOpts(t *testing.T) {
	t.Parallel()
	const artifacts, managed = "/opt/brokerium/artifacts", "/var/lib/brokerium-agent/kafka"
	jar := artifacts + "/jmx-exporter/1.7.0/jmx_prometheus_javaagent-1.7.0.jar"
	tests := []struct {
		name, opts, want string
	}{
		{"none", "", ""},
		{"the exporter", JavaAgent(jar, "0.0.0.0", 9141, managed+"/jmx-exporter.yaml"), ""},
		{"a host name", JavaAgent(jar, "kafka-1.example.com", 9141, managed+"/jmx/config.yaml"), ""},
		{"an IPv6 address", JavaAgent(jar, "::", 9141, managed+"/jmx-exporter.yaml"), ""},
		{"a second option", JavaAgent(jar, "0.0.0.0", 9141, managed+"/x.yaml") + " -Dx=y", "only -javaagent"},
		{"another JVM option", "-XX:OnOutOfMemoryError=id", "only -javaagent"},
		{"a jar elsewhere", JavaAgent("/tmp/evil.jar", "0.0.0.0", 9141, managed+"/x.yaml"), "not an artifact"},
		{"a jar outside through ..", JavaAgent(artifacts+"/../evil.jar", "0.0.0.0", 9141, managed+"/x.yaml"), "not an artifact"},
		{"a configuration elsewhere", JavaAgent(jar, "0.0.0.0", 9141, "/etc/x.yaml"), "not a file in the managed directory"},
		{"a hidden configuration", JavaAgent(jar, "0.0.0.0", 9141, managed+"/.x.yaml"), "file name"},
		{"port 0", JavaAgent(jar, "0.0.0.0", 0, managed+"/x.yaml"), "port 0"},
		{"port 70000", JavaAgent(jar, "0.0.0.0", 70000, managed+"/x.yaml"), "port 70000"},
		{"a bad host", JavaAgent(jar, "10.0.0.256", 9141, managed+"/x.yaml"), "neither a DNS name"},
		{"a host with an underscore", JavaAgent(jar, "kafka_1", 9141, managed+"/x.yaml"), "only -javaagent"},
		{"a bad IPv6 address", "-javaagent:" + jar + "=[1::2::3]:9141:" + managed + "/x.yaml", "not an IPv6 address"},
		{"a line break", JavaAgent(jar, "0.0.0.0", 9141, managed+"/x.yaml") + "\nUser=root", "only -javaagent"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateKafkaOpts(tt.opts, artifacts, managed)
			if (tt.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.want)) {
				t.Fatalf("ValidateKafkaOpts(%q) = %v, want %q", tt.opts, err, tt.want)
			}
		})
	}
}

func TestValidateLog4jOpts(t *testing.T) {
	t.Parallel()
	const managed = "/var/lib/brokerium-agent/kafka"
	for opts, ok := range map[string]bool{"": true, "-Dlog4j2.configurationFile=" + managed + "/log4j2.yaml": true,
		"-Dlog4j.configuration=file:" + managed + "/log4j.properties":  true,
		"-Dlog4j2.configurationFile=/opt/kafka/config/log4j2.yaml":     false,
		"-Dlog4j2.configurationFile=" + managed + "/../agent.pem":      false,
		"-Dlog4j.configuration=" + managed + "/log4j.properties":       false,
		"-Dlog4j2.configurationFile=" + managed + "/log4j2.yaml -Dx=1": false,
		"-Xmx1g": false} {
		if err := ValidateLog4jOpts(opts, managed); (err == nil) != ok {
			t.Errorf("ValidateLog4jOpts(%q) = %v, want ok=%v", opts, err, ok)
		}
	}
}

func TestValidateRack(t *testing.T) {
	t.Parallel()
	for rack, ok := range map[string]bool{"": true, "rack-a": true, "eu-west-1a": true, "Rack_1.2": true,
		strings.Repeat("r", 64): true, strings.Repeat("r", 65): false, "rack a": false, "rack/a": false, "rack\na": false} {
		if err := ValidateRack(rack); (err == nil) != ok {
			t.Errorf("ValidateRack(%q) = %v, want ok=%v", rack, err, ok)
		}
	}
}

func TestValidateUsersAndPasswords(t *testing.T) {
	t.Parallel()
	for name, ok := range map[string]bool{"alice": true, "brokerium-admin": true, "svc.orders_1": true, "9lives": true,
		strings.Repeat("u", 64): true, strings.Repeat("u", 65): false, "": false, "-alice": false, ".alice": false,
		"a=b": false, "a,b": false, "al ice": false, "alice@example.com": false, "ü": false} {
		if err := ValidateUser(name); (err == nil) != ok {
			t.Errorf("ValidateUser(%q) = %v, want ok=%v", name, err, ok)
		}
	}
	for password, ok := range map[string]bool{"s3cr3t-pass": true, "a=b;c:d!e[f]g{h}~": true, strings.Repeat("p", 128): true,
		"short": false, strings.Repeat("p", 129): false, "with space": false, `quote"inside`: false, "comma,inside": false,
		`back\slash`: false, "tab\tinside": false, "ümlautpass": false} {
		if err := ValidatePassword(password); (err == nil) != ok {
			t.Errorf("ValidatePassword(%q) = %v, want ok=%v", password, err, ok)
		}
	}
	if err := ValidateScram(ScramSHA512, "alice", "s3cr3t-pass"); err != nil {
		t.Errorf("ValidateScram: %v", err)
	}
	if err := ValidateScram("PLAIN", "alice", "s3cr3t-pass"); err == nil {
		t.Error("ValidateScram accepted PLAIN")
	}
}

func TestValidateTakeoverUnit(t *testing.T) {
	t.Parallel()
	for _, unit := range []string{"kafka.service", "confluent-server.service", "kafka@1.service", "kafka_2.13.service"} {
		if err := ValidateTakeoverUnit(unit); err != nil {
			t.Errorf("%s: %v", unit, err)
		}
	}
	for _, unit := range []string{"", "kafka", "kafka.socket", "-kafka.service", "kafka:1.service", "kafka service.service",
		"kafka.service,start", "../kafka.service", "brokerium-kafka.service", "brokerium-agent.service"} {
		if err := ValidateTakeoverUnit(unit); err == nil {
			t.Errorf("%q is accepted", unit)
		}
	}
}
