// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package kafkalog

import (
	"bufio"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

var defaults = Limits{MaxAge: DefaultMaxAge, MaxFiles: DefaultMaxFiles}

// log4j2Config is the part of a log4j2 YAML configuration the tests read.
type log4j2Config struct {
	Configuration struct {
		Appenders struct {
			Console struct {
				Name string `yaml:"name"`
			} `yaml:"Console"`
			RollingFile []struct {
				Name                      string `yaml:"name"`
				FileName                  string `yaml:"fileName"`
				FilePattern               string `yaml:"filePattern"`
				TimeBasedTriggeringPolicy struct {
					Interval int `yaml:"interval"`
				} `yaml:"TimeBasedTriggeringPolicy"`
				DefaultRolloverStrategy struct {
					Delete struct {
						BasePath   string `yaml:"basePath"`
						MaxDepth   int    `yaml:"maxDepth"`
						IfFileName struct {
							Glob  string `yaml:"glob"`
							IfAny struct {
								IfAccumulatedFileCount struct {
									Exceeds int `yaml:"exceeds"`
								} `yaml:"IfAccumulatedFileCount"`
								IfLastModified struct {
									Age string `yaml:"age"`
								} `yaml:"IfLastModified"`
							} `yaml:"IfAny"`
						} `yaml:"IfFileName"`
					} `yaml:"Delete"`
				} `yaml:"DefaultRolloverStrategy"`
			} `yaml:"RollingFile"`
		} `yaml:"Appenders"`
		Loggers struct {
			Root struct {
				Level       string `yaml:"level"`
				AppenderRef []struct {
					Ref string `yaml:"ref"`
				} `yaml:"AppenderRef"`
			} `yaml:"Root"`
			Logger []struct {
				Name        string `yaml:"name"`
				Level       string `yaml:"level"`
				Additivity  *bool  `yaml:"additivity"`
				AppenderRef struct {
					Ref string `yaml:"ref"`
				} `yaml:"AppenderRef"`
			} `yaml:"Logger"`
		} `yaml:"Loggers"`
	} `yaml:"Configuration"`
}

func TestLog4j2Config(t *testing.T) {
	t.Parallel()
	raw, err := Config(4, defaults)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(raw), "# Managed by brokerium-agent") {
		t.Errorf("the configuration does not say who manages it:\n%s", raw)
	}
	var c log4j2Config
	if err := yaml.Unmarshal(raw, &c); err != nil {
		t.Fatalf("invalid YAML: %v\n%s", err, raw)
	}
	files := c.Configuration.Appenders.RollingFile
	if len(files) != len(Logs) {
		t.Fatalf("%d rolling files, want %d", len(files), len(Logs))
	}
	for i, lg := range Logs {
		f := files[i]
		d := f.DefaultRolloverStrategy.Delete
		switch {
		case f.Name != lg.Appender || f.FileName != "${sys:kafka.logs.dir}/"+lg.File:
			t.Errorf("appender %d is %s for %s, want %s for %s", i, f.Name, f.FileName, lg.Appender, lg.File)
		case f.FilePattern != "${sys:kafka.logs.dir}/"+lg.File+".%d{yyyy-MM-dd-HH}" || f.TimeBasedTriggeringPolicy.Interval != 1:
			t.Errorf("%s rolls as %s every %d, want hourly files", lg.Appender, f.FilePattern, f.TimeBasedTriggeringPolicy.Interval)
		case d.BasePath != "${sys:kafka.logs.dir}" || d.MaxDepth != 1 || d.IfFileName.Glob != lg.File+".*":
			t.Errorf("%s deletes %s in %s (depth %d)", lg.Appender, d.IfFileName.Glob, d.BasePath, d.MaxDepth)
		case d.IfFileName.IfAny.IfAccumulatedFileCount.Exceeds != 100 || d.IfFileName.IfAny.IfLastModified.Age != "7d":
			t.Errorf("%s keeps %d files for %s", lg.Appender, d.IfFileName.IfAny.IfAccumulatedFileCount.Exceeds, d.IfFileName.IfAny.IfLastModified.Age)
		}
	}
	root := c.Configuration.Loggers.Root
	if root.Level != "INFO" || len(root.AppenderRef) != 2 || root.AppenderRef[0].Ref != "STDOUT" || root.AppenderRef[1].Ref != "KafkaAppender" ||
		c.Configuration.Appenders.Console.Name != "STDOUT" {
		t.Errorf("root logger %+v", root)
	}
	loggers := map[string]string{}
	for _, lg := range c.Configuration.Loggers.Logger {
		loggers[lg.Name] = lg.Level + " " + lg.AppenderRef.Ref
		if lg.AppenderRef.Ref != "" && (lg.Additivity == nil || *lg.Additivity) {
			t.Errorf("logger %s writes to %s and to server.log", lg.Name, lg.AppenderRef.Ref)
		}
	}
	// The loggers of the default configurations of Kafka 4.0 and 4.1 to 4.4.
	for name, want := range map[string]string{
		"kafka": "INFO ", "org.apache.kafka": "INFO ", "kafka.request.logger": "WARN RequestAppender",
		"kafka.network.RequestChannel$": "WARN RequestAppender", "org.apache.kafka.controller": "INFO ControllerAppender",
		"kafka.log.LogCleaner": "INFO CleanerAppender", "org.apache.kafka.storage.internals.log.LogCleaner": "INFO CleanerAppender",
		"org.apache.kafka.storage.internals.log.LogCleaner$CleanerThread": "INFO CleanerAppender",
		"org.apache.kafka.storage.internals.log.Cleaner":                  "INFO CleanerAppender",
		"state.change.logger": "INFO StateChangeAppender", "kafka.authorizer.logger": "INFO AuthorizerAppender",
	} {
		if got := loggers[name]; got != want {
			t.Errorf("logger %s: %q, want %q", name, got, want)
		}
	}
}

func TestLog4j1Config(t *testing.T) {
	t.Parallel()
	raw, err := Config(3, Limits{MaxAge: 36 * time.Hour, MaxFiles: 12})
	if err != nil {
		t.Fatal(err)
	}
	props := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(string(raw)))
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("line %q is no property", line)
		}
		if _, dup := props[key]; dup {
			t.Errorf("%s is set twice", key)
		}
		props[key] = value
	}
	if !strings.Contains(string(raw), "older\n# than 36h0m0s or beyond the newest 12") {
		t.Errorf("the header does not name the limits:\n%s", raw)
	}
	want := map[string]string{
		"log4j.rootLogger":                           "INFO, stdout, kafkaAppender",
		"log4j.appender.stdout":                      "org.apache.log4j.ConsoleAppender",
		"log4j.logger.org.apache.zookeeper":          "INFO",
		"log4j.logger.kafka":                         "INFO",
		"log4j.logger.org.apache.kafka":              "INFO",
		"log4j.logger.kafka.request.logger":          "WARN, requestAppender",
		"log4j.logger.kafka.network.RequestChannel$": "WARN, requestAppender",
		"log4j.logger.org.apache.kafka.controller":   "INFO, controllerAppender",
		"log4j.logger.kafka.controller":              "TRACE, controllerAppender",
		"log4j.logger.kafka.log.LogCleaner":          "INFO, cleanerAppender",
		"log4j.logger.state.change.logger":           "INFO, stateChangeAppender",
		"log4j.logger.kafka.authorizer.logger":       "INFO, authorizerAppender",
		"log4j.additivity.kafka.controller":          "false",
		"log4j.additivity.kafka.authorizer.logger":   "false",
	}
	for _, lg := range Logs {
		a := "log4j.appender." + lg.Log4j1
		want[a] = "org.apache.log4j.DailyRollingFileAppender"
		want[a+".DatePattern"] = "'.'yyyy-MM-dd-HH"
		want[a+".File"] = "${kafka.logs.dir}/" + lg.File
		want[a+".layout.ConversionPattern"] = "[%d] %p %m (%c)%n"
	}
	for key, value := range want {
		if props[key] != value {
			t.Errorf("%s=%q, want %q", key, props[key], value)
		}
	}
}

func TestConfigRefusesBadLimits(t *testing.T) {
	t.Parallel()
	for name, l := range map[string]Limits{
		"no age":         {MaxFiles: 10},
		"no files":       {MaxAge: time.Hour},
		"a date pattern": {MaxAge: time.Hour, MaxFiles: 1, DatePattern: "yyyy-MM-dd HH"},
	} {
		if _, err := Config(4, l); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := Config(2, defaults); err == nil {
		t.Error("Kafka 2 got a configuration")
	}
}

func TestLines(t *testing.T) {
	t.Parallel()
	tests := []struct {
		version, file, option string
		major                 int
	}{
		{"4.4.0", "log4j2.yaml", "-Dlog4j2.configurationFile=/etc/k/log4j2.yaml", 4},
		{"4.0.2", "log4j2.yaml", "-Dlog4j2.configurationFile=/etc/k/log4j2.yaml", 4},
		{"3.9.2", "log4j.properties", "-Dlog4j.configuration=file:/etc/k/log4j.properties", 3},
		{"3.5.0", "log4j.properties", "-Dlog4j.configuration=file:/etc/k/log4j.properties", 3},
	}
	for _, tt := range tests {
		m := Major(tt.version)
		if m != tt.major || FileName(m) != tt.file || Option(m, "/etc/k/"+FileName(m)) != tt.option {
			t.Errorf("%s: major %d, %s, %s", tt.version, m, FileName(m), Option(m, "/etc/k/"+FileName(m)))
		}
	}
	for _, v := range []string{"", "x.y", "four"} {
		if Major(v) != 0 {
			t.Errorf("Major(%q) = %d", v, Major(v))
		}
	}
}

func TestPrune(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	now := time.Date(2026, 12, 18, 12, 30, 0, 0, time.UTC)
	files := map[string]time.Duration{
		"server.log": 0, "controller.log": 0, "kafkaServer-gc.log.0": 30 * 24 * time.Hour,
		"server.log.2026-12-18-11": time.Hour, "server.log.2026-12-18-10": 2 * time.Hour,
		"server.log.2026-12-18-09": 3 * time.Hour, "server.log.2026-12-18-08": 4 * time.Hour,
		"controller.log.2026-12-10-10": 8*24*time.Hour + 2*time.Hour, "controller.log.2026-12-18-11": time.Hour,
		"state-change.log.2026-12-18-11-29-59": time.Minute, "kafka-request.log.backup": 100 * 24 * time.Hour,
		"server.log.2026-12-01-01.gz": 17 * 24 * time.Hour,
	}
	for name, age := range files {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
	removed, err := Prune(dir, Limits{MaxAge: 7 * 24 * time.Hour, MaxFiles: 3}, now)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"controller.log.2026-12-10-10", "server.log.2026-12-18-08"}; !slices.Equal(removed, want) {
		t.Errorf("removed %v, want %v", removed, want)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(files)-2 {
		t.Errorf("%d files left, want %d", len(entries), len(files)-2)
	}
	if again, err := Prune(dir, Limits{MaxAge: 7 * 24 * time.Hour, MaxFiles: 3}, now); err != nil || len(again) != 0 {
		t.Errorf("a second run removed %v (%v)", again, err)
	}
	if _, err := Prune(filepath.Join(dir, "missing"), defaults, now); err == nil {
		t.Error("a missing directory was pruned")
	}
}
