// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// chosenKafkaID is a cluster id of the operator's choice.
const chosenKafkaID = "MkU3OEVBNTcwNTJENDM2Qg"

// fakeNewClusters stands for the Enterprise feature configuration: it records what bootstrap-cluster
// asks and collapses the spaces of heap options, as the checker of the feature does.
type fakeNewClusters struct {
	idErr, configurationErr error
	ids                     []string
	cluster                 *store.Cluster
	brokers                 []int32
}

func (f *fakeNewClusters) CheckKafkaClusterID(_ context.Context, clusterID, kafkaClusterID string) error {
	f.ids = append(f.ids, clusterID+"/"+kafkaClusterID)
	return f.idErr
}

func (f *fakeNewClusters) CheckConfiguration(c *store.Cluster, brokers []int32, cfg Configuration) (Configuration, error) {
	f.cluster, f.brokers = c, brokers
	cfg.BrokerHeap = strings.Join(strings.Fields(cfg.BrokerHeap), " ")
	return cfg, f.configurationErr
}

type licensed struct{}

func (licensed) Allows(feature string) bool          { return feature == edition.Configuration }
func (licensed) Info() *edition.LicenseInfo          { return nil }
func (licensed) Clear(context.Context, string) error { return errors.New("not implemented") }
func (licensed) Set(context.Context, string, string) (*edition.LicenseInfo, error) {
	return nil, errors.New("not implemented")
}

func TestBootstrapNeedsTheFeatureForConfigurationAndClusterID(t *testing.T) {
	t.Parallel()
	p := plannerFor(&store.Cluster{ID: "c1", Name: "lab", Provider: store.ProviderDocker}, nil)
	for _, params := range []bootstrapParams{
		{Controllers: 1, Brokers: 1, Configuration: &Configuration{Cluster: map[string]string{"num.partitions": "4"}}},
		{Controllers: 1, Brokers: 1, Configuration: &Configuration{}},
		{Controllers: 1, Brokers: 1, KafkaClusterID: chosenKafkaID},
	} {
		for _, m := range []*Manager{{}, {NewClusters: &fakeNewClusters{}}} {
			_, err := m.bootstrapPlan(t.Context(), p, fleet{}, params, nil)
			if !errors.Is(err, edition.ErrLicenseRequired) || !strings.Contains(err.Error(), "a Kafka configuration or a cluster id of your choice") {
				t.Errorf("checker %v, params %+v: %v, want license required", m.NewClusters != nil, params, err)
			}
		}
	}
}

// TestBootstrapConfiguration replaces the process-wide license manager and therefore does not run
// in parallel.
func TestBootstrapConfiguration(t *testing.T) {
	edition.SetManager(licensed{})
	t.Cleanup(func() { edition.SetManager(nil) })
	p := plannerFor(&store.Cluster{ID: "c1", Name: "lab", Provider: store.ProviderDocker}, nil)
	params := func(cfg *Configuration, id string) bootstrapParams {
		return bootstrapParams{Controllers: 1, Brokers: 2, Version: "4.3.1", Configuration: cfg, KafkaClusterID: id}
	}

	checker := &fakeNewClusters{}
	cfg := &Configuration{Cluster: map[string]string{"num.partitions": "4"}, BrokerHeap: " -Xms600m   -Xmx600m"}
	planned, err := (&Manager{NewClusters: checker}).bootstrapPlan(t.Context(), p, fleet{}, params(cfg, chosenKafkaID), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(checker.ids, []string{"c1/" + chosenKafkaID}) {
		t.Errorf("cluster ids checked: %v", checker.ids)
	}
	if !slices.Equal(checker.brokers, []int32{101, 102}) || checker.cluster.Settings["kafkaVersion"] != "4.3.1" ||
		checker.cluster.Settings["replicationFactor"] != float64(2) || checker.cluster.Settings["minIsr"] != float64(2) {
		t.Errorf("configuration checked for brokers %v and settings %v", checker.brokers, checker.cluster.Settings)
	}
	var kinds []string
	for _, s := range planned.Steps[:3] {
		kinds = append(kinds, s.Kind)
	}
	if !slices.Equal(kinds, []string{KindSetSettings, KindSaveConfiguration, KindProvision}) {
		t.Fatalf("first steps %v: the configuration is saved after the settings and before any node starts", kinds)
	}
	settings := planned.Steps[0].Args.(NodeArgs).Settings
	if settings.KafkaClusterID != chosenKafkaID || settings.BrokerHeap != "-Xms600m -Xmx600m" ||
		settings.ControllerHeap != DefaultHeap(store.ProviderDocker, RoleController) || settings.ReplicationFactor != 2 {
		t.Errorf("settings %+v", settings)
	}
	saved := planned.Steps[1].Args.(ConfigurationArgs).Configuration
	if !maps.Equal(saved.Cluster, cfg.Cluster) || saved.BrokerHeap != "-Xms600m -Xmx600m" {
		t.Errorf("saved configuration %+v", saved)
	}
	if planned.Doc.Details["kafkaClusterId"] != chosenKafkaID || planned.Doc.Details["configuration"] == nil {
		t.Errorf("plan details %v", planned.Doc.Details)
	}

	// A generated id, and a configuration that sets nothing, which saves nothing either.
	checker = &fakeNewClusters{}
	planned, err = (&Manager{NewClusters: checker}).bootstrapPlan(t.Context(), p, fleet{}, params(&Configuration{}, ""), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(checker.ids) != 0 || checker.cluster == nil || len(stepsOf(KindSaveConfiguration, planned.Steps)) != 0 ||
		planned.Doc.Details["configuration"] != nil {
		t.Errorf("an empty configuration: ids %v, steps %d", checker.ids, len(stepsOf(KindSaveConfiguration, planned.Steps)))
	}
	if settings := planned.Steps[0].Args.(NodeArgs).Settings; settings.KafkaClusterID == "" || settings.KafkaClusterID == chosenKafkaID ||
		settings.BrokerHeap != DefaultHeap(store.ProviderDocker, RoleBroker) {
		t.Errorf("settings %+v", settings)
	}

	refused := errors.New("refused")
	for name, checker := range map[string]*fakeNewClusters{
		"a refused cluster id":    {idErr: refused},
		"a refused configuration": {configurationErr: refused},
	} {
		if _, err := (&Manager{NewClusters: checker}).bootstrapPlan(t.Context(), p, fleet{}, params(cfg, chosenKafkaID), nil); !errors.Is(err, refused) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// testStore connects to BROKERIUM_TEST_DATABASE_URL and applies the migrations; tests that need
// PostgreSQL are skipped without it.
func testStore(t *testing.T) *store.Store {
	t.Helper()
	url := os.Getenv("BROKERIUM_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set BROKERIUM_TEST_DATABASE_URL to a PostgreSQL database to run the tests with a store")
	}
	st, err := store.Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestSaveConfigurationStep(t *testing.T) {
	t.Parallel()
	st := testStore(t)
	ctx := t.Context()
	c := &store.Cluster{Name: "new-config-" + store.NewID(), Provider: store.ProviderDocker,
		Settings: map[string]any{"kafkaVersion": "4.3.1", "replicationFactor": 2, "minIsr": 2}}
	if err := st.CreateCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.DeleteCluster(context.Background(), c.ID) })
	m := &Manager{Store: st}
	x := &ops.Exec{Cluster: c, Op: &store.Operation{ID: "op-" + store.NewID(), CreatedBy: "alice"}}
	run := func(cfg Configuration) (map[string]any, error) {
		raw, _ := json.Marshal(ConfigurationArgs{Configuration: cfg})
		out, err := m.stepSaveConfiguration(ctx, x, raw)
		detail, _ := out.(map[string]any)
		return detail, err
	}

	cfg := Configuration{Cluster: map[string]string{"num.partitions": "4", "log.retention.ms": "3600000"},
		Brokers: map[int32]map[string]string{101: {"log.cleaner.backoff.ms": "16000"}}, BrokerHeap: "-Xms600m -Xmx600m"}
	if detail, err := run(cfg); err != nil || detail["revision"] != int64(1) {
		t.Fatalf("saving: %v %v", detail, err)
	}
	stored, err := st.GetKafkaConfiguration(ctx, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Revision != 1 || stored.UpdatedBy != "alice" || !maps.Equal(stored.Cluster, cfg.Cluster) ||
		!maps.Equal(stored.Brokers[101], cfg.Brokers[101]) {
		t.Errorf("stored %+v", stored)
	}
	if detail, err := run(cfg); err != nil || detail["alreadySaved"] != true {
		t.Errorf("saving again after a restart: %v %v", detail, err)
	}
	if _, err := run(Configuration{Cluster: map[string]string{"num.partitions": "5"}}); err == nil ||
		!strings.Contains(err.Error(), "already has another Kafka configuration") {
		t.Errorf("saving another configuration: %v", err)
	}

	entries, err := st.ListAudit(ctx, c.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	var audited []map[string]any
	for _, e := range entries {
		var detail map[string]any
		if e.Action == "cluster.configuration" && json.Unmarshal(e.Detail, &detail) == nil {
			audited = append(audited, detail)
		}
	}
	if len(audited) != 1 || audited[0]["operation"] != x.Op.ID || audited[0]["brokerHeap"] != cfg.BrokerHeap ||
		audited[0]["set"].(map[string]any)["num.partitions"] != "4" {
		t.Errorf("audit entries %v", audited)
	}

	// The first start of the brokers already runs with the configuration.
	props, _ := renderNode(c, stored, RoleBroker)
	for key, want := range map[string]string{"num.partitions": "4", "log.retention.ms": "3600000", "log.cleaner.backoff.ms": "16000",
		"default.replication.factor": "2"} {
		if props[key] != want {
			t.Errorf("server.properties of broker 101: %s=%q, want %q", key, props[key], want)
		}
	}
}
