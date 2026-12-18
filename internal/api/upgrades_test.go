// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

type fakeAdvisor struct {
	asked []string
}

func (f *fakeAdvisor) KafkaReleases(context.Context) kafkacompat.ReleaseList {
	return kafkacompat.ReleaseList{Versions: []kafkacompat.Version{{Major: 4, Minor: 4}}, Source: kafkacompat.SourceArchive,
		URL: kafkacompat.ArchiveURL}
}

func (f *fakeAdvisor) UpgradeTargets(_ context.Context, clusterID, version string) (*nodes.UpgradeReport, error) {
	f.asked = append(f.asked, clusterID+"@"+version)
	if clusterID == "gone" {
		return nil, store.ErrNotFound
	}
	return &nodes.UpgradeReport{Mode: "kraft", Targets: []nodes.UpgradeTarget{{Version: "4.4.0", Allowed: true}}}, nil
}

func TestUpgradesAPI(t *testing.T) {
	t.Parallel()
	advisor := &fakeAdvisor{}
	a := &UpgradesAPI{Advisor: advisor}
	tests := []struct {
		name    string
		handle  http.HandlerFunc
		path    string
		cluster string
		status  int
		body    string
	}{
		{"releases", a.handleReleases, "/api/v1/kafka-releases", "", http.StatusOK,
			`{"versions":["4.4.0"],"source":"archive","url":"https://archive.apache.org/dist/kafka/"}`},
		{"targets", a.handleTargets, "/api/v1/clusters/c1/upgrade-targets", "c1", http.StatusOK, `"targets":[{"version":"4.4.0",`},
		{"one target", a.handleTargets, "/api/v1/clusters/c1/upgrade-targets?version=4.3.2", "c1", http.StatusOK, `"mode":"kraft"`},
		{"not a release", a.handleTargets, "/api/v1/clusters/c1/upgrade-targets?version=4.3", "c1", http.StatusBadRequest,
			"version must be a Kafka release x.y.z"},
		{"an unknown cluster", a.handleTargets, "/api/v1/clusters/gone/upgrade-targets", "gone", http.StatusNotFound, `"not_found"`},
	}
	for _, tt := range tests {
		req := httptest.NewRequest(http.MethodGet, tt.path, nil)
		req.SetPathValue("id", tt.cluster)
		rec := httptest.NewRecorder()
		tt.handle(rec, req)
		if rec.Code != tt.status || !strings.Contains(rec.Body.String(), tt.body) {
			t.Errorf("%s: %d %s, want %d with %s", tt.name, rec.Code, rec.Body, tt.status, tt.body)
		}
	}
	if want := "c1@,c1@4.3.2,gone@"; strings.Join(advisor.asked, ",") != want {
		t.Errorf("asked %v, want %s", advisor.asked, want)
	}
}
