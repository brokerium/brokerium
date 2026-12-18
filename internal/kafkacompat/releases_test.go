// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package kafkacompat

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// archiveListing is an excerpt of https://archive.apache.org/dist/kafka/.
const archiveListing = `<pre><img src="/icons/blank.gif" alt="Icon "> <a href="?C=N;O=D">Name</a>                            <a href="?C=M;O=A">Last modified</a>      <a href="?C=S;O=A">Size</a>  <a href="?C=D;O=A">Description</a><hr><img src="/icons/back.gif" alt="[PARENTDIR]"> <a href="/dist/">Parent Directory</a>                                     -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="0.8.0/">0.8.0/</a>                          2013-12-03 20:57    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="0.8.2-beta/">0.8.2-beta/</a>                     2017-10-04 11:10    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="3.4.1/">3.4.1/</a>                          2023-06-06 03:55    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="3.5.0/">3.5.0/</a>                          2023-06-13 10:29    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="3.9.1/">3.9.1/</a>                          2025-05-19 10:42    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="4.3.2/">4.3.2/</a>                          2026-10-20 22:36    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="4.4.0/">4.4.0/</a>                          2026-10-15 12:08    -
<img src="/icons/folder.gif" alt="[DIR]"> <a href="old_releases/">old_releases/</a>                   2013-11-22 04:42    -
<img src="/icons/unknown.gif" alt="[   ]"> <a href="KEYS">KEYS</a>                            2026-12-11 00:48  171K
<img src="/icons/compressed.gif" alt="[   ]"> <a href="kafka-0.8.0-beta1-src.tgz">kafka-0.8.0-beta1-src.tgz</a>       2013-06-27 02:19  4.0M
<hr></pre>`

func versions(t *testing.T, names ...string) []Version {
	t.Helper()
	out := make([]Version, 0, len(names))
	for _, n := range names {
		out = append(out, mustParse(t, n))
	}
	return out
}

func TestParseListing(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, html string
		want       []string
	}{
		{"Apache archive", archiveListing, []string{"3.5.0", "3.9.1", "4.3.2", "4.4.0"}},
		{"nginx autoindex", `<a href="../">../</a>
<a href="4.4.0/">4.4.0/</a>   15-Oct-2026 12:08  -
<a href="4.3.2/">4.3.2/</a>   20-Oct-2026 22:36  -`, []string{"4.3.2", "4.4.0"}},
		{"absolute links of a repository manager", `<a href='https://nexus.example.com/repository/kafka/4.2.2/'>4.2.2</a>
<a HREF="https://nexus.example.com/repository/kafka/4.2.2/?x=1">again</a>`, []string{"4.2.2"}},
		{"no releases", `<a href="KEYS">KEYS</a><a href="4.4.0-rc1/">4.4.0-rc1/</a>`, nil},
	}
	for _, tt := range tests {
		got := ParseListing(tt.html)
		if want := versions(t, tt.want...); !slices.Equal(got, want) {
			t.Errorf("%s: ParseListing = %v, want %v", tt.name, got, want)
		}
	}
}

func TestBuiltin(t *testing.T) {
	t.Parallel()
	l := Builtin()
	if l.Source != SourceBuiltin || !slices.IsSortedFunc(l.Versions, Version.Compare) || len(slices.Compact(slices.Clone(l.Versions))) != len(l.Versions) {
		t.Fatalf("built-in list %+v", l)
	}
	for _, v := range l.Versions {
		if _, ok := LineOf(v); !ok {
			t.Errorf("%s is not on a supported line", v)
		}
	}
	if latest, ok := l.Latest(Version{4, 3, 0}); !ok || latest != (Version{4, 3, 2}) {
		t.Errorf("Latest(4.3) = %v, %v", latest, ok)
	}
	if _, ok := l.Latest(Version{4, 9, 0}); ok {
		t.Error("the built-in list has a release of 4.9")
	}
	if !l.Has(Version{4, 4, 0}) || l.Has(Version{4, 4, 9}) {
		t.Error("Has")
	}
	l.Versions[0] = Version{}
	if Builtin().Versions[0] == (Version{}) {
		t.Error("Builtin returns its own slice")
	}
}

// listing serves a directory listing and counts the requests.
type listing struct {
	status   atomic.Int32
	body     atomic.Value
	requests atomic.Int32
}

func serve(t *testing.T, status int, body string) (*httptest.Server, *listing) {
	t.Helper()
	l := &listing{}
	l.status.Store(int32(status))
	l.body.Store(body)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.requests.Add(1)
		w.WriteHeader(int(l.status.Load()))
		_, _ = w.Write([]byte(l.body.Load().(string)))
	}))
	t.Cleanup(srv.Close)
	return srv, l
}

func TestReleasesSources(t *testing.T) {
	t.Parallel()
	mirror, _ := serve(t, http.StatusOK, `<a href="4.4.0/">4.4.0/</a>`)
	noIndex, _ := serve(t, http.StatusForbidden, "forbidden")
	archive, _ := serve(t, http.StatusOK, archiveListing)
	down, _ := serve(t, http.StatusServiceUnavailable, "")
	empty, _ := serve(t, http.StatusOK, `<a href="KEYS">KEYS</a>`)
	tests := []struct {
		name            string
		mirror, archive string
		source, url     string
		versions        []string
		errs            []string
	}{
		{"the mirror", mirror.URL + "/kafka", archive.URL, SourceMirror, mirror.URL + "/kafka/", []string{"4.4.0"}, nil},
		{"the archive without a mirror", "", archive.URL + "/dist/kafka/", SourceArchive, archive.URL + "/dist/kafka/",
			[]string{"3.5.0", "3.9.1", "4.3.2", "4.4.0"}, nil},
		{"the archive after a mirror without a listing", noIndex.URL + "/kafka/", archive.URL, SourceArchive, archive.URL,
			[]string{"3.5.0", "3.9.1", "4.3.2", "4.4.0"}, []string{"mirror: " + noIndex.URL + "/kafka/ answered 403 Forbidden"}},
		{"a mirror without releases", empty.URL, down.URL, SourceBuiltin, "", nil,
			[]string{"mirror: " + empty.URL + "/ lists no Kafka release from 3.5.0 on"}},
		{"offline", noIndex.URL, down.URL, SourceBuiltin, "", nil,
			[]string{"mirror: " + noIndex.URL + "/ answered 403 Forbidden", "archive: " + down.URL + " answered 503 Service Unavailable"}},
	}
	for _, tt := range tests {
		r := &Releases{Mirror: tt.mirror, Archive: tt.archive}
		l := r.List(t.Context())
		want := versions(t, tt.versions...)
		if tt.source == SourceBuiltin {
			want = builtin
		}
		if l.Source != tt.source || l.URL != tt.url || !slices.Equal(l.Versions, want) {
			t.Errorf("%s: %s from %q with %v; want %s from %q with %v", tt.name, l.Source, l.URL, l.Versions, tt.source, tt.url, want)
		}
		for _, e := range tt.errs {
			if !strings.Contains(l.Error, e) {
				t.Errorf("%s: error %q, want %q", tt.name, l.Error, e)
			}
		}
		if len(tt.errs) == 0 && tt.source != SourceBuiltin && l.Error != "" {
			t.Errorf("%s: error %q", tt.name, l.Error)
		}
	}
}

func TestReleasesCache(t *testing.T) {
	t.Parallel()
	srv, archive := serve(t, http.StatusOK, archiveListing)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	r := &Releases{Archive: srv.URL, now: func() time.Time { return now }}
	list := func(want string, requests int32) ReleaseList {
		t.Helper()
		l := r.List(t.Context())
		if l.Source != want || archive.requests.Load() != requests {
			t.Fatalf("at %s: %s after %d requests; want %s after %d", now.Format(time.TimeOnly), l.Source,
				archive.requests.Load(), want, requests)
		}
		return l
	}

	first := list(SourceArchive, 1)
	if !first.FetchedAt.Equal(now) {
		t.Errorf("fetched at %s", first.FetchedAt)
	}
	now = now.Add(23 * time.Hour)
	list(SourceArchive, 1)
	now = now.Add(time.Hour)
	archive.status.Store(http.StatusBadGateway)
	stale := list(SourceArchive, 2)
	if !stale.FetchedAt.Equal(first.FetchedAt) || !strings.Contains(stale.Error, "502 Bad Gateway") {
		t.Errorf("a failed refresh: %+v", stale)
	}
	now = now.Add(59 * time.Minute)
	list(SourceArchive, 2)
	now = now.Add(time.Minute)
	archive.status.Store(http.StatusOK)
	archive.body.Store(`<a href="4.4.1/">4.4.1/</a>`)
	if l := list(SourceArchive, 3); !slices.Equal(l.Versions, []Version{{4, 4, 1}}) || l.Error != "" {
		t.Errorf("after the refresh: %+v", l)
	}

	offline := &Releases{Archive: srv.URL, now: func() time.Time { return now }}
	archive.status.Store(http.StatusNotFound)
	if l := offline.List(t.Context()); l.Source != SourceBuiltin || archive.requests.Load() != 4 {
		t.Fatalf("offline: %+v", l)
	}
	if l := offline.List(t.Context()); l.Source != SourceBuiltin || archive.requests.Load() != 4 {
		t.Errorf("the built-in list was fetched again at once: %+v", l)
	}
}
