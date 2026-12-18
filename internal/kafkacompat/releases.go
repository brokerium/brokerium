// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package kafkacompat

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

// ArchiveURL lists every release of Apache Kafka.
const ArchiveURL = "https://archive.apache.org/dist/kafka/"

// Sources of a release list.
const (
	SourceMirror  = "mirror"
	SourceArchive = "archive"
	SourceBuiltin = "builtin"
)

// builtin are the releases of the supported lines when this version of Brokerium was made, for
// installations that reach neither the mirror nor the archive.
var builtin = []Version{
	{3, 5, 0}, {3, 5, 1}, {3, 5, 2}, {3, 6, 0}, {3, 6, 1}, {3, 6, 2}, {3, 7, 0}, {3, 7, 1}, {3, 7, 2},
	{3, 8, 0}, {3, 8, 1}, {3, 9, 0}, {3, 9, 1}, {3, 9, 2}, {4, 0, 0}, {4, 0, 1}, {4, 0, 2}, {4, 1, 0},
	{4, 1, 1}, {4, 1, 2}, {4, 2, 0}, {4, 2, 1}, {4, 2, 2}, {4, 3, 0}, {4, 3, 1}, {4, 3, 2}, {4, 4, 0},
}

// ReleaseList lists Kafka releases from the oldest supported line on, oldest first.
type ReleaseList struct {
	Versions []Version `json:"versions"`
	// Source is mirror, archive or builtin.
	Source string `json:"source"`
	// URL is the directory listing the releases come from; empty for the built-in list.
	URL       string    `json:"url,omitempty"`
	FetchedAt time.Time `json:"fetchedAt,omitzero"`
	// Error says why the mirror or the archive did not answer, or why the list is older than a day.
	Error string `json:"error,omitempty"`
}

// Builtin returns the built-in list of releases.
func Builtin() ReleaseList {
	return ReleaseList{Versions: slices.Clone(builtin), Source: SourceBuiltin}
}

// Has reports whether release v is in the list.
func (l ReleaseList) Has(v Version) bool {
	_, ok := slices.BinarySearchFunc(l.Versions, v, Version.Compare)
	return ok
}

// Latest returns the latest release of the line of v in the list.
func (l ReleaseList) Latest(v Version) (Version, bool) {
	for _, r := range slices.Backward(l.Versions) {
		if r.SameLine(v) {
			return r, true
		}
	}
	return Version{}, false
}

// Cache durations of the release list: a list is fetched again after a day, a failed fetch is
// tried again after an hour.
const (
	listTTL      = 24 * time.Hour
	retryAfter   = time.Hour
	fetchTimeout = 10 * time.Second
	maxListing   = 4 << 20
)

// Releases lists the Apache Kafka releases from the directory listing of the mirror when one is
// set, else or when it fails from the archive, and from the built-in list when neither answers.
// Lists are kept for a day.
type Releases struct {
	// Mirror is the base URL of the mirror that agents download from (BROKERIUM_KAFKA_MIRROR).
	Mirror string
	// Archive replaces ArchiveURL.
	Archive string
	Client  *http.Client
	Log     *slog.Logger

	mu   sync.Mutex
	list ReleaseList
	next time.Time
	now  func() time.Time
}

// List returns the releases. It fetches them when the list is older than a day, at most once an
// hour while that fails, and keeps a fetched list when fetching it again fails.
func (r *Releases) List(ctx context.Context) ReleaseList {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if r.now != nil {
		now = r.now()
	}
	if now.Before(r.next) {
		return r.copied()
	}
	ctx = context.WithoutCancel(ctx)
	var failures []string
	for _, src := range r.sources() {
		versions, err := r.fetch(ctx, src.url)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", src.name, err))
			continue
		}
		r.list = ReleaseList{Versions: versions, Source: src.name, URL: src.url, FetchedAt: now, Error: strings.Join(failures, "; ")}
		r.next = now.Add(listTTL)
		return r.copied()
	}
	if r.list.Source == "" || r.list.Source == SourceBuiltin {
		r.list = Builtin()
	}
	r.list.Error = strings.Join(failures, "; ")
	r.next = now.Add(retryAfter)
	if r.Log != nil {
		r.Log.Warn("listing Kafka releases", "source", r.list.Source, "error", r.list.Error)
	}
	return r.copied()
}

func (r *Releases) copied() ReleaseList {
	l := r.list
	l.Versions = slices.Clone(l.Versions)
	return l
}

type source struct{ name, url string }

func (r *Releases) sources() []source {
	var out []source
	if r.Mirror != "" {
		out = append(out, source{SourceMirror, strings.TrimRight(r.Mirror, "/") + "/"})
	}
	archive := r.Archive
	if archive == "" {
		archive = ArchiveURL
	}
	return append(out, source{SourceArchive, archive})
}

func (r *Releases) fetch(ctx context.Context, url string) ([]Version, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	client := r.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s answered %s", url, resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxListing))
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", url, err)
	}
	versions := ParseListing(string(body))
	if len(versions) == 0 {
		return nil, fmt.Errorf("%s lists no Kafka release from %s on", url, Oldest())
	}
	return versions, nil
}

var hrefRe = regexp.MustCompile(`(?i)href\s*=\s*["']([^"'?#]+)`)

// ParseListing reads the releases from a directory listing in HTML, such as the archive of the
// Apache Software Foundation or a repository manager that mirrors it: the links whose last path
// segment is a release x.y.z, from the oldest supported line on.
func ParseListing(html string) []Version {
	var out []Version
	for _, m := range hrefRe.FindAllStringSubmatch(html, -1) {
		v, ok := ParseVersion(path.Base(strings.TrimRight(m[1], "/")))
		if ok && !v.Less(Oldest()) {
			out = append(out, v)
		}
	}
	slices.SortFunc(out, Version.Compare)
	return slices.Compact(out)
}
