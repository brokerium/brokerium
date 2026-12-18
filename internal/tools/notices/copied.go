// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package main

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
)

// copied are the directories of the repository that hold files copied from other projects, with
// the project and its release. A directory holds nothing but these files and the license and
// notice files of the project, and every copy names the license of the project in an
// SPDX-License-Identifier line.
var copied = []struct{ name, version, dir string }{
	{"github.com/prometheus/jmx_exporter", "1.7.0", "internal/jmxexporter/profiles"},
}

var spdxLine = regexp.MustCompile(`(?m)SPDX-License-Identifier:[ \t]*(\S+)[ \t]*$`)

// copiedProjects returns the projects whose files the repository at root contains.
func copiedProjects(root string) ([]component, error) {
	var components []component
	for _, p := range copied {
		c, err := copiedComponent(p.name, p.version, root, p.dir)
		if err != nil {
			return nil, err
		}
		components = append(components, c)
	}
	sortComponents(components)
	return components, nil
}

// copiedComponent reads a directory of files copied from a project: the license and notice files
// of the project, named by their path in the repository, and the copies.
func copiedComponent(name, version, root, dir string) (component, error) {
	c := component{name: name, version: version}
	full := filepath.Join(root, filepath.FromSlash(dir))
	if err := c.addFiles(root, full, false); err != nil {
		return c, fmt.Errorf("%s %s: %w", name, version, err)
	}
	if len(c.licenses) == 0 {
		return c, fmt.Errorf("%s %s: %s has no license file of the project", name, version, dir)
	}
	c.license = expression(licenseIDs(c.licenses))
	entries, err := os.ReadDir(full)
	if err != nil {
		return c, err
	}
	for _, e := range entries {
		if !e.Type().IsRegular() || kindOf(e.Name()) != otherFile {
			continue
		}
		file := path.Join(dir, e.Name())
		b, err := os.ReadFile(filepath.Join(full, e.Name()))
		if err != nil {
			return c, err
		}
		if m := spdxLine.FindSubmatch(b); m == nil || string(m[1]) != c.license {
			return c, fmt.Errorf("%s is a file of %s %s and must carry SPDX-License-Identifier: %s", file, name, version, c.license)
		}
		c.files = append(c.files, file)
	}
	if len(c.files) == 0 {
		return c, fmt.Errorf("%s %s: %s has no files of the project", name, version, dir)
	}
	return c, nil
}
