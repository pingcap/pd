// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

func main() {
	if err := checkRepo(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func checkRepo() error {
	root, err := os.OpenRoot(".")
	if err != nil {
		return err
	}
	defer root.Close()

	if _, err := root.Stat(".git"); errors.Is(err, fs.ErrNotExist) {
		fmt.Println("repochk: skipping repository checks outside a git checkout")
		return nil
	} else if err != nil {
		return err
	}

	cmd := exec.Command("git", "ls-files", "-z")
	cmd.Stderr = os.Stderr
	tracked, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("git ls-files: %w", err)
	}
	if len(tracked) == 0 {
		return errors.New("git ls-files returned no tracked files")
	}
	paths := strings.Split(strings.TrimSuffix(string(tracked), "\x00"), "\x00")
	return errors.Join(checkTrackedFiles(root, paths), checkFailpointResidue(root, paths), checkPrometheusMetrics(root))
}

var (
	mergeMarker      = regexp.MustCompile("(?m)^(?:<{7}|>{7}) ")
	contributorDoc   = regexp.MustCompile(`^(?:(?:AGENTS|CONTRIBUTING|README)\.md$|(?:docs|\.github|\.agents)/)`)
	obsoleteGuidance = regexp.MustCompile(`(?i)\bgocheck\b|-check\.f|\$GOPATH/src/github\.com/pingcap`)
)

func checkTrackedFiles(root *os.Root, paths []string) error {
	var problems []error
	for _, path := range paths {
		info, err := root.Stat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return errors.Join(append(problems, err)...)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		data, err := root.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return errors.Join(append(problems, err)...)
		}
		if !bytes.ContainsRune(data, 0) {
			problems = append(problems, patternErrors(path, data, mergeMarker, "contains a merge marker")...)
		}
		if strings.HasSuffix(path, ".md") {
			problems = append(problems, checkMarkdownLinks(root, path, data)...)
		}
	}
	return errors.Join(problems...)
}

func checkMarkdownLinks(root *os.Root, path string, data []byte) []error {
	var problems []error
	if contributorDoc.MatchString(path) {
		problems = append(problems, patternErrors(path, data, obsoleteGuidance, "contains obsolete guidance")...)
	}
	for _, dest := range markdownLinkTargets(string(data)) {
		u, err := url.Parse(dest)
		switch {
		case err != nil:
			problems = append(problems, fmt.Errorf("%s contains an invalid Markdown link %q: %w", path, dest, err))
		case u.Scheme == "" && u.Host == "" && u.Path != "" && !strings.HasPrefix(u.Path, "/"):
			target := filepath.Join(filepath.Dir(path), filepath.FromSlash(u.Path))
			if _, err := root.Stat(target); err != nil {
				problems = append(problems, fmt.Errorf("%s links to %q: %w", path, dest, err))
			}
		}
	}
	return problems
}

func patternErrors(path string, data []byte, pattern *regexp.Regexp, message string) []error {
	var problems []error
	for _, match := range pattern.FindAllIndex(data, -1) {
		line := 1 + bytes.Count(data[:match[0]], []byte("\n"))
		problems = append(problems, fmt.Errorf("%s:%d %s %q", path, line, message, data[match[0]:match[1]]))
	}
	return problems
}

func checkFailpointResidue(root *os.Root, paths []string) error {
	rewritten := regexp.MustCompile(`_curpkg_\("` + `|failpoint\.Eval\(` + "_curpkg_")
	var problems []error
	check := func(path string) error {
		name := filepath.Base(path)
		if strings.Contains(name, "__failpoint_stash__") || strings.Contains(name, "__failpoint_binding__") {
			problems = append(problems, fmt.Errorf("%s is a failpoint-ctl artifact", path))
		} else if strings.HasSuffix(name, ".go") {
			data, err := root.ReadFile(path)
			if err == nil {
				problems = append(problems, patternErrors(path, data, rewritten, "contains rewritten failpoint code")...)
			} else if !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
		return nil
	}
	tracked := make(map[string]bool, len(paths))
	for _, path := range paths {
		tracked[path] = true
		if err := check(path); err != nil {
			return errors.Join(append(problems, err)...)
		}
	}
	err := fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() {
			switch name := entry.Name(); {
			case name == ".git", name == ".tools", name == "bin", name == "vendor", name == "_errdoc-generator", strings.HasPrefix(name, ".dashboard"):
				return fs.SkipDir
			}
		} else if !tracked[path] {
			return check(path)
		}
		return nil
	})
	return errors.Join(append(problems, err)...)
}

const markdownDestination = `(?:<([^<>\n]+)>|((?:[^\s()<>\\]|\\[()\\]|\([^\s()]*\))+))`

var (
	markdownFence        = regexp.MustCompile("^ {0,3}(`{3,}|~{3,})(.*)$")
	markdownTicks        = regexp.MustCompile("`+")
	markdownComment      = regexp.MustCompile(`(?s)<!--.*?-->`)
	markdownUnescape     = strings.NewReplacer(`\(`, "(", `\)`, ")", `\\`, `\`)
	markdownInlineLink   = regexp.MustCompile(`\[[^\[\]\n]*\]\([ \t]*` + markdownDestination + `(?:[ \t]+(?:"[^"\n]*"|'[^'\n]*'|\([^()\n]*\)))?[ \t]*\)`)
	markdownReferenceDef = regexp.MustCompile(`(?m)^ {0,3}\[[^\^\[\]\n][^\[\]\n]*\]:[ \t]*` + markdownDestination + `(?:[ \t]+.*)?[ \t]*$`)
)

func markdownLinkTargets(data string) []string {
	var prose strings.Builder
	var fence string
	canIndentCode := true
	for line := range strings.SplitSeq(data, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if strings.Trim(line, " \t") == "" {
			canIndentCode = true
			prose.WriteByte('\n')
			continue
		}
		if fence == "" && canIndentCode &&
			(strings.HasPrefix(line, "    ") || strings.HasPrefix(strings.TrimLeft(line, " "), "\t")) {
			prose.WriteByte('\n')
			continue
		}
		canIndentCode = false
		if match := markdownFence.FindStringSubmatch(line); match != nil {
			marker, info := match[1], match[2]
			switch {
			case fence == "" && (marker[0] == '~' || !strings.Contains(info, "`")):
				fence = marker
			case fence != "" && strings.HasPrefix(marker, fence) && strings.TrimSpace(info) == "":
				fence = ""
			case fence == "":
				prose.WriteString(line)
			}
		} else if fence == "" {
			prose.WriteString(line)
		}
		prose.WriteByte('\n')
	}

	var targets []string
	for paragraph := range strings.SplitSeq(markdownComment.ReplaceAllString(prose.String(), ""), "\n\n") {
		text := []byte(paragraph)
		ticks := markdownTicks.FindAllStringIndex(paragraph, -1)
		for i := 0; i < len(ticks); i++ {
			open := ticks[i]
			for j, close := range ticks[i+1:] {
				if close[1]-close[0] == open[1]-open[0] {
					copy(text[open[0]:close[1]], strings.Repeat(" ", close[1]-open[0]))
					i += j + 1
					break
				}
			}
		}
		for _, pattern := range []*regexp.Regexp{markdownInlineLink, markdownReferenceDef} {
			for _, match := range pattern.FindAllSubmatch(text, -1) {
				if len(match[1]) > 0 {
					targets = append(targets, string(match[1]))
				} else {
					targets = append(targets, markdownUnescape.Replace(string(match[2])))
				}
			}
		}
	}
	return targets
}
