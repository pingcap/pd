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

package repochk

import (
	"bytes"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestRepoHygieneAndContracts(t *testing.T) {
	root, err := os.OpenRoot("../..")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })

	t.Run("error documents", func(t *testing.T) {
		tomlData, err := root.ReadFile("errors.toml")
		require.NoError(t, err)
		var docs map[string]any
		_, err = toml.Decode(string(tomlData), &docs)
		require.NoError(t, err)

		source, err := root.ReadFile("pkg/errs/errno.go")
		require.NoError(t, err)
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, "pkg/errs/errno.go", source, parser.SkipObjectResolution)
		require.NoError(t, err)
		codeCount := 0
		for node := range ast.Preorder(file) {
			call, ok := node.(*ast.CallExpr)
			if !ok || len(call.Args) < 2 || types.ExprString(call.Fun) != "errors.Normalize" {
				continue
			}
			for _, option := range call.Args[1:] {
				code, ok := option.(*ast.CallExpr)
				if !ok || types.ExprString(code.Fun) != "errors.RFCCodeText" {
					continue
				}
				require.Len(t, code.Args, 1)
				lit, ok := code.Args[0].(*ast.BasicLit)
				require.True(t, ok, "expected a literal error code at %s", fset.Position(code.Pos()))
				value, err := strconv.Unquote(lit.Value)
				require.NoError(t, err)
				if strings.HasPrefix(value, "PD:") {
					require.Contains(t, docs, value, "missing error documentation for %s", fset.Position(code.Pos()))
					codeCount++
				}
			}
		}
		require.Positive(t, codeCount)
	})

	t.Run("module dependencies", func(t *testing.T) {
		for _, module := range []string{".", "client", "tools", "tests/integrations"} {
			for _, file := range []string{"go.mod", "go.sum"} {
				path := filepath.Join(module, file)
				data, err := root.ReadFile(path)
				require.NoError(t, err)
				require.NotContains(t, string(data), "github.com/pingcap/errcode", "%s uses the banned dependency", path)
			}
		}
	})

	_, err = root.Stat(".git")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("skipping git-tracked checks outside a git checkout")
	}
	require.NoError(t, err)

	cmd := exec.CommandContext(t.Context(), "git", "ls-files", "-z")
	cmd.Dir = root.Name()
	tracked, err := cmd.Output()
	require.NoError(t, err)
	require.NotEmpty(t, tracked)
	paths := strings.Split(strings.TrimSuffix(string(tracked), "\x00"), "\x00")

	t.Run("tracked text", func(t *testing.T) {
		conflict := regexp.MustCompile("(?m)^(?:<{7}|>{7}) ")
		for _, path := range paths {
			info, err := root.Stat(path)
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			require.NoError(t, err)
			if !info.Mode().IsRegular() {
				continue
			}

			data, err := root.ReadFile(path)
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			require.NoError(t, err)
			if !bytes.ContainsRune(data, 0) {
				reportMatches(t, path, data, conflict, "contains a merge marker")
			}
		}
	})

	t.Run("failpoint residue", func(t *testing.T) {
		// The full test suite also runs while failpoint-ctl has rewritten sources.
		// make check runs this contract on the restored worktree.
		if os.Getenv("PD_FAILPOINTS_ENABLED") == "1" {
			t.Skip("failpoints are enabled")
		}
		checkFailpointResidue(t, root, paths)
	})

	t.Run("Markdown", func(t *testing.T) {
		for _, path := range paths {
			if !strings.HasSuffix(path, ".md") {
				continue
			}
			data, err := root.ReadFile(path)
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			require.NoError(t, err)
			if contributorDoc.MatchString(path) {
				reportMatches(t, path, data, obsoleteGuidance, "contains obsolete guidance")
			}
			for _, dest := range markdownLinkTargets(string(data)) {
				u, err := url.Parse(dest)
				switch {
				case err != nil:
					t.Errorf("%s contains an invalid Markdown link %q: %v", path, dest, err)
				case u.Scheme == "" && u.Host == "" && u.Path != "" && !strings.HasPrefix(u.Path, "/"):
					target := filepath.Join(filepath.Dir(path), filepath.FromSlash(u.Path))
					if _, err := root.Stat(target); err != nil {
						t.Errorf("%s links to %q: %v", path, dest, err)
					}
				}
			}
		}
	})
}

var (
	contributorDoc   = regexp.MustCompile(`^(?:(?:AGENTS|CONTRIBUTING|README)\.md$|(?:docs|\.github|\.agents)/)`)
	obsoleteGuidance = regexp.MustCompile(`(?i)gocheck|-check\.f|\$GOPATH/src/github\.com/pingcap`)
)

func reportMatches(t *testing.T, path string, data []byte, pattern *regexp.Regexp, message string) {
	t.Helper()
	for _, match := range pattern.FindAllIndex(data, -1) {
		t.Errorf("%s:%d %s %q", path, 1+bytes.Count(data[:match[0]], []byte("\n")), message, data[match[0]:match[1]])
	}
}

func checkFailpointResidue(t *testing.T, root *os.Root, paths []string) {
	t.Helper()
	rewritten := regexp.MustCompile(`_curpkg_\("` + `|failpoint\.Eval\(` + "_curpkg_")
	check := func(path string) error {
		name := filepath.Base(path)
		if strings.Contains(name, "__failpoint_stash__") || strings.Contains(name, "__failpoint_binding__") {
			t.Errorf("%s is a failpoint-ctl artifact", path)
		} else if strings.HasSuffix(name, ".go") {
			data, err := root.ReadFile(path)
			if err == nil {
				reportMatches(t, path, data, rewritten, "contains rewritten failpoint code")
			} else if !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
		return nil
	}
	tracked := make(map[string]bool, len(paths))
	for _, path := range paths {
		tracked[path] = true
		require.NoError(t, check(path))
	}
	require.NoError(t, fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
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
	}))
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
	for line := range strings.SplitSeq(data, "\n") {
		line = strings.TrimSuffix(line, "\r")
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

func TestMarkdownLinkTargets(t *testing.T) {
	data := strings.Join([]string{
		"[doc](../README.md#setup)",
		"[`option`](guide.md)",
		"[doc][ref]",
		"[ref]: <dir with spaces/ref.md> \"Title\"",
		"[^1]: This is a footnote with [a link](note.md).",
		"![diagram](asset(1).svg)",
		"`[inline example](missing.md)`",
		"``[inline example](missing.md) ` ``",
		"<!-- [comment example](missing.md) -->",
		"  ````markdown",
		"[fenced example](missing.md)",
		"```",
		"[ref]: missing.md",
		"  ````",
		"~~~ md",
		"[tilde example](missing.md)",
		"~~~~",
		"[doc](final.md \"Title\")",
	}, "\n")
	require.ElementsMatch(t, []string{"../README.md#setup", "guide.md", "dir with spaces/ref.md", "note.md", "asset(1).svg", "final.md"}, markdownLinkTargets(data))
}
