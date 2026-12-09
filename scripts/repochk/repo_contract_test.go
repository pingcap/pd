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
	dir, err := filepath.Abs("../..")
	require.NoError(t, err)
	root, err := os.OpenRoot(dir)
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
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok || len(call.Args) < 2 || !pingcapErrorSelector(call.Fun, "Normalize") {
				return true
			}
			for _, option := range call.Args[1:] {
				code, ok := option.(*ast.CallExpr)
				if !ok || !pingcapErrorSelector(code.Fun, "RFCCodeText") {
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
			return true
		})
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
	cmd.Dir = dir
	tracked, err := cmd.Output()
	require.NoError(t, err)
	require.NotEmpty(t, tracked)
	paths := strings.Split(strings.TrimSuffix(string(tracked), "\x00"), "\x00")
	existingPaths := make([]string, 0, len(paths))
	for _, path := range paths {
		_, err := root.Stat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		require.NoError(t, err)
		existingPaths = append(existingPaths, path)
	}

	t.Run("tracked text", func(t *testing.T) {
		openConflict := []byte(strings.Repeat("<", 7) + " ")
		closeConflict := []byte(strings.Repeat(">", 7) + " ")
		for _, path := range existingPaths {
			info, err := root.Stat(path)
			require.NoError(t, err)
			if !info.Mode().IsRegular() {
				continue
			}

			data, err := root.ReadFile(path)
			require.NoError(t, err)
			if bytes.ContainsRune(data, 0) {
				continue
			}
			lineNumber := 0
			for line := range bytes.Lines(data) {
				lineNumber++
				if bytes.HasPrefix(line, openConflict) || bytes.HasPrefix(line, closeConflict) {
					t.Errorf("%s:%d contains a merge marker", path, lineNumber)
				}
			}
		}
	})

	t.Run("failpoint residue", func(t *testing.T) {
		checkFailpointResidue(t, root, existingPaths)
	})

	t.Run("Markdown", func(t *testing.T) {
		for _, path := range existingPaths {
			if !strings.HasSuffix(path, ".md") {
				continue
			}
			data, err := root.ReadFile(path)
			require.NoError(t, err)
			if isContributorDoc(path) {
				lower := bytes.ToLower(data)
				for _, obsolete := range []string{"gocheck", "-check.f", "$GOPATH/src/github.com/pingcap"} {
					if bytes.Contains(lower, []byte(strings.ToLower(obsolete))) {
						t.Errorf("%s contains obsolete guidance %q", path, obsolete)
					}
				}
			}
			checkMarkdownLinks(t, root, path, data)
		}
	})
}

func isContributorDoc(path string) bool {
	switch path {
	case "AGENTS.md", "CONTRIBUTING.md", "README.md":
		return true
	}
	return strings.HasPrefix(path, "docs/") || strings.HasPrefix(path, ".github/") || strings.HasPrefix(path, ".agents/")
}

func checkFailpointResidue(t *testing.T, root *os.Root, paths []string) {
	t.Helper()
	const stash = "__failpoint_stash__"
	const binding = "__failpoint_binding__"
	// Instrumented test targets read original sources from the stashes kept by
	// failpoint-ctl. A plain go test checks the worktree without this allowance.
	active := os.Getenv("PD_FAILPOINTS_ENABLED") == "1"
	check := func(path string, tracked bool) {
		name := filepath.Base(path)
		if strings.Contains(name, stash) || strings.Contains(name, binding) {
			if active && !tracked {
				if name == "binding"+binding+".go" {
					entries, err := fs.ReadDir(root.FS(), filepath.Dir(path))
					if errors.Is(err, fs.ErrNotExist) {
						return
					}
					require.NoError(t, err)
					for _, entry := range entries {
						if strings.HasSuffix(entry.Name(), ".go"+stash) {
							return
						}
					}
				} else if source, ok := strings.CutSuffix(path, stash); ok && strings.HasSuffix(source, ".go") {
					if _, err := root.Stat(source); err == nil {
						return
					}
				}
			}
			if !tracked {
				_, err := root.Lstat(path)
				if errors.Is(err, fs.ErrNotExist) {
					return
				}
				require.NoError(t, err)
			}
			t.Errorf("%s is a failpoint-ctl artifact", path)
			return
		}
		if !strings.HasSuffix(name, ".go") {
			return
		}

		if active {
			original, err := root.ReadFile(path + stash)
			if err == nil {
				checkFailpointSource(t, path+stash, original)
				return
			}
			require.ErrorIs(t, err, fs.ErrNotExist)
		}
		data, err := root.ReadFile(path)
		if !tracked && errors.Is(err, fs.ErrNotExist) {
			return
		}
		require.NoError(t, err)
		checkFailpointSource(t, path, data)
	}

	tracked := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		tracked[path] = struct{}{}
		check(path, true)
	}
	err := fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() {
			name := entry.Name()
			if name == ".git" || name == ".tools" || name == "bin" || name == "vendor" || strings.HasPrefix(name, ".dashboard") {
				return fs.SkipDir
			}
		} else if _, seen := tracked[path]; !seen {
			check(path, false)
		}
		return nil
	})
	require.NoError(t, err)
}

func checkFailpointSource(t *testing.T, path string, data []byte) {
	t.Helper()
	lineNumber := 0
	for line := range bytes.Lines(data) {
		lineNumber++
		if bytes.Contains(line, []byte("_curpkg_"+`("`)) || bytes.Contains(line, []byte("failpoint.Eval("+"_curpkg_")) {
			t.Errorf("%s:%d contains rewritten failpoint code", path, lineNumber)
		}
	}
}

func pingcapErrorSelector(expr ast.Expr, name string) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "errors"
}

func checkMarkdownLinks(t *testing.T, root *os.Root, path string, data []byte) {
	t.Helper()
	for _, dest := range markdownLinkTargets(string(data)) {
		u, err := url.Parse(dest)
		if err != nil {
			t.Errorf("%s contains an invalid Markdown link %q: %v", path, dest, err)
			continue
		}
		if u.Scheme == "" && u.Host == "" && u.Path != "" && !strings.HasPrefix(u.Path, "/") {
			target := filepath.Join(filepath.Dir(path), filepath.FromSlash(u.Path))
			if _, err := root.Stat(target); err != nil {
				t.Errorf("%s links to %q: %v", path, dest, err)
			}
		}
	}
}

var (
	markdownFence   = regexp.MustCompile("^(?: {0,3})(`{3,}|~{3,})(.*)$")
	markdownTicks   = regexp.MustCompile("`+")
	markdownComment = regexp.MustCompile(`(?s)<!--.*?-->`)
)

const markdownDestination = `(?:<([^<>\n]+)>|((?:[^\s()<>\\]|\\[()\\]|\([^\s()]*\))+))`

var (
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
			for j := i + 1; j < len(ticks); j++ {
				close := ticks[j]
				if close[1]-close[0] == open[1]-open[0] {
					for k := open[0]; k < close[1]; k++ {
						text[k] = ' '
					}
					i = j
					break
				}
			}
		}
		for _, pattern := range []*regexp.Regexp{markdownInlineLink, markdownReferenceDef} {
			for _, match := range pattern.FindAllSubmatch(text, -1) {
				target := string(match[1])
				if target == "" {
					target = strings.NewReplacer(`\(`, "(", `\)`, ")", `\\`, `\`).Replace(string(match[2]))
				}
				targets = append(targets, target)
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
