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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestMarkdownLinkTargets(t *testing.T) {
	data := strings.Join([]string{
		"\t[start-of-document example](missing.md)",
		"[doc](../README.md#setup)",
		"    [paragraph continuation](continuation.md)",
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
		"",
		"    [indented example](missing.md)",
		"",
		" \t[indented continuation](missing.md)",
		"[prose after code](after.md)",
	}, "\n")
	require.ElementsMatch(t, []string{
		"../README.md#setup", "continuation.md", "guide.md", "dir with spaces/ref.md", "note.md", "asset(1).svg", "final.md", "after.md",
	}, markdownLinkTargets(data))
}
