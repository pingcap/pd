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
	"go/ast"
	"go/parser"
	"go/token"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrometheusMetricsContractSnippets(t *testing.T) {
	const metric = `var count = p.NewCounter(p.CounterOpts{Namespace: "pd", Name: "count_total"})`
	tests := []struct{ name, source, sibling, violation string }{
		{"valid across files", metric, `func init() { p.MustRegister(count) }`, ""},
		{"missing namespace", `var _ = p.CounterOpts{Name: "count"}`, "", "non-empty Namespace"},
		{"invalid name", `var _ = p.GaugeOpts{Namespace: "pd", Name: name}`, `const name = "Bad-" + "Name"`, "snake_case"},
		{"unbounded vector label", `func f() { labels := []string{"region_id"}; p.NewGaugeVec(p.GaugeOpts{Namespace: "pd", Name: "count"}, labels) }`, "", "unbounded metric label region_id"},
		{"unbounded constant label", `var _ = p.GaugeOpts{Namespace: "pd", Name: "count", ConstLabels: labels}`, `const key = "request_id"; var labels = p.Labels{key: "sample"}`, "unbounded metric label request_id"},
		{"unregistered assignment", `var count p.Gauge`, `func f() { count = p.NewGauge(p.GaugeOpts{Namespace: "pd", Name: "count"}) }`, "count must be passed to MustRegister or Register"},
		{"default registerer", metric, `func init() { p.DefaultRegisterer.MustRegister(count) }`, ""},
		{"wrapped registerer", metric, `func f() error { reg := p.WrapRegistererWith(nil, p.DefaultRegisterer); return reg.Register(count) }`, ""},
		{"checked register error", metric, `func init() { if err := p.Register(count); err != nil { panic(err) } }`, ""},
		{"assigned registerer wrapper", metric, `func init() { var reg = p.DefaultRegisterer; reg = p.WrapRegistererWithPrefix("test_", reg); reg.MustRegister(count) }`, ""},
		{"non_default_registerer", metric, `func initReg(reg p.Registerer) { reg.MustRegister(count) }`, "count must be passed to MustRegister or Register"},
		{"discarded_register_error", metric, `func init() { p.DefaultRegisterer.Register(count) }`, "Register error discarded"},
		{"blank register error", metric, `func init() { _ = p.Register(count) }`, "Register error discarded"},
		{"unrelated_register", metric, `type other struct{}; func (other) Register(any) {}; func init() { var o other; o.Register(count) }`, "count must be passed to MustRegister or Register"},
		{"replaced registerer", metric, `func init() { reg := p.DefaultRegisterer; reg = p.NewRegistry(); reg.MustRegister(count) }`, "count must be passed to MustRegister or Register"},
	}
	const imports = "package sample\nimport p \"" + prometheusImportPath + "\"\n"
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fset := token.NewFileSet()
			metrics, err := parser.ParseFile(fset, "metrics.go", imports+tt.source, 0)
			require.NoError(t, err)
			sibling, err := parser.ParseFile(fset, "sibling.go", imports+tt.sibling, 0)
			require.NoError(t, err)
			violations := prometheusViolations(fset, []*ast.File{metrics, sibling})
			if tt.violation == "" {
				require.Empty(t, violations)
			} else {
				require.Len(t, violations, 1)
				require.Contains(t, violations[0], tt.violation)
			}
		})
	}
}
