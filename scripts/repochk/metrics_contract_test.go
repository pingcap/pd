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
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const prometheusImportPath = "github.com/prometheus/client_golang/prometheus"

func TestPrometheusMetricsContract(t *testing.T) {
	root, err := os.OpenRoot("../..")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })

	fset := token.NewFileSet()
	packages := make(map[string][]*ast.File)
	err = fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		name := entry.Name()
		if entry.IsDir() && path != "." && (strings.HasPrefix(name, ".") || name == "bin" || name == "vendor" || name == "testdata" || name == "_errdoc-generator") {
			return fs.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		source, err := root.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(fset, path, source, 0)
		if err == nil {
			key := filepath.Join(filepath.Dir(path), file.Name.Name)
			packages[key] = append(packages[key], file)
		}
		return err
	})
	require.NoError(t, err)
	checked := 0
	for pkg, files := range packages {
		for _, file := range files {
			if prometheusAlias(file) != "" {
				checked++
				require.Empty(t, prometheusViolations(fset, files), "metrics contract in %s", pkg)
				break
			}
		}
	}
	require.Positive(t, checked)
}

var (
	metricConstructor = regexp.MustCompile(`^New(?:Counter|Gauge|Histogram|Summary)(?:Vec|Func)?$`)
	metricOptions     = regexp.MustCompile(`^(?:Counter|Gauge|Histogram|Summary)Opts$`)
	metricName        = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
)

func prometheusViolations(fset *token.FileSet, files []*ast.File) []string {
	globals := make(map[string]token.Pos)
	values := make(map[token.Pos]ast.Expr)
	for _, file := range files {
		for name, obj := range file.Scope.Objects {
			globals[name] = obj.Pos()
		}
	}

	binding := func(id *ast.Ident) token.Pos {
		if id.Obj != nil {
			return id.Obj.Pos()
		}
		return globals[id.Name]
	}
	constructed, registered := make(map[token.Pos]string), make(map[token.Pos]bool)
	var options []*ast.CompositeLit
	var labelLists []ast.Expr

	for _, file := range files {
		alias := prometheusAlias(file)
		selector := func(expr ast.Expr) string {
			if sel, ok := ast.Unparen(expr).(*ast.SelectorExpr); ok && alias != "" {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == alias && id.Obj == nil {
					return sel.Sel.Name
				}
			}
			return ""
		}
		track := func(target ast.Expr, value ast.Expr) {
			id, ok := ast.Unparen(target).(*ast.Ident)
			call, isCall := ast.Unparen(value).(*ast.CallExpr)
			if ok && isCall && metricConstructor.MatchString(selector(call.Fun)) {
				if pos := binding(id); pos.IsValid() && globals[id.Name] == pos {
					constructed[pos] = id.Name
				}
			}
		}
		for node := range ast.Preorder(file) {
			switch node := node.(type) {
			case *ast.GenDecl:
				var valuesInSpec []ast.Expr
				for _, spec := range node.Specs {
					spec, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					if node.Tok != token.CONST || len(spec.Values) != 0 {
						valuesInSpec = spec.Values
					}
					for i, value := range valuesInSpec {
						if i >= len(spec.Names) {
							break
						}
						values[spec.Names[i].Pos()] = value
						track(spec.Names[i], value)
					}
				}
			case *ast.AssignStmt:
				if len(node.Lhs) != len(node.Rhs) {
					break
				}
				for i, value := range node.Rhs {
					switch node.Tok {
					case token.DEFINE:
						values[node.Lhs[i].Pos()] = value
					case token.ASSIGN:
						track(node.Lhs[i], value)
					}
				}
			case *ast.CallExpr:
				sel, ok := ast.Unparen(node.Fun).(*ast.SelectorExpr)
				if !ok {
					break
				}
				if sel.Sel.Name == "MustRegister" || sel.Sel.Name == "Register" {
					for _, arg := range node.Args {
						if id, ok := ast.Unparen(arg).(*ast.Ident); ok {
							registered[binding(id)] = true
						}
					}
				}
				if name := selector(sel); metricConstructor.MatchString(name) && strings.HasSuffix(name, "Vec") && len(node.Args) > 1 {
					labelLists = append(labelLists, node.Args[1])
				}
			case *ast.CompositeLit:
				if metricOptions.MatchString(selector(node.Type)) {
					options = append(options, node)
				}
			}
		}
	}

	resolve := func(expr ast.Expr) ast.Expr {
		if id, ok := ast.Unparen(expr).(*ast.Ident); ok {
			if value := values[binding(id)]; value != nil {
				return ast.Unparen(value)
			}
		}
		return ast.Unparen(expr)
	}
	var violations []string
	report := func(pos token.Pos, problem string) {
		violations = append(violations, fmt.Sprintf("%s: %s", fset.Position(pos), problem))
	}
	checkLabels := func(expr ast.Expr) {
		if labels, ok := resolve(expr).(*ast.CompositeLit); ok {
			for _, label := range labels.Elts {
				if entry, ok := label.(*ast.KeyValueExpr); ok {
					label = entry.Key
				}
				switch name := metricString(label, resolve); name {
				case "region_id", "peer_id", "start_key", "end_key", "request_id", "trace_id", "txn_ts":
					report(label.Pos(), "unbounded metric label "+name)
				}
			}
		}
	}

	for _, opts := range options {
		var namespace, name string
		for _, expr := range opts.Elts {
			field, ok := expr.(*ast.KeyValueExpr)
			if !ok {
				continue
			}
			switch types.ExprString(field.Key) {
			case "Namespace":
				namespace = metricString(field.Value, resolve)
			case "Name":
				name = metricString(field.Value, resolve)
			case "ConstLabels":
				checkLabels(field.Value)
			}
		}
		if strings.TrimSpace(namespace) == "" {
			report(opts.Pos(), "metric options require a non-empty Namespace")
		}
		if !metricName.MatchString(name) {
			report(opts.Pos(), "metric name must be snake_case")
		}
	}
	for _, labels := range labelLists {
		checkLabels(labels)
	}

	for pos, name := range constructed {
		if !registered[pos] {
			report(pos, name+" must be passed to MustRegister or Register")
		}
	}
	return violations
}

func prometheusAlias(file *ast.File) string {
	for _, spec := range file.Imports {
		if path, _ := strconv.Unquote(spec.Path.Value); path == prometheusImportPath {
			if spec.Name != nil {
				return spec.Name.Name
			}
			return "prometheus"
		}
	}
	return ""
}

func metricString(expr ast.Expr, resolve func(ast.Expr) ast.Expr) string {
	switch value := resolve(expr).(type) {
	case *ast.BasicLit:
		literal, _ := strconv.Unquote(value.Value)
		return literal
	case *ast.BinaryExpr:
		if value.Op == token.ADD {
			return metricString(value.X, resolve) + metricString(value.Y, resolve)
		}
	case *ast.Ident:
		if value != ast.Unparen(expr) {
			return metricString(value, resolve)
		}
	}
	return ""
}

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
