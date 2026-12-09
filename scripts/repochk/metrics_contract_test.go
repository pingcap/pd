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
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const prometheusImportPath = "github.com/prometheus/client_golang/prometheus"

func TestPrometheusMetricsContract(t *testing.T) {
	rootPath, err := filepath.Abs("../..")
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(rootPath, "go.mod"))
	root, err := os.OpenRoot(rootPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })

	fset := token.NewFileSet()
	dirs := make(map[string]struct{})
	err = fs.WalkDir(root.FS(), ".", func(filePath string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if filePath != "." && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "bin" || entry.Name() == "vendor") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		dir := path.Dir(filePath)
		if _, found := dirs[dir]; found {
			return nil
		}
		source, err := root.ReadFile(filePath)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if bytes.Contains(source, []byte(prometheusImportPath)) {
			dirs[dir] = struct{}{}
		}
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, dirs)

	for dir := range dirs {
		entries, err := fs.ReadDir(root.FS(), dir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		require.NoError(t, err)
		var files []*ast.File
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
				continue
			}
			filePath := path.Join(dir, entry.Name())
			source, err := root.ReadFile(filePath)
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			require.NoError(t, err)
			file, err := parser.ParseFile(fset, filepath.Join(rootPath, filePath), source, 0)
			require.NoError(t, err)
			files = append(files, file)
		}
		require.Empty(t, prometheusViolations(fset, files), "metrics contract in %s", dir)
	}
}

var (
	metricConstructor = regexp.MustCompile(`^New(?:Counter|Gauge|Histogram|Summary)(?:Vec|Func)?$`)
	metricOptions     = regexp.MustCompile(`^(?:Counter|Gauge|Histogram|Summary)Opts$`)
	metricName        = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
)

func prometheusViolations(fset *token.FileSet, files []*ast.File) []string {
	globals := make(map[string]*ast.Ident)
	constValues := make(map[string]ast.Expr)
	for _, file := range files {
		for _, decl := range file.Decls {
			group, ok := decl.(*ast.GenDecl)
			if !ok || (group.Tok != token.CONST && group.Tok != token.VAR) {
				continue
			}
			var previousValues []ast.Expr
			for _, spec := range group.Specs {
				spec := spec.(*ast.ValueSpec)
				if len(spec.Values) > 0 {
					previousValues = spec.Values
				}
				for i, id := range spec.Names {
					globals[id.Name] = id
					if group.Tok == token.CONST && len(previousValues) == len(spec.Names) {
						constValues[id.Name] = previousValues[i]
					}
				}
			}
		}
	}
	resolve := func(expr ast.Expr) ast.Expr { return metricValue(expr, globals, constValues) }
	global := func(id *ast.Ident) *ast.Ident {
		name := globals[id.Name]
		if name != nil && (id.Obj == nil || id.Obj == name.Obj) {
			return name
		}
		return nil
	}
	constructed := make(map[*ast.Ident]struct{})
	registered := make(map[*ast.Ident]bool)
	var violations []string
	report := func(pos token.Pos, problem string) {
		violations = append(violations, fmt.Sprintf("%s: %s", fset.Position(pos), problem))
	}
	for _, file := range files {
		prometheus := metricImportName(file, prometheusImportPath)
		if prometheus == "" {
			continue
		}
		collectors := metricImportName(file, prometheusImportPath+"/collectors")
		// Track local bindings by declaration position so shadowed names stay distinct.
		defaultRegisterers := make(map[token.Pos]bool)
		metricCall := func(expr ast.Expr, pattern *regexp.Regexp) *ast.CallExpr {
			call, ok := ast.Unparen(expr).(*ast.CallExpr)
			if ok && pattern.MatchString(metricSelector(call.Fun, prometheus)) {
				return call
			}
			return nil
		}

		ast.Inspect(file, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.CallExpr:
				sel, ok := ast.Unparen(node.Fun).(*ast.SelectorExpr)
				if !ok {
					break
				}
				if prometheusRegistration(sel, prometheus, "MustRegister", defaultRegisterers) {
					for _, arg := range node.Args {
						if id, ok := ast.Unparen(arg).(*ast.Ident); ok {
							if id := global(id); id != nil {
								registered[id] = true
							}
						}
					}
				}
				if prometheusRegistration(sel, prometheus, "Register", defaultRegisterers) && !registersGoCollector(node, collectors) {
					report(node.Pos(), "use MustRegister instead of Register")
				}
				name := metricSelector(sel, prometheus)
				if metricConstructor.MatchString(name) && strings.HasSuffix(name, "Vec") && len(node.Args) > 1 {
					labels, ok := resolve(node.Args[1]).(*ast.CompositeLit)
					if ok {
						for _, item := range labels.Elts {
							if label, _ := metricString(item, resolve); isUnboundedMetricLabel(label) {
								report(item.Pos(), "unbounded metric label "+label)
							}
						}
					}
				}
			case *ast.CompositeLit:
				if metricOptions.MatchString(metricSelector(node.Type, prometheus)) {
					checkMetricOptions(node, resolve, report)
				}
			case *ast.ValueSpec:
				for i, value := range node.Values {
					id := node.Names[i]
					if globals[id.Name] == id {
						if metricCall(value, metricConstructor) != nil {
							constructed[id] = struct{}{}
						}
					} else if pos := metricBindingPosition(id); pos.IsValid() && len(node.Names) == len(node.Values) {
						defaultRegisterers[pos] = isDefaultRegisterer(value, prometheus, defaultRegisterers)
					}
				}
			case *ast.AssignStmt:
				// Resolve all values before updating any of the assigned bindings.
				defaults := make([]bool, len(node.Lhs))
				if len(node.Lhs) == len(node.Rhs) {
					for i, value := range node.Rhs {
						defaults[i] = isDefaultRegisterer(value, prometheus, defaultRegisterers)
					}
				}
				for i, target := range node.Lhs {
					id, ok := ast.Unparen(target).(*ast.Ident)
					if !ok {
						continue
					}
					if name := global(id); name != nil {
						if node.Tok == token.ASSIGN && len(node.Lhs) == len(node.Rhs) && metricCall(node.Rhs[i], metricConstructor) != nil {
							constructed[name] = struct{}{}
						}
					} else if pos := metricBindingPosition(id); pos.IsValid() {
						defaultRegisterers[pos] = defaults[i]
					}
				}
			}
			return true
		})
	}
	for id := range constructed {
		if !registered[id] {
			report(id.Pos(), id.Name+" must be passed to MustRegister")
		}
	}
	return violations
}

func metricImportName(file *ast.File, importPath string) string {
	for _, spec := range file.Imports {
		if name, _ := strconv.Unquote(spec.Path.Value); name == importPath {
			if spec.Name != nil {
				return spec.Name.Name
			}
			return path.Base(importPath)
		}
	}
	return ""
}

func metricSelector(expr ast.Expr, importName string) string {
	if sel, ok := ast.Unparen(expr).(*ast.SelectorExpr); ok {
		if id, ok := sel.X.(*ast.Ident); ok && id.Obj == nil && id.Name == importName {
			return sel.Sel.Name
		}
	}
	return ""
}

func metricBindingPosition(id *ast.Ident) token.Pos {
	if id.Obj == nil {
		return token.NoPos
	}
	return id.Obj.Pos()
}

func prometheusRegistration(sel *ast.SelectorExpr, importName, method string, defaultRegisterers map[token.Pos]bool) bool {
	return sel.Sel.Name == method &&
		(metricSelector(sel, importName) == method || isDefaultRegisterer(sel.X, importName, defaultRegisterers))
}

func isDefaultRegisterer(expr ast.Expr, importName string, defaultRegisterers map[token.Pos]bool) bool {
	switch expr := ast.Unparen(expr).(type) {
	case *ast.Ident:
		return defaultRegisterers[metricBindingPosition(expr)]
	case *ast.SelectorExpr:
		return metricSelector(expr, importName) == "DefaultRegisterer"
	case *ast.CallExpr:
		switch metricSelector(expr.Fun, importName) {
		case "WrapRegistererWith", "WrapRegistererWithPrefix":
			return len(expr.Args) == 2 && isDefaultRegisterer(expr.Args[1], importName, defaultRegisterers)
		}
	}
	return false
}

// PromHandler replaces the default Go collector and handles registration errors.
func registersGoCollector(call *ast.CallExpr, collectors string) bool {
	if len(call.Args) != 1 {
		return false
	}
	collector, ok := ast.Unparen(call.Args[0]).(*ast.CallExpr)
	return ok && metricSelector(collector.Fun, collectors) == "NewGoCollector"
}

func metricValue(expr ast.Expr, globals map[string]*ast.Ident, constValues map[string]ast.Expr) ast.Expr {
	expr = ast.Unparen(expr)
	visited := make(map[*ast.Ident]struct{})
resolve:
	for id, ok := expr.(*ast.Ident); ok; id, ok = expr.(*ast.Ident) {
		if _, seen := visited[id]; seen {
			break
		}
		visited[id] = struct{}{}
		obj := id.Obj
		if global := globals[id.Name]; global != nil && (obj == nil || obj == global.Obj) {
			if value := constValues[id.Name]; value != nil {
				expr = ast.Unparen(value)
				continue
			}
			obj = global.Obj
		}
		if obj == nil {
			break
		}
		switch stmt := obj.Decl.(type) {
		case *ast.ValueSpec:
			if len(stmt.Names) != len(stmt.Values) {
				break
			}
			for i, name := range stmt.Names {
				if name.Name == id.Name {
					expr = ast.Unparen(stmt.Values[i])
					continue resolve
				}
			}
		case *ast.AssignStmt:
			if stmt.Tok != token.DEFINE || len(stmt.Lhs) != len(stmt.Rhs) {
				break
			}
			for i, lhs := range stmt.Lhs {
				if name, ok := lhs.(*ast.Ident); ok && name.Name == id.Name {
					expr = ast.Unparen(stmt.Rhs[i])
					continue resolve
				}
			}
		}
		break
	}
	return expr
}

func metricString(expr ast.Expr, resolve func(ast.Expr) ast.Expr) (string, bool) {
	switch value := resolve(expr).(type) {
	case *ast.BasicLit:
		if value.Kind == token.STRING {
			result, err := strconv.Unquote(value.Value)
			return result, err == nil
		}
	case *ast.BinaryExpr:
		if value.Op == token.ADD {
			left, leftOK := metricString(value.X, resolve)
			right, rightOK := metricString(value.Y, resolve)
			return left + right, leftOK && rightOK
		}
	}
	return "", false
}

func checkMetricOptions(opts *ast.CompositeLit, resolve func(ast.Expr) ast.Expr, report func(token.Pos, string)) {
	hasNamespace := false
	for _, item := range opts.Elts {
		field, ok := item.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		key, ok := field.Key.(*ast.Ident)
		if !ok {
			continue
		}
		switch key.Name {
		case "Namespace":
			namespace, ok := metricString(field.Value, resolve)
			hasNamespace = ok && strings.TrimSpace(namespace) != ""
		case "Name":
			if name, ok := metricString(field.Value, resolve); ok && !metricName.MatchString(name) {
				report(field.Value.Pos(), "metric name must be snake_case")
			}
		case "ConstLabels":
			labels, ok := resolve(field.Value).(*ast.CompositeLit)
			if !ok {
				continue
			}
			for _, item := range labels.Elts {
				entry, ok := item.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				if label, ok := metricString(entry.Key, resolve); ok && isUnboundedMetricLabel(label) {
					report(entry.Key.Pos(), "unbounded metric label "+label)
				}
			}
		}
	}
	if !hasNamespace {
		report(opts.Pos(), "metric options require a non-empty Namespace")
	}
}

func isUnboundedMetricLabel(label string) bool {
	switch label {
	case "region_id", "peer_id", "start_key", "end_key", "request_id", "trace_id", "txn_ts":
		return true
	default:
		return false
	}
}

func TestPrometheusMetricsContractSnippets(t *testing.T) {
	const imports = "package sample\nimport p \"" + prometheusImportPath + "\"\n"
	const counter = "var count = p.NewCounter(p.CounterOpts{Namespace: \"pd\"})"
	tests := []struct {
		name, source, registration, violation string
	}{
		{name: "register", source: "func init() { p.Register(nil) }", violation: "use MustRegister"},
		{name: "default registerer", source: "func init() { p.DefaultRegisterer.Register(nil) }", violation: "use MustRegister"},
		{name: "register replacement Go collector", registration: "import c \"" + prometheusImportPath + "/collectors\"\nfunc f() error { return p.Register(c.NewGoCollector()) }"},
		{name: "missing namespace", source: "var _ = p.CounterOpts{Name: \"count\"}", violation: "non-empty Namespace"},
		{name: "missing namespace in sibling file", registration: "var _ = p.CounterOpts{Name: \"count\"}", violation: "non-empty Namespace"},
		{name: "empty namespace", source: "const ns = \"\"; var _ = p.GaugeOpts{Namespace: ns}", violation: "non-empty Namespace"},
		{name: "short declaration namespace", source: `func f() { namespace := "pd"; _ = p.GaugeOpts{Namespace: namespace, Name: "count"} }`},
		{name: "invalid name", source: "var _ = p.HistogramOpts{Namespace: \"pd\", Name: \"Bad-Name\"}", violation: "snake_case"},
		{name: "const name in another file", source: "var _ = p.HistogramOpts{Namespace: \"pd\", Name: name}", registration: "const (first = \"bad-\" + \"name\"; name)", violation: "snake_case"},
		{name: "unbounded label", source: "func f() { p.NewSummaryVec(p.SummaryOpts{Namespace: \"pd\"}, []string{\"request_id\"}) }", violation: "unbounded metric label request_id"},
		{name: "unbounded label variable", source: "var labels = []string{\"region_id\"}; func f() { p.NewGaugeVec(p.GaugeOpts{Namespace: \"pd\"}, labels) }", violation: "unbounded metric label region_id"},
		{
			name:      "short declaration labels",
			source:    `func f() { labels := []string{"region_id"}; _ = p.NewGaugeVec(p.GaugeOpts{Namespace: "pd", Name: "count"}, labels) }`,
			violation: "unbounded metric label region_id",
		},
		{name: "const label", source: "const label = \"peer\"+\"_id\"; var labels = []string{label}; func f() { p.NewGaugeVec(p.GaugeOpts{Namespace: \"pd\"}, labels) }", violation: "unbounded metric label peer_id"},
		{name: "unbounded const labels key", source: "var _ = p.GaugeOpts{Namespace: \"pd\", ConstLabels: labels}", registration: "const key = \"request\"+\"_id\"; var labels = p.Labels{\"role\": \"pd\", key: \"sample\"}", violation: "unbounded metric label request_id"},
		{
			name:      "short declaration const labels",
			source:    `func f() { labels := p.Labels{"request_id": "x"}; _ = p.GaugeOpts{Namespace: "pd", Name: "count", ConstLabels: labels} }`,
			violation: "unbounded metric label request_id",
		},
		{name: "unregistered declaration", source: "var count = p.NewCounter(p.CounterOpts{Namespace: \"pd\"})", violation: "count must be passed to MustRegister"},
		{name: "unregistered declaration in sibling file", registration: "var count = p.NewCounter(p.CounterOpts{Namespace: \"pd\"})", violation: "count must be passed to MustRegister"},
		{name: "unregistered assignment", source: "var count p.Gauge; func f() { count = p.NewGauge(p.GaugeOpts{Namespace: \"pd\"}) }", violation: "count must be passed to MustRegister"},
		{name: "unregistered assignment in sibling file", source: "var count p.Gauge", registration: "func f() { count = p.NewGauge(p.GaugeOpts{Namespace: \"pd\"}) }", violation: "count must be passed to MustRegister"},
		{name: "local registerer", source: "var count = p.NewCounter(p.CounterOpts{Namespace: \"pd\"}); func f(reg p.Registerer) { reg.MustRegister(count) }", violation: "count must be passed to MustRegister"},
		{name: "shadowed registration", source: "var count = p.NewCounter(p.CounterOpts{Namespace: \"pd\"}); func f(count p.Counter) { p.MustRegister(count) }", violation: "count must be passed to MustRegister"},
		{name: "registered in another file", source: "const ns = \"pd\"; var count = p.NewCounter(p.CounterOpts{Namespace: ns, Name: \"count_total\"})", registration: "func init() { p.MustRegister(count) }"},
		{name: "registered via default registerer", source: "var count = p.NewCounter(p.CounterOpts{Namespace: \"pd\"})", registration: "func init() { p.DefaultRegisterer.MustRegister(count) }"},
		{
			name:   "registerer wrapped after declaration",
			source: counter,
			registration: `func init() {
				reg := p.DefaultRegisterer
				reg = p.WrapRegistererWith(p.Labels{"a": "b"}, reg)
				reg.MustRegister(count)
			}`,
		},
		{
			name:   "registerer initialized with prefix",
			source: counter,
			registration: `func init() {
				reg := p.WrapRegistererWithPrefix("x_", p.DefaultRegisterer)
				reg.MustRegister(count)
			}`,
		},
		{
			name:         "direct wrapped default registerer",
			source:       counter,
			registration: `func init() { p.WrapRegistererWith(p.Labels{"a": "b"}, p.DefaultRegisterer).MustRegister(count) }`,
		},
		{
			name:   "wrapped registerer parameter",
			source: counter,
			registration: `func f(reg p.Registerer) {
				reg = p.WrapRegistererWith(p.Labels{"a": "b"}, reg)
				reg.MustRegister(count)
			}`,
			violation: "count must be passed to MustRegister",
		},
		{
			name:   "default registerer reassigned to custom registerer",
			source: counter,
			registration: `func f(custom p.Registerer) {
				reg := p.DefaultRegisterer
				reg = custom
				reg.MustRegister(count)
			}`,
			violation: "count must be passed to MustRegister",
		},
		{
			name: "register via default registerer variable",
			source: `func f() error {
				reg := p.DefaultRegisterer
				return reg.Register(nil)
			}`,
			violation: "use MustRegister",
		},
		{
			name: "register replacement Go collector via default registerer variable",
			registration: "import c \"" + prometheusImportPath + "/collectors\"\n" + `func f() error {
				reg := p.WrapRegistererWith(nil, p.DefaultRegisterer)
				return reg.Register(c.NewGoCollector())
			}`,
		},
		{name: "local metrics and descriptors", source: "var desc = p.NewDesc(\"x\", \"x\", nil, nil); func f() { var local = p.NewGauge(p.GaugeOpts{Namespace: \"pd\"}); _ = local }"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fset := token.NewFileSet()
			metrics, err := parser.ParseFile(fset, "metrics.go", imports+tt.source, 0)
			require.NoError(t, err)
			other, err := parser.ParseFile(fset, "register.go", imports+tt.registration, 0)
			require.NoError(t, err)
			violations := prometheusViolations(fset, []*ast.File{metrics, other})
			if tt.violation == "" {
				require.Empty(t, violations)
				return
			}
			require.Len(t, violations, 1)
			require.Contains(t, violations[0], tt.violation)
		})
	}
}
