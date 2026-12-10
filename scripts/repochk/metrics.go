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
)

const prometheusImportPath = "github.com/prometheus/client_golang/prometheus"

func checkPrometheusMetrics(root *os.Root) error {
	fset := token.NewFileSet()
	packages := make(map[string][]*ast.File)
	err := fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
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
	if err != nil {
		return err
	}
	checked := 0
	var problems []error
	for _, files := range packages {
		for _, file := range files {
			if prometheusAlias(file) != "" {
				checked++
				for _, violation := range prometheusViolations(fset, files) {
					problems = append(problems, errors.New(violation))
				}
				break
			}
		}
	}
	if checked == 0 {
		return errors.New("no Go packages with Prometheus metrics found")
	}
	return errors.Join(problems...)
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
	var violations []string
	report := func(pos token.Pos, problem string) {
		violations = append(violations, fmt.Sprintf("%s: %s", fset.Position(pos), problem))
	}

	for _, file := range files {
		alias := prometheusAlias(file)
		defaultRegisterers := make(map[token.Pos]bool)
		discarded := make(map[ast.Expr]bool)
		var assignedDefaults []bool
		selector := func(expr ast.Expr) string {
			if sel, ok := ast.Unparen(expr).(*ast.SelectorExpr); ok && alias != "" {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == alias && id.Obj == nil {
					return sel.Sel.Name
				}
			}
			return ""
		}
		var isDefaultRegisterer func(ast.Expr) bool
		isDefaultRegisterer = func(expr ast.Expr) bool {
			switch expr := ast.Unparen(expr).(type) {
			case *ast.Ident:
				return defaultRegisterers[binding(expr)]
			case *ast.SelectorExpr:
				return selector(expr) == "DefaultRegisterer"
			case *ast.CallExpr:
				switch selector(expr.Fun) {
				case "WrapRegistererWith", "WrapRegistererWithPrefix":
					return len(expr.Args) == 2 && isDefaultRegisterer(expr.Args[1])
				}
			}
			return false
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
						id := spec.Names[i]
						values[id.Pos()] = value
						track(id, value)
						if id.Name == "_" {
							discarded[ast.Unparen(value)] = true
						}
						if alias != "" && node.Tok == token.VAR && id.Obj != nil && globals[id.Name] != id.Pos() {
							defaultRegisterers[id.Pos()] = isDefaultRegisterer(value)
						}
					}
				}
			case *ast.AssignStmt:
				// Resolve the right-hand side before updating any registerer bindings.
				assignedDefaults = assignedDefaults[:0]
				if len(node.Lhs) == len(node.Rhs) {
					for i, value := range node.Rhs {
						target := node.Lhs[i]
						if id, ok := ast.Unparen(target).(*ast.Ident); ok && id.Name == "_" {
							discarded[ast.Unparen(value)] = true
						}
						switch node.Tok {
						case token.DEFINE:
							values[target.Pos()] = value
						case token.ASSIGN:
							track(target, value)
						}
						if alias != "" {
							assignedDefaults = append(assignedDefaults, isDefaultRegisterer(value))
						}
					}
				}
				if alias != "" {
					for i, target := range node.Lhs {
						if id, ok := ast.Unparen(target).(*ast.Ident); ok {
							if pos := binding(id); pos.IsValid() && pos != globals[id.Name] {
								defaultRegisterers[pos] = i < len(assignedDefaults) && assignedDefaults[i]
							}
						}
					}
				}
			case *ast.ExprStmt:
				discarded[ast.Unparen(node.X)] = true
			case *ast.GoStmt:
				discarded[node.Call] = true
			case *ast.DeferStmt:
				discarded[node.Call] = true
			case *ast.CallExpr:
				sel, ok := ast.Unparen(node.Fun).(*ast.SelectorExpr)
				if !ok {
					break
				}
				name := selector(sel)
				if (sel.Sel.Name == "MustRegister" || sel.Sel.Name == "Register") &&
					(name != "" || isDefaultRegisterer(sel.X)) {
					for _, arg := range node.Args {
						if id, ok := ast.Unparen(arg).(*ast.Ident); ok {
							registered[binding(id)] = true
						}
					}
					if sel.Sel.Name == "Register" && discarded[node] {
						report(node.Pos(), "Register error discarded. Use MustRegister or handle the error")
					}
				}
				if metricConstructor.MatchString(name) && strings.HasSuffix(name, "Vec") && len(node.Args) > 1 {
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
