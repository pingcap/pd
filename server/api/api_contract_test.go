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

package api

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAPIRouterSwaggerAndErrorContract(t *testing.T) {
	for _, variant := range []string{"default", "with_plugin"} {
		t.Run(variant, func(t *testing.T) {
			ctx := build.Default
			if variant == "with_plugin" {
				ctx.BuildTags = []string{variant}
			}
			paths, err := filepath.Glob("*.go")
			require.NoError(t, err)
			fset := token.NewFileSet()
			files := make(map[string]*ast.File)
			for _, path := range paths {
				match, err := ctx.MatchFile(".", path)
				require.NoError(t, err)
				if match && !strings.HasSuffix(path, "_test.go") {
					file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
					require.NoError(t, err)
					files[path] = file
				}
			}
			// The route contract covers registerFunc calls in server/api/router.go.
			require.Contains(t, files, "router.go")
			require.Empty(t, routerSwaggerViolations(fset, files["router.go"], files))
			for path, file := range files {
				// Transport middleware and pprof can write errors with http.Error.
				transport := path == "middleware.go" || path == "pprof.go"
				require.Empty(t, apiErrorViolations(fset, file, transport), "HTTP error contract in %s", path)
			}
		})
	}
}

type swaggerRoute struct {
	path, method string
}

type apiHandlerMethod struct {
	receiver, method string
}

func routerSwaggerViolations(fset *token.FileSet, router *ast.File, files map[string]*ast.File) []string {
	const exemption = "Intentionally no swagger mark"
	constructors := make(map[string]string)
	annotations := make(map[apiHandlerMethod][]swaggerRoute)
	exempt := make(map[apiHandlerMethod]bool)
	var violations []string
	report := func(node ast.Node, problem string) {
		violations = append(violations, fmt.Sprintf("%s: %s", fset.Position(node.Pos()), problem))
	}
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			if fn.Recv != nil {
				target := apiHandlerMethod{apiTypeName(fn.Recv.List[0].Type), fn.Name.Name}
				doc := fn.Doc.Text()
				annotations[target] = swaggerRoutes(doc)
				if strings.Contains(doc, exemption) {
					exempt[target] = true
					for line := range strings.SplitSeq(doc, "\n") {
						fields := strings.Fields(line)
						if len(fields) > 0 && strings.EqualFold(fields[0], "@Router") {
							report(fn, exemption+" conflicts with @Router")
							break
						}
					}
				}
			} else if results := fn.Type.Results; results != nil && len(results.List) == 1 {
				constructors[fn.Name.Name] = apiTypeName(results.List[0].Type)
			}
		}
	}

	var registered int
	ast.Inspect(router, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || !apiIdent(call.Fun, "registerFunc") {
			return true
		}
		registered++
		if len(call.Args) < 3 {
			report(call, "registerFunc requires a path and handler")
			return true
		}
		path := apiStringLiteral(call.Args[1])
		target, ok := registeredAPIHandler(call.Args[2], constructors)
		if path == "" || !ok {
			report(call, "cannot resolve registerFunc path or handler")
			return true
		}
		if exempt[target] {
			return true
		}

		methods := registeredHTTPMethods(call.Args[3:], apiImports(router)["net/http"])
		for _, method := range methods {
			found := false
			for _, doc := range annotations[target] {
				if doc.path == path && (method == "" || doc.method == method) {
					found = true
					break
				}
			}
			if !found {
				report(call, fmt.Sprintf("%s.%s is missing @Router %s [%s]", target.receiver, target.method, path, method))
			}
		}
		return true
	})
	if registered == 0 {
		report(router, "no registerFunc calls found")
	}
	return violations
}

func swaggerRoutes(doc string) []swaggerRoute {
	var routes []swaggerRoute
	for line := range strings.SplitSeq(doc, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || !strings.EqualFold(fields[0], "@Router") {
			continue
		}
		method := fields[2]
		if len(method) > 2 && strings.HasPrefix(method, "[") && strings.HasSuffix(method, "]") {
			routes = append(routes, swaggerRoute{fields[1], strings.ToLower(method[1 : len(method)-1])})
		}
	}
	return routes
}

func registeredAPIHandler(expr ast.Expr, constructors map[string]string) (apiHandlerMethod, bool) {
	sel, ok := ast.Unparen(expr).(*ast.SelectorExpr)
	if !ok {
		return apiHandlerMethod{}, false
	}
	receiver := ast.Unparen(sel.X)
	if id, ok := receiver.(*ast.Ident); ok && id.Obj != nil {
		switch decl := id.Obj.Decl.(type) {
		case *ast.AssignStmt:
			if len(decl.Lhs) == len(decl.Rhs) {
				for i, lhs := range decl.Lhs {
					if apiIdent(lhs, id.Name) {
						receiver = ast.Unparen(decl.Rhs[i])
						break
					}
				}
			}
		case *ast.ValueSpec:
			if decl.Type != nil {
				receiver = decl.Type
			}
		}
	}
	var typeName string
	switch expr := receiver.(type) {
	case *ast.CallExpr:
		if ctor, ok := ast.Unparen(expr.Fun).(*ast.Ident); ok {
			typeName = constructors[ctor.Name]
		}
	case *ast.UnaryExpr:
		if lit, ok := ast.Unparen(expr.X).(*ast.CompositeLit); expr.Op == token.AND && ok {
			typeName = apiTypeName(lit.Type)
		}
	case *ast.CompositeLit:
		typeName = apiTypeName(expr.Type)
	default:
		typeName = apiTypeName(receiver)
	}
	return apiHandlerMethod{typeName, sel.Sel.Name}, typeName != ""
}

func registeredHTTPMethods(options []ast.Expr, httpAlias string) []string {
	var methods []string
	for _, expr := range options {
		option, ok := ast.Unparen(expr).(*ast.CallExpr)
		if !ok || !apiIdent(option.Fun, "setMethods") {
			continue
		}
		for _, arg := range option.Args {
			if method := apiStringLiteral(arg); method != "" {
				methods = append(methods, strings.ToLower(method))
			} else if sel, ok := ast.Unparen(arg).(*ast.SelectorExpr); ok &&
				apiIdent(sel.X, httpAlias) && strings.HasPrefix(sel.Sel.Name, "Method") {
				methods = append(methods, strings.ToLower(strings.TrimPrefix(sel.Sel.Name, "Method")))
			} else {
				methods = append(methods, "<unresolved method>")
			}
		}
	}
	if len(methods) == 0 {
		return []string{""}
	}
	return methods
}

func apiTypeName(expr ast.Expr) string {
	if ptr, ok := ast.Unparen(expr).(*ast.StarExpr); ok {
		expr = ptr.X
	}
	if id, ok := ast.Unparen(expr).(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

func apiIdent(expr ast.Expr, name string) bool {
	id, ok := ast.Unparen(expr).(*ast.Ident)
	return ok && id.Name == name
}

func apiStringLiteral(expr ast.Expr) string {
	if lit, ok := ast.Unparen(expr).(*ast.BasicLit); ok && lit.Kind == token.STRING {
		value, _ := strconv.Unquote(lit.Value)
		return value
	}
	return ""
}

func apiImports(file *ast.File) map[string]string {
	imports := make(map[string]string)
	for _, spec := range file.Imports {
		path := apiStringLiteral(spec.Path)
		alias := filepath.Base(path)
		if spec.Name != nil {
			alias = spec.Name.Name
		}
		imports[path] = alias
	}
	return imports
}

func apiErrorViolations(fset *token.FileSet, file *ast.File, transport bool) []string {
	imports := apiImports(file)
	var violations []string
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
		if !ok {
			return true
		}
		id, ok := sel.X.(*ast.Ident)
		if !ok || id.Obj != nil {
			return true
		}
		switch sel.Sel.Name {
		case "Error":
			if !transport && id.Name == imports["net/http"] {
				violations = append(violations, fmt.Sprintf("%s: use apiutil.ErrorResp or render.Render instead of http.Error", fset.Position(call.Pos())))
			}
		case "Print", "Println", "Printf":
			if id.Name == imports["fmt"] {
				violations = append(violations, fmt.Sprintf("%s: use structured logging instead of fmt.%s", fset.Position(call.Pos()), sel.Sel.Name))
			}
		}
		return true
	})
	return violations
}

func TestAPIRouterSwaggerAndErrorContractSnippets(t *testing.T) {
	t.Run("Swagger", func(t *testing.T) {
		tests := []struct {
			name, methods, docs, violation string
		}{
			{name: "missing route", methods: ", setMethods(http.MethodGet)", violation: "@Router /example [get]"},
			{name: "exempt route", docs: "// Intentionally no swagger mark for internal use."},
			{name: "contradictory exemption", docs: "// Intentionally no swagger mark for internal use.\n// @Router /example [get]", violation: "conflicts with @Router"},
			{name: "wrong path", methods: ", setMethods(http.MethodGet)", docs: "// @Router /other [get]", violation: "@Router /example [get]"},
			{name: "missing second verb", methods: ", setMethods(http.MethodGet, http.MethodPost)", docs: "// @Router /example [get]", violation: "@Router /example [post]"},
			{name: "missing unrestricted route", violation: "@Router /example"},
			{name: "unrestricted route", docs: "// @Router /example [get]"},
			{name: "both verbs", methods: ", setMethods(http.MethodGet, \"POST\")", docs: "// @Router /example [get]\n// @Router /example [post]"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				fset := token.NewFileSet()
				router, err := parser.ParseFile(fset, "router.go", `package api
import "net/http"
func router() {
	h := newExample()
	registerFunc(nil, "/example", h.Serve`+tt.methods+`)
}
`, parser.ParseComments)
				require.NoError(t, err)
				handler, err := parser.ParseFile(fset, "handler.go", `package api
type example struct{}
type other struct{}
func newExample() *example { return nil }
// @Router /example [get]
func (*other) Serve() {}
`+tt.docs+"\nfunc (*example) Serve() {}", parser.ParseComments)
				require.NoError(t, err)
				problems := routerSwaggerViolations(fset, router, map[string]*ast.File{"router.go": router, "handler.go": handler})
				if tt.violation == "" {
					require.Empty(t, problems)
					return
				}
				require.Len(t, problems, 1)
				require.Contains(t, problems[0], tt.violation)
			})
		}
	})

	t.Run("errors and logging", func(t *testing.T) {
		tests := []struct {
			call, violation string
		}{
			{call: `web.Error(nil, "bad", 400)`, violation: "http.Error"},
			{call: `f.Print("bad")`, violation: "fmt.Print"},
			{call: `f.Println("bad")`, violation: "fmt.Println"},
			{call: `f.Printf("%s", "bad")`, violation: "fmt.Printf"},
			{call: `_ = f.Sprintf("%s", "allowed")`},
			{call: `f := logger{}; f.Printf("%s", "allowed")`},
		}
		for _, tt := range tests {
			t.Run(tt.call, func(t *testing.T) {
				fset := token.NewFileSet()
				file, err := parser.ParseFile(fset, "handler.go", "package api\nimport web \"net/http\"\nimport f \"fmt\"\nfunc handler() { "+tt.call+" }", 0)
				require.NoError(t, err)
				problems := apiErrorViolations(fset, file, false)
				if tt.violation == "" {
					require.Empty(t, problems)
					return
				}
				require.Len(t, problems, 1)
				require.Contains(t, problems[0], tt.violation)
			})
		}
	})
}
