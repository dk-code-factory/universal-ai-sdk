package agents

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

func TestTopLevelTestsUseParallel(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			name := entry.Name()
			if path != "." && (strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "vendor" || name == "node_modules" || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") || strings.HasPrefix(entry.Name(), ".") || strings.HasPrefix(entry.Name(), "_") {
			return nil
		}
		// Parse every platform's tests, including files excluded by build tags.
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		for _, fn := range testsMissingParallel(file) {
			t.Errorf("%s: %s must call t.Parallel() so top-level tests run concurrently. Add it near the start of the test. For process-wide state or resource measurements, use an isolated subprocess and keep the parent parallel (see isolatedTestProcess in parallel_process_test.go). Subtests sharing a fixture may remain sequential.", fset.Position(fn.Pos()), fn.Name.Name)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func testsMissingParallel(file *ast.File) []*ast.FuncDecl {
	testingName := ""
	for _, imp := range file.Imports {
		if path, err := strconv.Unquote(imp.Path.Value); err == nil && path == "testing" {
			testingName = "testing"
			if imp.Name != nil {
				testingName = imp.Name.Name
			}
		}
	}
	var missing []*ast.FuncDecl
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Body == nil || fn.Type.Results != nil || !strings.HasPrefix(fn.Name.Name, "Test") {
			continue
		}
		suffix, _ := utf8.DecodeRuneInString(strings.TrimPrefix(fn.Name.Name, "Test"))
		if unicode.IsLower(suffix) || len(fn.Type.Params.List) != 1 {
			continue
		}
		param := fn.Type.Params.List[0]
		ptr, ok := param.Type.(*ast.StarExpr)
		if !ok {
			continue
		}
		isTestingT := false
		if sel, ok := ptr.X.(*ast.SelectorExpr); ok {
			pkg, ok := sel.X.(*ast.Ident)
			isTestingT = ok && testingName != "" && pkg.Name == testingName && sel.Sel.Name == "T"
		} else if name, ok := ptr.X.(*ast.Ident); ok {
			isTestingT = testingName == "." && name.Name == "T"
		}
		if !isTestingT {
			continue
		}
		parallel := false
		if len(param.Names) == 1 {
			name := param.Names[0].Name
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				switch node.(type) {
				case *ast.FuncLit, *ast.GoStmt, *ast.DeferStmt:
					return false // A child or deferred call does not parallelize the test.
				}
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Parallel" && len(call.Args) == 0 {
					receiver, ok := sel.X.(*ast.Ident)
					parallel = parallel || (ok && receiver.Name == name)
				}
				// This repository helper parallelizes the parent and launches
				// resource-sensitive assertions in a dedicated child process.
				if helper, ok := call.Fun.(*ast.Ident); ok && helper.Name == "isolatedTestProcess" && file.Name.Name == "agents" && len(call.Args) == 1 {
					arg, ok := call.Args[0].(*ast.Ident)
					parallel = parallel || (ok && arg.Name == name)
				}
				return true
			})
		}
		if !parallel {
			missing = append(missing, fn)
		}
	}
	return missing
}

func TestTestsMissingParallel(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, source string
		missing      int
	}{
		{"parallel", `func TestOK(t *testing.T) { t.Parallel() }`, 0},
		{"renamed parameter", `func TestOK(check *testing.T) { check.Parallel() }`, 0},
		{"conditional subprocess", `func TestOK(t *testing.T) { if parent { t.Parallel(); return }; child() }`, 0},
		{"isolated parent", `func TestOK(t *testing.T) { if isolatedTestProcess(t) { return }; child() }`, 0},
		{"missing", `func TestMissing(t *testing.T) {}`, 1},
		{"unnamed parameter", `func TestMissing(*testing.T) {}`, 1},
		{"subtest only", `func TestMissing(t *testing.T) { t.Run("child", func(t *testing.T) { t.Parallel() }) }`, 1},
		{"closure only", `func TestMissing(t *testing.T) { f := func() { t.Parallel() }; f() }`, 1},
		{"deferred", `func TestMissing(t *testing.T) { defer t.Parallel() }`, 1},
		{"goroutine", `func TestMissing(t *testing.T) { go t.Parallel() }`, 1},
		{"wrong receiver", `func TestMissing(t *testing.T) { other.Parallel() }`, 1},
		{"comment and string", `func TestMissing(t *testing.T) { /* t.Parallel() */ println("t.Parallel()") }`, 1},
		{"main and helpers", `func TestMain(m *testing.M) {}; func Testhelper(t *testing.T) {}; func helper(t *testing.T) {}; func (x X) TestMethod(t *testing.T) {}`, 0},
		{"multiple tests", `func TestOK(t *testing.T) { t.Parallel() }; func TestMissing(check *testing.T) {}`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := "package agents\nimport test \"testing\"\n" + strings.ReplaceAll(tc.source, "*testing.T", "*test.T")
			file, err := parser.ParseFile(token.NewFileSet(), "fixture_test.go", source, 0)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(testsMissingParallel(file)); got != tc.missing {
				t.Fatalf("missing parallel calls = %d, want %d", got, tc.missing)
			}
		})
	}
}
