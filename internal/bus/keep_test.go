package bus

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-eventstream-golib"
)

// Every Event... constant of the publishing packages has a Keep, and every Publish there names its
// event by such a constant: a new event cannot be added without one.
func TestEveryPublishedEventHasAKeep(t *testing.T) {
	for name, keep := range eventKeep {
		if keep == (eventstream.Keep{}) {
			t.Errorf("%s: Keep is not declared", name)
		}
	}
	files, err := filepath.Glob("../[ir]*/*.go") // issues, rules
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.ValueSpec:
				for i, id := range n.Names {
					if !strings.HasPrefix(id.Name, "Event") || i >= len(n.Values) {
						continue
					}
					if lit, ok := n.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						found++
						name, _ := strconv.Unquote(lit.Value)
						if _, ok := eventKeep[name]; !ok {
							t.Errorf("%s: %s has no entry in eventKeep", path, name)
						}
					}
				}
			case *ast.CallExpr:
				if f, ok := n.Fun.(*ast.SelectorExpr); ok && f.Sel.Name == "Publish" && len(n.Args) == 3 {
					if id, ok := n.Args[1].(*ast.Ident); !ok || !strings.HasPrefix(id.Name, "Event") {
						t.Errorf("%s: name the published event by an Event... constant", path)
					}
				}
			}
			return true
		})
	}
	if found != len(eventKeep) {
		t.Errorf("%d event constants, %d entries in eventKeep", found, len(eventKeep))
	}
}
