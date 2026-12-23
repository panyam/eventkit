package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestCheckLinksReportsOnlyMissingInternalTargets(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "index.html"), `<a href="/eventkit/a/">a</a>`)
	writeFile(t, filepath.Join(dir, "a", "index.html"), strings.Join([]string{
		`<a href="/eventkit/">home</a>`,
		`<a href="/eventkit/b/">exists</a>`,
		`<a href="/eventkit/gone/">missing absolute</a>`,
		`<a href="../missing/#x">missing relative</a>`,
		`<a href="../b/#section">relative with fragment</a>`,
		`<img src="/eventkit/static/logo.png">`,
		`<a href="https://example.com/">external</a>`,
		`<a href="#top">fragment</a>`,
		`<a href="/elsewhere/">outside the site</a>`,
	}, "\n"))
	writeFile(t, filepath.Join(dir, "b", "index.html"), `ok`)

	pages, broken, err := checkLinks(dir, "/eventkit")
	if err != nil {
		t.Fatal(err)
	}
	if pages != 3 {
		t.Errorf("pages = %d, want 3", pages)
	}
	want := []brokenLink{
		{Page: "/a/index.html", Href: "../missing/#x"},
		{Page: "/a/index.html", Href: "/eventkit/gone/"},
		{Page: "/a/index.html", Href: "/eventkit/static/logo.png"},
	}
	if !reflect.DeepEqual(broken, want) {
		t.Errorf("broken =\n%v\nwant\n%v", broken, want)
	}
}

func TestExtractGoSnippetsReadsTheModeFromTheFence(t *testing.T) {
	md := strings.Join([]string{
		"# Title",
		"",
		"```go",
		"package a",
		"```",
		"",
		"```go run",
		"package main",
		"```",
		"",
		"```go sketch",
		"x := 1",
		"```",
		"",
		"```go skecth",
		"y := 2",
		"```",
		"",
		"```bash",
		"go run .",
		"```",
		"",
		"- a list item",
		"",
		"  ```go sketch",
		"  z := 3",
		"  ```",
	}, "\n")
	got := extractGoSnippets("x.md", []byte(md))
	want := []snippet{
		{Source: "x.md", Line: 3, Mode: modeCompile, Code: "package a\n"},
		{Source: "x.md", Line: 7, Mode: modeRun, Code: "package main\n"},
		{Source: "x.md", Line: 11, Mode: modeSketch, Code: "x := 1\n"},
		{Source: "x.md", Line: 15, Mode: modeCompile, Code: "y := 2\n"},
		{Source: "x.md", Line: 25, Mode: modeSketch, Code: "z := 3\n"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got\n%#v\nwant\n%#v", got, want)
	}
}

// compileSnippets resolves eventkit from the checkout, so this test
// also proves the generated go.mod wires the replaces up.
func TestCompileSnippetsAgainstTheCheckout(t *testing.T) {
	if testing.Short() {
		t.Skip("builds snippets against the checkout")
	}
	snips := []snippet{
		{Source: "ok.md", Mode: modeCompile, Code: `package p

import "github.com/panyam/eventkit"

var _ eventkit.Entry[string]
`},
		{Source: "broken.md", Mode: modeCompile, Code: `package p

import "github.com/panyam/eventkit"

var _ eventkit.NoSuchThing
`},
		{Source: "run.md", Mode: modeRun, Code: `package main

import "fmt"

func main() { fmt.Println("hello from a snippet") }
`},
		{Source: "exits.md", Mode: modeRun, Code: `package main

import "os"

func main() { os.Exit(3) }
`},
		{Source: "sketch.md", Mode: modeSketch, Code: `not go at all`},
	}
	results, err := compileSnippets(repoRoot, snips)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range results {
		got = append(got, r.Status)
	}
	want := []string{statusOK, statusFail, statusRan, statusFail, statusSketch}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("statuses = %v, want %v\n%+v", got, want, results)
	}
	if !strings.Contains(results[1].Output, "NoSuchThing") {
		t.Errorf("broken snippet output does not name the bad identifier:\n%s", results[1].Output)
	}
}

func TestSnippetGoModReplacesEveryRepoModule(t *testing.T) {
	gomod, err := snippetGoMod(repoRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"replace github.com/panyam/eventkit => " + repoRoot + "\n",
		"replace github.com/panyam/eventkit/redis => " + filepath.Join(repoRoot, "redis") + "\n",
		"replace github.com/panyam/eventkit/gorm => " + filepath.Join(repoRoot, "gorm") + "\n",
	} {
		if !strings.Contains(gomod, want) {
			t.Errorf("go.mod lacks %q:\n%s", want, gomod)
		}
	}
}

func TestEveryWrapperSourceExists(t *testing.T) {
	sources, missing := wrapperSources("content")
	if len(missing) > 0 {
		t.Errorf("wrappers render files that do not exist: %v", missing)
	}
	if len(sources) == 0 {
		t.Fatal("found no wrapper sources")
	}
}
