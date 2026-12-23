package main

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/text"
)

// runExercise builds the site into a temp dir, checks every internal link in
// the output, and compiles every Go block in the markdown the site renders.
// It prints a report to w and returns the process exit code.
func runExercise(w io.Writer) int {
	out, err := os.MkdirTemp("", "eventkit-docsite-")
	if err != nil {
		fmt.Fprintln(w, "exercise:", err)
		return 1
	}
	defer os.RemoveAll(out)
	if err := buildSite(out); err != nil {
		fmt.Fprintln(w, "exercise: build:", err)
		return 1
	}
	if apiLinks != nil {
		fmt.Fprintf(w, "api links: %d, ambiguous names: %d, stale names: %d\n", apiLinks.Linked, len(apiLinks.Ambiguous), len(apiLinks.Stale))
		for _, st := range apiLinks.Stale {
			fmt.Fprintf(w, "  stale  %s  on %s\n", st.Name, st.Page)
		}
		if len(apiLinks.Stale) > 0 {
			return 1
		}
	}

	pages, broken, err := checkLinks(out, sitePathPrefix)
	if err != nil {
		fmt.Fprintln(w, "exercise: links:", err)
		return 1
	}
	fmt.Fprintf(w, "pages: %d\n", pages)
	fmt.Fprintf(w, "broken links: %d\n", len(broken))
	for _, b := range broken {
		fmt.Fprintf(w, "  %s -> %s\n", b.Page, b.Href)
	}

	sources, missing := wrapperSources("content")
	for _, m := range missing {
		fmt.Fprintf(w, "missing source: %s\n", m)
	}
	var snips []snippet
	for _, src := range sources {
		data, err := os.ReadFile(filepath.Join(repoRoot, filepath.FromSlash(src)))
		if err != nil {
			fmt.Fprintf(w, "missing source: %s\n", src)
			missing = append(missing, src)
			continue
		}
		snips = append(snips, extractGoSnippets(src, data)...)
	}
	results, err := compileSnippets(repoRoot, snips)
	if err != nil {
		fmt.Fprintln(w, "exercise: snippets:", err)
		return 1
	}
	failed := 0
	counts := map[string]int{}
	fmt.Fprintf(w, "go snippets: %d\n", len(results))
	for _, r := range results {
		counts[r.Status]++
		fmt.Fprintf(w, "  %-7s %s:%d\n", r.Status, r.Snippet.Source, r.Snippet.Line)
		if r.Status == statusFail {
			failed++
			for _, l := range strings.Split(strings.TrimSpace(r.Output), "\n") {
				fmt.Fprintf(w, "          %s\n", l)
			}
		}
	}
	fmt.Fprintf(w, "snippet results: %d ok, %d ran, %d sketch, %d failed\n",
		counts[statusOK], counts[statusRan], counts[statusSketch], failed)

	if len(broken) > 0 || len(missing) > 0 || failed > 0 {
		return 1
	}
	return 0
}

// buildSite renders the site into dir. Rebuild also copies StaticFolders
// beside the pages. s3gen logs a template error and carries on, so a page that
// fails to render shows up here as a broken link rather than as an error.
func buildSite(dir string) error {
	Site.OutputDir = dir
	Site.Rebuild(nil)
	if _, err := os.Stat(filepath.Join(dir, "static", "css", "main.css")); err != nil {
		return fmt.Errorf("static assets missing from the build: %w", err)
	}
	return nil
}

type brokenLink struct {
	Page string // site path of the page holding the link
	Href string
}

var hrefAttr = regexp.MustCompile(`\b(?:href|src)="([^"]*)"`)

// checkLinks walks the built site in dir and reports each internal href or
// src whose target is not in the build. A target is internal when it is
// relative or starts with prefix. A directory target needs an index.html.
func checkLinks(dir, prefix string) (pages int, broken []brokenLink, err error) {
	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".html") {
			return err
		}
		pages++
		rel, _ := filepath.Rel(dir, p)
		rel = filepath.ToSlash(rel)
		pageURL := prefix + "/" + rel
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, m := range hrefAttr.FindAllSubmatch(data, -1) {
			href := string(m[1])
			if seen[href] {
				continue
			}
			seen[href] = true
			target, ok := internalTarget(pageURL, href, prefix)
			if !ok {
				continue
			}
			if !existsInBuild(dir, target) {
				broken = append(broken, brokenLink{Page: "/" + rel, Href: href})
			}
		}
		return nil
	})
	sort.Slice(broken, func(i, j int) bool {
		if broken[i].Page != broken[j].Page {
			return broken[i].Page < broken[j].Page
		}
		return broken[i].Href < broken[j].Href
	})
	return pages, broken, err
}

// internalTarget resolves href against pageURL and returns the target's path
// below prefix, without a leading slash. ok is false for an external link, a
// bare fragment, or an absolute path outside the site.
func internalTarget(pageURL, href, prefix string) (string, bool) {
	u, err := url.Parse(href)
	if err != nil || u.Scheme != "" || u.Host != "" || u.Path == "" {
		return "", false
	}
	abs := u.Path
	if !strings.HasPrefix(abs, "/") {
		abs = path.Join(path.Dir(pageURL), abs)
		if strings.HasSuffix(u.Path, "/") {
			abs += "/"
		}
	}
	if abs != prefix && !strings.HasPrefix(abs, prefix+"/") {
		return "", false
	}
	return strings.TrimPrefix(strings.TrimPrefix(abs, prefix), "/"), true
}

func existsInBuild(dir, target string) bool {
	full := filepath.Join(dir, filepath.FromSlash(target))
	info, err := os.Stat(full)
	if err != nil {
		return false
	}
	if info.IsDir() {
		_, err = os.Stat(filepath.Join(full, "index.html"))
		return err == nil
	}
	return true
}

var renderCall = regexp.MustCompile(`renderMarkdownFile\s+"([^"]+)"`)

// wrapperSources lists, in order and without repeats, every markdown file a
// wrapper under contentDir renders. missing names the ones absent from the
// repository, since renderMarkdownFile turns a missing file into an empty page.
func wrapperSources(contentDir string) (sources, missing []string) {
	seen := map[string]bool{}
	_ = filepath.WalkDir(contentDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".html") {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return nil
		}
		for _, m := range renderCall.FindAllSubmatch(data, -1) {
			src := path.Clean(string(m[1]))
			if seen[src] {
				continue
			}
			seen[src] = true
			if _, err := os.Stat(filepath.Join(repoRoot, filepath.FromSlash(src))); err != nil {
				missing = append(missing, src)
				continue
			}
			sources = append(sources, src)
		}
		return nil
	})
	sort.Strings(sources)
	return sources, missing
}

// A Go block's fence says what the exercise does with it. The first word of
// the info string is the language, which is all GitHub reads, so the second
// word can carry the mode without changing how GitHub highlights the block.
//
//	```go          a complete file: it must compile
//	```go run      a complete main package: it must compile and exit 0
//	```go sketch   a fragment for reading: it is counted and skipped
const (
	modeCompile = "compile"
	modeRun     = "run"
	modeSketch  = "sketch"
)

type snippet struct {
	Source string // repo-relative markdown path
	Line   int    // line of the opening fence
	Mode   string
	Code   string
}

// extractGoSnippets returns every fenced go block in a markdown file. A block
// with an unknown second word is compiled, so a typo in the mode fails loudly
// instead of skipping the block.
func extractGoSnippets(source string, md []byte) []snippet {
	doc := markdown.Parser().Parse(text.NewReader(md))
	var out []snippet
	_ = ast.Walk(doc, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		fb, ok := n.(*ast.FencedCodeBlock)
		if !entering || !ok || fb.Info == nil {
			return ast.WalkContinue, nil
		}
		words := strings.Fields(string(fb.Info.Segment.Value(md)))
		if len(words) == 0 || words[0] != "go" {
			return ast.WalkContinue, nil
		}
		mode := modeCompile
		if len(words) > 1 && (words[1] == modeRun || words[1] == modeSketch) {
			mode = words[1]
		}
		var code bytes.Buffer
		lines := fb.Lines()
		for i := 0; i < lines.Len(); i++ {
			seg := lines.At(i)
			code.Write(seg.Value(md))
		}
		line := 1 + bytes.Count(md[:fb.Info.Segment.Start], []byte("\n"))
		out = append(out, snippet{Source: source, Line: line, Mode: mode, Code: code.String()})
		return ast.WalkContinue, nil
	})
	return out
}

const (
	statusOK     = "ok"
	statusRan    = "ran"
	statusSketch = "sketch"
	statusFail   = "FAIL"
)

type snippetResult struct {
	Snippet snippet
	Status  string
	Output  string
}

// snippetRunTimeout bounds a `go run` snippet. A quickstart turn on the stub
// provider finishes in well under a second once built.
const snippetRunTimeout = 2 * time.Minute

// compileSnippets builds each snippet in its own package inside one temp
// module. The module replaces every module in the repository with its
// checkout, and carries the repository's own relative replaces with their
// paths made absolute, so a snippet compiles against this tree rather than
// the last tag.
func compileSnippets(root string, snips []snippet) ([]snippetResult, error) {
	results := make([]snippetResult, len(snips))
	var build []int
	for i, s := range snips {
		results[i] = snippetResult{Snippet: s}
		if s.Mode == modeSketch {
			results[i].Status = statusSketch
			continue
		}
		build = append(build, i)
	}
	if len(build) == 0 {
		return results, nil
	}
	mod, err := os.MkdirTemp("", "eventkit-snippets-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(mod)
	gomod, err := snippetGoMod(root)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(mod, "go.mod"), []byte(gomod), 0o644); err != nil {
		return nil, err
	}
	for _, i := range build {
		dir := filepath.Join(mod, fmt.Sprintf("s%03d", i))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(dir, "snippet.go"), []byte(snips[i].Code), 0o644); err != nil {
			return nil, err
		}
	}
	// -e keeps going past a snippet whose imports do not resolve, so that
	// snippet fails on its own below and the rest still build.
	if out, err := goCmd(mod, 0, "mod", "tidy", "-e"); err != nil {
		return nil, fmt.Errorf("go mod tidy: %v\n%s", err, out)
	}
	for _, i := range build {
		pkg := fmt.Sprintf("./s%03d", i)
		out, err := goCmd(mod, 0, "build", "-o", os.DevNull, pkg)
		if err != nil {
			results[i].Status, results[i].Output = statusFail, out
			continue
		}
		results[i].Status = statusOK
		if snips[i].Mode != modeRun {
			continue
		}
		out, err = goCmd(mod, snippetRunTimeout, "run", pkg)
		if err != nil {
			results[i].Status, results[i].Output = statusFail, out
			continue
		}
		results[i].Status = statusRan
	}
	return results, nil
}

func goCmd(dir string, timeout time.Duration, args ...string) (string, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod", "GOWORK=off")
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	if err := cmd.Start(); err != nil {
		return "", err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	if timeout <= 0 {
		err := <-done
		return buf.String(), err
	}
	select {
	case err := <-done:
		return buf.String(), err
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		<-done
		return buf.String(), fmt.Errorf("timed out after %s", timeout)
	}
}

var (
	moduleLine  = regexp.MustCompile(`(?m)^module\s+(\S+)`)
	goLine      = regexp.MustCompile(`(?m)^go\s+(\S+)`)
	replaceLine = regexp.MustCompile(`(?m)^\s*(?:replace\s+)?(\S+)(?:\s+\S+)?\s+=>\s+(\.\.?/\S*)\s*$`)
)

// snippetGoMod writes the go.mod for the snippet module. Every go.mod in the
// repository contributes a replace for its own module path. Each relative
// replace inside those files is carried over with its
// path made absolute. Only the main module's replaces apply in Go, which is
// why they are copied rather than inherited.
func snippetGoMod(root string) (string, error) {
	rootMod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", err
	}
	goVersion := "1.26"
	if m := goLine.FindSubmatch(rootMod); m != nil {
		goVersion = string(m[1])
	}
	replaces := map[string]string{}
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "node_modules" || d.Name() == ".git" || (strings.HasPrefix(d.Name(), ".") && p != root)) {
			return filepath.SkipDir
		}
		if d.IsDir() || d.Name() != "go.mod" {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		dir := filepath.Dir(p)
		if m := moduleLine.FindSubmatch(data); m != nil {
			replaces[string(m[1])] = dir
		}
		for _, m := range replaceLine.FindAllSubmatch(data, -1) {
			target := filepath.Clean(filepath.Join(dir, string(m[2])))
			if _, ok := replaces[string(m[1])]; !ok && !strings.HasPrefix(target, root+string(filepath.Separator)) {
				replaces[string(m[1])] = target
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	paths := make([]string, 0, len(replaces))
	for p := range replaces {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	var b strings.Builder
	fmt.Fprintf(&b, "module eventkit.docsite/snippets\n\ngo %s\n\n", goVersion)
	for _, p := range paths {
		fmt.Fprintf(&b, "replace %s => %s\n", p, replaces[p])
	}
	return b.String(), nil
}
