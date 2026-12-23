package main

import (
	"fmt"
	"go/doc"
	"html"
	"html/template"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/panyam/s3gen/goapi"
)

// apiContent holds the generated wrapper pages, one per package, plus the index. It is
// gitignored, and setupAPI writes it before every build.
const apiContent = "content/api"

var (
	apiOnce sync.Once
	apiIx   *goapi.Index
	apiErr  error

	// apiLinks holds the latest build's link pass: how many links, and any stale names.
	apiLinks *goapi.Report
)

// loadAPI reads every library package in the repository once per process, for the API pages,
// the package pages' headers and the link pass to share.
func loadAPI() (*goapi.Index, error) {
	apiOnce.Do(func() {
		apiIx, apiErr = goapi.Load(goapi.Config{
			Root:   repoRoot,
			Skip:   goapi.DefaultSkip,
			Base:   sitePathPrefix + "/api/",
			Layout: goapi.PagePerPackage,
		})
	})
	return apiIx, apiErr
}

// setupAPI writes a wrapper page per package into content/api, and attaches the pass that links
// inline code in the built pages to them. A name that several packages export links to the
// root package, unless the page documents one of the others.
func setupAPI() error {
	ix, err := loadAPI()
	if err != nil {
		return err
	}
	if err := os.RemoveAll(apiContent); err != nil {
		return err
	}
	if err := os.MkdirAll(apiContent, 0o755); err != nil {
		return err
	}
	var rows strings.Builder
	rows.WriteString(`<table><thead><tr><th>Package</th><th>Import path</th><th>Summary</th></tr></thead><tbody>`)
	for _, p := range ix.Packages {
		slug := strings.Trim(strings.TrimPrefix(ix.PageURL(p), sitePathPrefix+"/api/"), "/")
		page := fmt.Sprintf("---\ntitle: %q\ndescription: %q\ngenerated: \"goapi\"\n---\n\n{{ apiref %q }}\n",
			"API: "+p.Name, "Generated from the source of "+p.Path+".", p.Path)
		if err := os.WriteFile(filepath.Join(apiContent, slug+".html"), []byte(page), 0o644); err != nil {
			return err
		}
		fmt.Fprintf(&rows, `<tr><td><a href="%s">%s</a></td><td><code>%s</code></td><td>%s</td></tr>`,
			ix.PageURL(p), html.EscapeString(p.Name), html.EscapeString(p.Path), html.EscapeString(synopsis(p.Doc)))
	}
	rows.WriteString(`</tbody></table>`)
	index := "---\ntitle: \"API reference\"\ndescription: \"Generated from the source on main.\"\ngenerated: \"goapi\"\n---\n\n" + rows.String() + "\n"
	if err := os.WriteFile(filepath.Join(apiContent, "index.html"), []byte(index), 0o644); err != nil {
		return err
	}
	apiLinks = goapi.Attach(Site, ix, goapi.LinkOptions{
		Prefer: []string{"github.com/panyam/eventkit"},
	})
	return nil
}

func synopsis(d *doc.Package) string { return d.Synopsis(d.Doc) }

// apiref is the template function a generated API page calls: {{ apiref "<import path>" }}.
func apiref(path string) template.HTML {
	ix, err := loadAPI()
	if err == nil {
		var out string
		if out, err = ix.HTML(path, goapi.RenderOptions{}); err == nil {
			return template.HTML(out)
		}
	}
	log.Printf("docs/site: apiref %s: %v", path, err)
	return template.HTML(`<p>` + html.EscapeString(err.Error()) + `</p>`)
}

// apipage returns the URL of the API page for an import path, or "" when the site doesn't
// document it. A package page's header uses it in place of pkg.go.dev.
func apipage(path string) string {
	ix, err := loadAPI()
	if err != nil {
		return ""
	}
	if p := ix.Package(path); p != nil {
		return ix.PageURL(p)
	}
	return ""
}
