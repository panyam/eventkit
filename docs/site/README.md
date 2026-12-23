# docs/site

The docs site at <https://panyam.github.io/eventkit/>. The generator is a copy of chakra's
`docs/site`, since the two sites will diverge.

The site has two kinds of page.

| Section | Source | Audience |
|---|---|---|
| Get started, Concepts, Guides | `docs/site/pages/`, written for the site | a reader learning eventkit |
| Overview, Packages | the root and package READMEs, rendered as is | an API user |
| API | generated from Go source by s3gen's `goapi` | anyone looking up a name |

NOTES, CONVENTIONS and RELEASING are for maintainers, and the site leaves them out.

Each page under `content/` is a thin wrapper. Its front matter gives the `source:` file and, for a
package, the `pkg:` import path. Its body calls `renderMarkdownFile` on that file.

| Command | What it does |
|---|---|
| `make docsite-serve` | serves the site at `http://localhost:8085/eventkit/` and rebuilds on change |
| `make docsite-build` | writes the site to `docs/site/dist/docs` |
| `make docsite-exercise` | builds into a temp dir; fails on a broken link, a stale API name or a Go block that doesn't compile |

## Adding a page

Write a site page under `pages/`. Then add a wrapper under `content/` and a link in
`content/HeaderNavLinks.json`. A relative link between two markdown files that both have pages
becomes a link between the pages. A link to any other file in the repo goes to GitHub.

## API pages and links

s3gen's `goapi` package builds the API pages and the links to them (s3gen's
`docs/10-go-api-pages.md`). `apiref.go` wires it in.

| When | Does |
|---|---|
| startup | `goapi.Load` reads every package; `setupAPI` writes a wrapper per package into `content/api/` (gitignored) |
| build | each wrapper calls `{{ apiref "<import path>" }}`, which renders that package's API |
| end of build | `goapi.Attach` links each inline code span that names a symbol |

Write an API name as inline code and the build links it. `MemoryLog`, `ekredis.NewLog` and
`ReadResponse.Truncated` each link to their declaration. A name in several packages links to the
page's own package first, then to the root package. `make docsite-exercise` fails on a stale name: a
qualified name or `Type.Member` that no longer resolves. Code blocks never get links.

## Go blocks

The exercise compiles every fenced Go block on a published page. The block builds in its own
package, against this checkout. The fence's second word says what to do with it. GitHub reads
only the first word, so it still highlights the block as Go.

````
```go          a complete file: it must compile
```go run      a complete main package: it must compile and exit 0, with no network
```go sketch   a fragment for reading: it is counted and skipped
````

A site page uses complete files. The root README uses `sketch`, since its fragments sit beside the
prose that explains them.
