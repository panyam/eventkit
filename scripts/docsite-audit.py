#!/usr/bin/env python3
# Copied from panyam/skills v0.0.2, skills/docsite-diet/scripts/audit.py. CI runs this copy,
# so update it from there rather than editing it here.
"""Measure a docsite's pages against the docsite-diet budgets.

usage: audit.py DOCSITE_DIR [--repo ROOT] [--check] [--drift] [--json]

DOCSITE_DIR is the generator's folder (the one holding content/). The script
finds each page's markdown in one of two ways:
  - a wrapper under content/ whose front matter says  source: "path.md"
    (path relative to the repo root)
  - a markdown file under content/ itself

A page is a *site page* when its markdown lives under DOCSITE_DIR. Budgets
apply to site pages. Repo docs rendered onto the site are measured and
reported, never failed.

--check  exit 1 when a site page breaks a budget
--drift  list backticked identifiers on site pages that no longer appear
         anywhere else in the repo (git grep -w)
"""
import argparse, json, os, re, statistics, subprocess, sys

BUDGET = {"prose_pct": 30, "cell_words": 12, "para_sentences": 3, "ticket_refs": 0, "min_visuals": 1}

FENCE = re.compile(r"^\s*(```|~~~)")
TICKET = re.compile(r"(?<![\w/])#\d{2,}\b|\b(?:issue|epic|PR) \d+\b")
SRC = re.compile(r'(?m)^source:\s*"?([^"\n]+?)"?\s*$')
IDENT = re.compile(r"`([A-Za-z_][A-Za-z0-9_.]*[A-Za-z0-9_])`")


def git_root(path):
    try:
        return subprocess.check_output(["git", "-C", path, "rev-parse", "--show-toplevel"], text=True).strip()
    except Exception:
        return os.path.abspath(path)


def discover(docsite, repo):
    content = os.path.join(docsite, "content")
    pages = {}
    for dp, _, files in os.walk(content):
        for f in files:
            p = os.path.join(dp, f)
            rel_url = os.path.relpath(p, content)
            if f.endswith(".md"):
                pages[os.path.abspath(p)] = rel_url
            elif f.endswith(".html"):
                m = SRC.search(open(p, encoding="utf-8").read())
                if m:
                    src = os.path.abspath(os.path.join(repo, m.group(1).strip()))
                    if os.path.exists(src):
                        pages.setdefault(src, rel_url)
    return pages


def words(s):
    return len(re.findall(r"[\w'`.-]+", s))


def measure(path):
    lines = open(path, encoding="utf-8").read().split("\n")
    w = {"prose": 0, "table": 0, "code": 0}
    visuals = 0
    cells, paras, cur, long_cell_words, prose_text = [], [], [], 0, []
    in_code, lang, in_front = False, "", False
    for i, l in enumerate(lines):
        st = l.strip()
        if i == 0 and st == "---":
            in_front = True
            continue
        if in_front:
            in_front = st != "---"
            continue
        if FENCE.match(st):
            if not in_code:
                in_code, lang = True, st.strip("`~ ").split(" ")[0]
                if lang in ("mermaid", "dot", "d2", "plantuml", "svgbob"):
                    visuals += 1
            else:
                in_code = False
            if cur: paras.append(cur); cur = []
            continue
        if in_code:
            if lang not in ("mermaid", "dot", "d2", "plantuml", "svgbob"):
                w["code"] += words(st)
            continue
        if re.search(r"!\[[^\]]*\]\((?!https://img\.shields)|<img (?![^>]*shields)|<svg|\{\{\s*(demo|figure|diagram)", st):
            visuals += 1
        if st.startswith("|"):
            if cur: paras.append(cur); cur = []
            if re.fullmatch(r"\|[\s:|-]+\|", st):
                continue
            for c in st.strip("|").split("|"):
                n = len(c.split())
                if n:
                    cells.append(n)
                    if n > BUDGET["cell_words"]:
                        long_cell_words += n
                        w["prose"] += n
                    else:
                        w["table"] += n
            continue
        if not st or st.startswith("#") or st.startswith("<"):
            if cur: paras.append(cur); cur = []
            continue
        w["prose"] += words(st)
        cur.append(st)
        prose_text.append(st)
    if cur: paras.append(cur)
    text = " ".join(prose_text)
    sents = [len(s.split()) for s in re.split(r"(?<=[.!?])\s+", text) if len(s.split()) > 2]
    para_sents = [len(re.findall(r"[.!?](\s|$)", " ".join(p))) for p in paras]
    total = sum(w.values()) or 1
    return {
        "words": total,
        "prose_pct": round(100 * w["prose"] / total),
        "table_pct": round(100 * w["table"] / total),
        "code_pct": round(100 * w["code"] / total),
        "visuals": visuals,
        "cell_max": max(cells) if cells else 0,
        "long_cell_words": long_cell_words,
        "para_sentences_max": max(para_sents) if para_sents else 0,
        "sentence_avg": round(statistics.mean(sents), 1) if sents else 0,
        "ticket_refs": len(TICKET.findall(text + " ".join(l for l in lines if l.strip().startswith("|")))),
    }


def breaches(m):
    out = []
    if m["prose_pct"] > BUDGET["prose_pct"]: out.append(f"prose {m['prose_pct']}%")
    if m["cell_max"] > BUDGET["cell_words"]: out.append(f"cell {m['cell_max']}w")
    if m["para_sentences_max"] > BUDGET["para_sentences"]: out.append(f"para {m['para_sentences_max']} sentences")
    if m["ticket_refs"] > BUDGET["ticket_refs"]: out.append(f"{m['ticket_refs']} ticket refs")
    if m["visuals"] < BUDGET["min_visuals"]: out.append("no diagram")
    return out


def drift(path, repo, docsite):
    idents = sorted(set(IDENT.findall(open(path, encoding="utf-8").read())))
    missing = []
    for ident in idents:
        name = ident.split(".")[-1]
        if len(name) < 4 or name.islower() and "_" not in name:
            continue  # plain words and short tokens are not worth a grep
        r = subprocess.run(["git", "-C", repo, "grep", "-qw", name, "--", ".",
                            f":!{os.path.relpath(docsite, repo)}", ":!*.md"], capture_output=True)
        if r.returncode != 0:
            missing.append(ident)
    return missing


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("docsite")
    ap.add_argument("--repo")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--drift", action="store_true")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    docsite = os.path.abspath(a.docsite)
    repo = os.path.abspath(a.repo) if a.repo else git_root(docsite)
    rows = []
    for src, url in sorted(discover(docsite, repo).items(), key=lambda kv: kv[1]):
        m = measure(src)
        m["page"] = url
        m["source"] = os.path.relpath(src, repo)
        m["kind"] = "site" if src.startswith(docsite + os.sep) else "repo"
        m["breaches"] = breaches(m) if m["kind"] == "site" else []
        if a.drift and m["kind"] == "site":
            m["drift"] = drift(src, repo, docsite)
        rows.append(m)
    if a.json:
        json.dump(rows, sys.stdout, indent=1)
        print()
    else:
        hdr = f"{'kind':4} {'source':44} {'words':>5} {'prose%':>6} {'vis':>3} {'cellmax':>7} {'para':>4} {'refs':>4}  breaches"
        print(hdr)
        for m in sorted(rows, key=lambda m: (m["kind"], -m["prose_pct"])):
            print(f"{m['kind']:4} {m['source'][:44]:44} {m['words']:5} {m['prose_pct']:6} {m['visuals']:3} "
                  f"{m['cell_max']:7} {m['para_sentences_max']:4} {m['ticket_refs']:4}  {', '.join(m['breaches'])}")
            if m.get("drift"):
                print(f"     drift: {', '.join(m['drift'])}")
    if a.check and any(m["breaches"] or m.get("drift") for m in rows):
        sys.exit(1)


if __name__ == "__main__":
    main()
