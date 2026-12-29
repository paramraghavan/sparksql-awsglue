"""Extract one search document per topic and subsection from the guide pages in help/sql.

Usage: python3 extract_docs.py            (reads the pages in .. = help/sql, writes docs.json here)
Needs: pip install beautifulsoup4
"""
import json, re
from pathlib import Path

HERE = Path(__file__).resolve().parent
PAGES_DIR = HERE.parent          # help/sql
from bs4 import BeautifulSoup

PAGES = {  # file → (page label shown in results)
    "quick-101.html": "Quick 101",
    "aws-guide.html": "AWS Guide",
    "aws-101.html": "AWS 101",
    "snowflake-guide.html": "Snowflake",
    "pyspark-dataframe-cheatsheet.html": "PySpark Guide",
    "python-101.html": "Python 101",
    "llm-101.html": "LLM 101",
    "pyspark-101.html": "PySpark 101",
    "databricks-101.html": "Databricks 101",
    "ml-101.html": "ML 101",
    "graph-101.html": "Graph 101",
    "sql.html": "SQL",
}
clean = lambda s: re.sub(r"\s+", " ", s or "").strip()
def strip_num(s): return re.sub(r"^\d+\s*·\s*", "", clean(s))

def slug(s):
    s = re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")[:60]
    return s.rstrip("-")

def sql_heading_ids(soup):
    """Same ids the pages' shared script gives sql.html headings at runtime (ux.js, "3a").
    Keep the two rules identical, or SQL results will open the section instead of the question."""
    ids, seen = {}, {e["id"] for e in soup.select("[id]")}
    for h in soup.select(".content-section[id] h2, .content-section[id] h3"):
        if h.get("id") or h.find_parent("details"): continue
        base = f'{h.find_parent(class_="content-section")["id"]}--{slug(h.get_text()) or "topic"}'
        hid, n = base, 2
        while hid in seen:
            hid, n = f"{base}-{n}", n + 1
        seen.add(hid)
        ids[id(h)] = hid
    return ids

def body_text(node, limit=420):
    """Text of the paragraphs, lists and tables after a heading, up to the next heading."""
    parts = []
    for sib in node.find_next_siblings():
        if sib.name in ("h2", "h3") or (sib.name == "section"): break
        if sib.name in ("p", "ul", "ol", "table", "div", "details"):
            if "snippet" in (sib.get("class") or []):
                lab = sib.select_one(".snippet-head span")
                if lab: parts.append(clean(lab.get_text(" ")))
                continue
            parts.append(clean(sib.get_text(" ")))
        if sum(map(len, parts)) > limit: break
    return clean(" ".join(parts))[:limit]

docs = []
for file, label in PAGES.items():
    soup = BeautifulSoup((PAGES_DIR / file).read_text(encoding="utf-8"), "html.parser")
    # keywords from task indexes, keyed by anchor
    asks = {}
    for a in soup.select(".task-index a[data-search]"):
        asks.setdefault(a["href"].lstrip("#"), []).append(clean(a.get_text(" ")) + ". " + a["data-search"])
    if file == "sql.html":
        hids = sql_heading_ids(soup)
        for sec in soup.select(".content-section[id]"):
            h1 = sec.find("h1")
            topic = clean(h1.get_text(" "))
            docs.append(dict(u=f"{file}#{sec['id']}", t=topic, p=label, x=body_text(h1)))
            for h in sec.find_all(["h2", "h3"]):
                if h.find_parent(["details"]) or "pnum" in str(h)[:80]: continue
                t = clean(h.get_text(" "))
                if len(t) < 4: continue
                anchor = h.get("id") or hids.get(id(h), sec["id"])
                title = f"{topic} › {t}"
                puzzle = h.find_parent(class_="puzzle") if h.find_parent(class_="answer") else None
                if puzzle is not None:
                    # A heading inside a puzzle's hidden solution can't be shown, so the result
                    # opens the puzzle itself (visible) and names it in the title.
                    if not puzzle.get("id"): continue
                    anchor = puzzle["id"]
                    q = puzzle.find(["h2", "h3"])
                    title = f"{topic} › {clean(q.get_text(' '))}: {t}" if q else title
                docs.append(dict(u=f"{file}#{anchor}", t=title, p=label, x=body_text(h)))
        continue
    for sec in soup.select("main > section"):
        h2 = sec.find("h2")
        if not h2: continue
        sid = sec.get("id") or h2.get("id")
        if not sid: continue
        section = strip_num(h2.get_text(" "))
        docs.append(dict(u=f"{file}#{sid}", t=section, p=label, x=body_text(h2), a=" ".join(asks.get(sid, []))))
        for h in sec.find_all(["h3", "h4"]):
            if not h.get("id") or h.find_parent("details"): continue
            t = clean(h.get_text(" "))
            glance = h.find_next_sibling("div", class_="glance")
            x = clean(glance.get_text(" ")) + " " + body_text(glance or h) if glance else body_text(h)
            docs.append(dict(u=f"{file}#{h['id']}", t=t, s=section, p=label, x=clean(x)[:420],
                             a=" ".join(asks.get(h["id"], []))))
(HERE / "docs.json").write_text(json.dumps(docs, ensure_ascii=False), encoding="utf-8")
from collections import Counter
print(len(docs), Counter(d["p"] for d in docs))
