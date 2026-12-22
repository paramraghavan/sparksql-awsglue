# Build the guides' search index

These scripts build `help/sql/search-index.json`, the file behind the guides' smart search: the search that matches questions by meaning as well as by exact words.

**When to rebuild:** whenever you add, rename, or rewrite topics in the guides. Otherwise new topics won't show up in the "Best matches by meaning" results, and links to renamed anchors will break.

![How smart search works: the build steps in this folder, then what the browser does on every search](smart-search/how-smart-search-works.svg)

Steps 1–5 in part A of the diagram are what `npm run build` does. Part B is what the guides do in the reader's browser.

For how this kind of search works in general, with a live demo and a single-file example you can copy into any site, see [smart-search/](smart-search/README.md). That subfolder is a standalone note: the guides don't link to it, and it isn't published.

## How it all works

### What the numbers mean

- **A topic** is one heading in a guide, for example *Deploy an EC2 instance, step by step*. The extract step finds about 780 of them; the exact count grows as you add headings, and `npm run build` prints it.
- **For every topic**, `search-index.json` holds two things:
  - its **title and link**, so a result can be shown and clicked;
  - its **vector**: **384 numbers** the language model produced from the topic's text. They stand for the topic's *meaning*: topics about similar things get similar numbers, even when they use different words.
- **Why 384:** it's fixed by the model. all-MiniLM-L6-v2 has 6 layers, each 384 numbers wide (the "L6" in its name, and the "H384" in the name of the MiniLM model it's based on), and it outputs one list of 384 numbers for any text, short or long. Only the number of topics changes.

So "780 titles and links + 780 vectors" means one title, one link, and one list of 384 numbers per topic.

### Which file feeds which

The data flows one way. `build_index.mjs` doesn't read `search-index.json`; it **writes** it.

1. `extract_docs.py` reads the guide pages and writes `docs.json`: the topics as plain text.
2. `build_index.mjs` reads `docs.json`, runs the model on every topic, and writes `../search-index.json`. Nothing at build time reads that file again.
3. `search-index.json` is committed and published with the site.
4. **In the browser, only when someone searches:** the first time a reader clicks in the search box, the page downloads `search-index.json` and the model. Pages that are only read never download either.
5. **On every search:** the browser runs the same model on the question to get its 384 numbers, compares them with each topic's 384 numbers (a dot product: 1 means the same meaning, 0 means unrelated), sorts the topics by score, and shows those above the thresholds.

The expensive part, running the model on every topic, happens once on your laptop. The browser runs the model on one short question per search, which takes milliseconds. That's why search needs no server, and why you rebuild after adding topics: a heading that isn't in `search-index.json` can't be found by meaning.

### The model: where it comes from, and why it isn't committed

#### How is the model created?

**You don't create it.** It's a ready-made model that both the build and the browser download:

- **all-MiniLM-L6-v2** was published by the [sentence-transformers](https://www.sbert.net/) project. It's based on Microsoft's small MiniLM language model, further trained on over a billion pairs of related sentences (a question and its answer, a title and its article). That training is what makes texts with the same meaning produce similar numbers.
- **`Xenova/all-MiniLM-L6-v2`** is a copy converted to the ONNX format that Transformers.js runs, with a *quantized* version (`q8`: each weight stored in 8 bits instead of 32), which is why it's only about 23 MB.
- It's hosted on the [Hugging Face Hub](https://huggingface.co/Xenova/all-MiniLM-L6-v2) as four files: `config.json`, `tokenizer.json`, `tokenizer_config.json`, and `onnx/model_quantized.onnx` (the 23 MB of weights). After your first build, the same four files are in `models/Xenova/all-MiniLM-L6-v2/` in this folder.

#### Where each side gets it

| Who | Downloads the library from | Downloads the model from | Keeps it in |
|---|---|---|---|
| `build_index.mjs` (your laptop) | npm, into `node_modules/` (`npm run setup`) | huggingface.co, on the first build | `models/` in this folder |
| The guide pages (the reader's browser) | cdn.jsdelivr.net, version pinned to 3.8.1 | huggingface.co, on the first search | the browser's cache |

#### Do I need to commit the model?

**No.** Leave `models/` out; `.gitignore` already excludes it.

- Both the build and the browser download the model by themselves. If `models/` is missing, the next build downloads it again.
- The published site doesn't serve it. Readers' browsers fetch it from Hugging Face, not from this repository, so a copy here would never be used.
- It's a 23 MB binary file. Every version committed stays in the git history forever and slows down every clone.

The trade-off: search by meaning depends on huggingface.co and cdn.jsdelivr.net being reachable. If either is blocked or down, the pages fall back to keyword search only. To remove that dependency, you would self-host: publish the model files and the library with the site, point Transformers.js at them (`env.localModelPath`, `env.allowLocalModels = true`), and add the files to the Pages workflow's allowlist. Then committing them would make sense.

## Steps

Start every step from the repository root (the folder that contains `help/`).

### Step 0: Check the prerequisites

You need Python 3 (with its standard `venv` module) and Node.js 18 or later. You don't need to install any Python packages yourself.

```bash
python3 --version
```

```bash
node --version
```

### Step 1: One-time setup (first time on a machine only)

1. Go to this folder:

   ```bash
   cd help/sql/search-index
   ```

2. Set up everything the build needs:

   ```bash
   npm run setup
   ```

   This runs three things, in order:

   1. `python3 -m venv .venv` creates a private Python environment in `.venv/`. Homebrew and other system Pythons refuse `pip install` ("externally-managed-environment"), so the build never installs into your system Python.
   2. `.venv/bin/python -m pip install -r requirements.txt` installs BeautifulSoup into `.venv/`.
   3. `npm ci` installs the Node.js packages, at the exact versions in `package-lock.json`, into `node_modules/`.

   Run it again only if you delete `.venv/` or `node_modules/`.

   You may see two kinds of warnings. You can ignore both:

   - `npm warn allow-scripts` for `onnxruntime-node`, `protobufjs`, and `sharp` (npm 11 or later): the build doesn't need those install scripts.
   - `npm audit` vulnerability counts: they're in packages used only by this local build, and nothing from `node_modules/` is published.

### Step 2: Build the index

1. Go to this folder (skip if you're already there from step 1):

   ```bash
   cd help/sql/search-index
   ```

2. Build:

   ```bash
   npm run build
   ```

   This runs two steps, in order:

   1. `npm run extract` runs `.venv/bin/python extract_docs.py`, which reads the guide pages and writes `docs.json`.
   2. `npm run embed` runs `node build_index.mjs`, which embeds every topic and writes `../search-index.json`.

   The first build also downloads the model (about 23 MB) into `models/`. A full build takes under a minute on a laptop.

   To run the two steps one at a time instead (for example, to look at `docs.json` before embedding):

   ```bash
   npm run extract
   ```

   ```bash
   npm run embed
   ```

### Step 3: Check the result

1. Look at the last line the build printed. It shows the number of topics, the file size, and where the index was written, for example:

   ```
   docs 724 bytes 555193 → .../help/sql/search-index.json
   ```

   A much smaller topic count than before usually means a page's headings lost their `id`s.

2. Optional: try the search in a browser. Go back to the repository root and serve the guides:

   ```bash
   cd ../../..
   ```

   ```bash
   python3 -m http.server 8000 --directory help/sql
   ```

   Open <http://localhost:8000/aws-guide.html>, type a question in the search box (for example, `let's add s3 trigger lambda`), and check the "Best matches by meaning" results. Press `Ctrl+C` in the terminal to stop the server.

### Step 4: Commit the new index

1. Go back to the repository root (skip if you're already there from step 3):

   ```bash
   cd ../../..
   ```

2. Stage the index:

   ```bash
   git add help/sql/search-index.json
   ```

3. Commit:

   ```bash
   git commit -m "Rebuild search index"
   ```

Commit only `search-index.json` here. Don't commit the model in `models/`: the build and the readers' browsers download it by themselves. See [Do I need to commit the model?](#do-i-need-to-commit-the-model)

### All commands, in order

The same steps on one screen. Run them one line at a time, starting from the repository root.

```bash
# Step 0: prerequisites
python3 --version
node --version

# Step 1: one-time setup (first time on a machine only)
cd help/sql/search-index
npm run setup

# Step 2: build
npm run build

# Back to the repository root
cd ../../..

# Step 3: check in a browser (optional; Ctrl+C to stop)
python3 -m http.server 8000 --directory help/sql

# Step 4: commit
git add help/sql/search-index.json
git commit -m "Rebuild search index"
```

On later rebuilds, skip step 1 and start step 2 with `cd help/sql/search-index`.

## Maintenance

### Upgrade the library

1. Go to this folder:

   ```bash
   cd help/sql/search-index
   ```

2. Install the new version (replace `<new-version>`, for example `3.9.0`):

   ```bash
   npm install @huggingface/transformers@<new-version>
   ```

   This updates both `package.json` and `package-lock.json`.

3. Rebuild the index:

   ```bash
   npm run build
   ```

4. Change the version in the CDN URL in the pages to match, so the browser and the build use the same library. The URL appears once in each page in `help/sql`, inside the `<script type="module" id="ux-js">` block:

   ```
   https://cdn.jsdelivr.net/npm/@huggingface/transformers@3.8.1
   ```

5. Check in a browser (step 3 above), then commit both package files, the new `search-index.json`, and the updated pages.

### Add a page to the search

1. Add the file and its label to `PAGES` in `extract_docs.py`. The page needs headings with `id`s.
2. Add the file to the allowlist in `.github/workflows/sql-practice-pages.yml`, or the publish check fails.
3. Rebuild, check, and commit (steps 2–4).

### Improve results for a topic

1. Add the words people actually type to the page's task index (`data-search="..."` on the link to that anchor). Those words are embedded with the topic.
2. Rebuild, check, and commit (steps 2–4).

### Change the model

1. Change `MODEL` in `build_index.mjs`.
2. Rebuild, check, and commit (steps 2–4). The pages read the model name from the index, so the two always match.

## Reference

### The files in this folder

| File | What it is | Edit it? |
|---|---|---|
| `extract_docs.py` | Reads the guide pages and writes `docs.json`, one entry per topic | To add a page or change what text is collected |
| `build_index.mjs` | Loads the model, embeds every entry, and writes `../search-index.json` | Only to change the model or the text that gets embedded |
| `package.json` | Lists the dependency (`@huggingface/transformers`) and defines the `npm run` commands (`setup`, `extract`, `embed`, `build`) | Only to add a command or change a dependency |
| `requirements.txt` | The Python package the extractor needs (`beautifulsoup4`), installed into `.venv/` by `npm run setup` | Only to add or upgrade a Python package |
| `package-lock.json` | The exact version of every installed package, written by npm | Never by hand. npm keeps it up to date |
| `.gitignore` | Keeps build output (`.venv/`, `node_modules/`, `models/`, `docs.json`) out of git | Rarely |

Commit `package.json` and `package-lock.json`. The lock file makes a rebuild next year, or on another machine, install the same versions and produce the same index. That matters because the vectors must come from the same model and library the browser uses, or the scores drift.

`package.json` was written by hand. The first `npm install` generated `package-lock.json` from it.

### How the scripts find their files

Neither script takes arguments. Each one works out its own folder and builds every path from there, so it finds the right files whichever folder you run it from.

`extract_docs.py`:

```python
HERE = Path(__file__).resolve().parent      # help/sql/search-index (this folder)
PAGES_DIR = HERE.parent                     # help/sql: where the guide pages are
...
(HERE / "docs.json").write_text(...)        # writes docs.json into this folder
```

`build_index.mjs`:

```js
const HERE = path.dirname(fileURLToPath(import.meta.url));   // help/sql/search-index (this folder)
const OUT  = path.join(HERE, "..", "search-index.json");     // one folder up: help/sql/search-index.json
...
const docs = JSON.parse(fs.readFileSync(path.join(HERE, "docs.json"), "utf8"));   // reads docs.json from this folder
```

- `__file__` (Python) and `import.meta.url` (Node.js) give each script its own location.
- The scripts never call each other. `docs.json` in this folder is the hand-off between them:

  ```
  help/sql/*.html  ──extract_docs.py──▶  search-index/docs.json  ──build_index.mjs──▶  help/sql/search-index.json
  ```

- `npm run build` runs `npm run extract && npm run embed`. The `&&` means the second step runs only if the first succeeded, so a failed extract leaves the old index in place.
- If you run `node build_index.mjs` before `docs.json` exists, it fails with a "no such file" error. Run `npm run extract` (or `npm run build`) first.

### What the two build steps do

#### 1. `extract_docs.py`: pages → `docs.json`

The script reads these pages in `help/sql`:

| Page | Shown in results as |
|---|---|
| `aws-guide.html` | AWS |
| `aws-101.html` | AWS 101 |
| `databricks-101.html` | Databricks 101 |
| `ml-101.html` | ML 101 |
| `graph-101.html` | Graph 101 |
| `snowflake-guide.html` | Snowflake |
| `pyspark-dataframe-cheatsheet.html` | PySpark & Databricks |
| `python-101.html` | Python 101 |
| `pyspark-101.html` | PySpark 101 |
| `sql.html` | SQL |

It writes one entry per topic and subsection:

- **Guides:** each `main > section` (its `h2`), plus every `h3` or `h4` that has an `id`.
- **`sql.html`:** each `.content-section` (its `h1`), plus its `h2` and `h3` headings.
  A heading inside a puzzle's hidden solution (`.answer`) points to the puzzle itself, since the solution isn't visible until the reader opens it; its title names the puzzle (for example "Running Totals & LAG/LEAD › #13 Inventory Tracking: Windowed SUM").

Each entry holds:

| Field | Content |
|---|---|
| `u` | Link: `page.html#anchor` |
| `t` | Title |
| `p` | Guide name |
| `s` | Section the subsection belongs to |
| `x` | First ~420 characters after the heading, including the "At a glance" box when there is one |
| `a` | Words from the page's task index (`.task-index a[data-search]`) that point at this anchor |

Headings inside `<details>` are skipped. In the guides, headings without an `id` are skipped too, because a search result needs an anchor to link to.

**`sql.html` headings:** most of them have no `id` in the HTML. The pages' shared script gives each one an id when the page loads, and `extract_docs.py` (`sql_heading_ids`) computes the same id, so a SQL result opens the exact question, even from another guide. The rule:

```
<section id>--<heading text: lowercase, every run of other characters → "-", at most 60 characters>
```

For example, `sql-practice--3-second-highest-distinct-salary`. A repeated id gets `-2`, `-3`, and so on. If you change the rule, change it in both places: `sql_heading_ids` in `extract_docs.py`, and the "3a" block of the shared script in the pages (`<script type="module" id="ux-js">`).

#### 2. `build_index.mjs`: `docs.json` → `search-index.json`

1. Loads `Xenova/all-MiniLM-L6-v2` (quantized, `q8`). This must be the same model the pages load in the browser.
2. For each entry, embeds this text, cut to 900 characters:

   ```
   <guide>: <section> › <title>. <task-index words> <first lines>
   ```

   The result is 384 numbers, normalized so that a dot product equals cosine similarity.
3. Stores each number as one signed byte (multiplied by 127), then base64-encodes all of them.
4. Writes `help/sql/search-index.json` (about 600 KB for about 780 topics) with:
   - `model`, `dtype`, `dims` (384), `scale` (127), and the `built` date
   - `docs`: link, title, guide, section, and a 160-character snippet per topic
   - `vectors`: the base64 string

   The layout:

   ```js
   { model, dtype, dims: 384, scale: 127, built: "<date>",
     docs:    [{ u, t, p, s, x }, ...],     // link, title, guide, section, 160-character snippet
     vectors: "<base64 of all the bytes>" } // topic i's numbers are bytes i*384 … i*384+383
   ```

   Embedding runs in batches of 32 topics. The model files are cached in `models/` after the first download.
5. Prints the number of topics, the file size, and the output path.

The pages fetch `./search-index.json` and decode the base64 back into bytes. They load the model named in the file's `model` field, so the browser always uses the same model as the build.

To search, the pages embed the reader's question with that model, and score every topic as `dot(question, topic) / 127`. A small bonus is added when the question's words appear in the title. Thresholds: 0.45 or more is a good match, 0.32–0.45 is shown as "possible", and below that the pages say "No close match".

### What to commit

- Commit: the scripts, `package.json`, `package-lock.json`, `requirements.txt`, this README, and `help/sql/search-index.json`.
- Don't commit: `.venv/`, `docs.json`, `models/`, and `node_modules/`. They're build output, and `.gitignore` already excludes them. The model in `models/` is downloaded again on demand; see [The model: where it comes from, and why it isn't committed](#the-model-where-it-comes-from-and-why-it-isnt-committed).
- This folder is not published: the Pages workflow publishes only the allowlisted files in `help/sql`, not this folder.
