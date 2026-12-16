# Smart search with a small language model

Smart search is a search box that understands questions instead of only matching words. It runs a small language model in the reader's browser, so it needs no server, no API key, and no account. Questions never leave the browser.

Searching for "let's add s3 trigger lambda" finds *Run a Lambda function when a file lands in S3*, even though the words differ. Searching for something the docs don't cover, such as "best pizza in new york", returns **No close match** instead of a list of unrelated results.

## Files in this folder

| File | What it is |
|---|---|
| `smart-search.html` | The full explanation: how it works, which JavaScript libraries to use, the limits, and a **live demo** where you edit the topics and move the thresholds. |
| `search.html` | A complete, minimal example in one HTML file. Copy it, replace the topic list, and it works. |
| `how-smart-search-works.svg` | The flow diagram shown below. |
| `build_index.mjs` | A generic Node.js script that embeds a large set of topics once, at build time, and writes `search-index.json` for the browser to load. It reads `docs.json` from, and writes to, the folder you run it in. (The guides' own index is built by `../build_index.mjs`; see [the folder above](../README.md).) |

## Run it

The pages download the model from the internet, so serve the folder over HTTP rather than opening the files directly:

```bash
cd help/sql/search-index/smart-search
python3 -m http.server 8000
```

Then open <http://localhost:8000/smart-search.html> or <http://localhost:8000/search.html>. The first load downloads about 23 MB (the library and the model). After that, the browser cache serves them.

## How it works

![How smart search uses a small language model: build-time steps on your laptop, then the search steps in the reader's browser, then why it matches by meaning](how-smart-search-works.svg)

The diagram shows the guides' setup: (A) topics are embedded once at build time, (B) the browser embeds only the question, compares it with every topic, and keeps keyword search alongside, and (C) real scores from the model for one question. The steps below explain each part.

1. **Turn text into numbers.** An embedding model reads a piece of text and returns 384 numbers (a vector) that represent its meaning. Texts with similar meanings get similar vectors, even when they share no words.
2. **Embed every topic once.** Each topic's title (and optionally its section, keywords, and first lines) becomes one vector.
3. **Embed the question.** When the reader types, the same model turns the question into a vector.
4. **Compare.** The vectors are normalized, so the dot product of two vectors is their cosine similarity: about 1 means the same meaning, about 0 means unrelated.
5. **Sort and apply thresholds.** Rank topics by similarity and show only real matches:

   | Similarity | What to show |
   |---|---|
   | 0.45 or more | Good match |
   | 0.32 to 0.45 | Possible match, labeled as weak |
   | Below 0.32 | "No close match". Never force results |

   These thresholds came from testing on about 700 technical topics (SQL, PySpark, AWS, Snowflake). Questions the docs answered scored 0.43–0.79 against the right topic. Unrelated questions scored 0.09–0.20. Questions from a nearby field scored around 0.36. Re-check the thresholds on your own content.

6. **Optional: hybrid boost.** Add a small bonus (for example, +0.08 scaled by the share of the query's words that appear in a title) so exact terms rank well too. Show plain keyword results first, and add the matches by meaning below them.

### The model and library

- **Library:** [Transformers.js](https://huggingface.co/docs/transformers.js) (`@huggingface/transformers`), loaded from a CDN with the version pinned.
- **Model:** `Xenova/all-MiniLM-L6-v2`, quantized (`dtype: "q8"`): about 23 MB, 384 dimensions. It embeds a short question in milliseconds on a laptop or phone.

An embedding model fits this job better than a chat model (such as WebLLM). Chat models are 1–4 GB, need a recent GPU, and can invent answers. An embedding model can only rank topics that already exist, so every result links to real content.

## Minimal code

This is the core of `search.html`:

```html
<script type="module">
import { pipeline } from "https://cdn.jsdelivr.net/npm/@huggingface/transformers@3.8.1";

const topics = [
  { title: "Run a Lambda function when a file lands in S3", url: "#s3-lambda" },
  { title: "Archive old files to Glacier with a lifecycle rule", url: "#glacier" },
];
const embed = await pipeline("feature-extraction", "Xenova/all-MiniLM-L6-v2", { dtype: "q8" });
const toVectors = async texts => (await embed(texts, { pooling: "mean", normalize: true })).tolist();
const topicVectors = await toVectors(topics.map(t => t.title));
const dot = (a, b) => a.reduce((s, x, i) => s + x * b[i], 0);

async function search(query) {
  const [q] = await toVectors([query]);
  return topics.map((t, i) => ({ ...t, score: dot(q, topicVectors[i]) }))
               .filter(r => r.score >= 0.32)          // no forced results
               .sort((a, b) => b.score - a.score);
}
</script>
```

## Scaling up: build the index ahead of time

Embedding topics in the browser is fine for a few dozen topics. For hundreds of topics, embed them once with the **same model** in Node.js, and let the browser embed only the question.

1. Install the library:

   ```bash
   npm install @huggingface/transformers@3.8.1
   ```

2. Create `docs.json`, a list of topics extracted from your pages' headings:

   ```json
   [
     { "u": "aws-guide.html#r-s3-lambda", "t": "Run a Lambda function when a file lands in S3",
       "p": "AWS", "s": "Recipes", "a": "s3 trigger event notification", "x": "First lines of the topic..." }
   ]
   ```

   The fields are `u` (link), `t` (title), `p` (page or guide), `s` (section), `a` (optional keywords people type), and `x` (first lines).

3. Build the index:

   ```bash
   node build_index.mjs
   ```

   The script writes `search-index.json`. It holds the model name, the titles and links, and every vector, with each number stored as one signed byte (multiplied by 127) and base64-encoded. About 700 topics come to roughly 550 KB.

4. In the browser, decode the vectors, embed the question with the same model, and divide each dot product by `scale` (127).

Rebuild the index whenever the content changes.

## Tips

- Add the words people actually type (error names, service names, task keywords) to each topic's text before embedding.
- Pin the library version in the CDN URL.
- Load the model lazily, on the first focus of the search box, so pages stay fast.
- If the model fails to load (offline, or the CDN is blocked), fall back to keyword search.
- To work fully offline, self-host the library and model files and set `env.localModelPath`.

## Limits

- The first search downloads about 23 MB.
- The model is trained mostly on English text.
- One-word queries and exact commands are better served by keyword search, which is why the two work best together.
- It needs JavaScript and network access to the CDN on first use.
