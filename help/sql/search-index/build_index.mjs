// docs.json → search-index.json: int8 embeddings (all-MiniLM-L6-v2, q8) + titles, for in-browser semantic search
import { pipeline, env } from "@huggingface/transformers";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
// Usage: node build_index.mjs   (reads docs.json here, writes ../search-index.json = help/sql/search-index.json)
const HERE = path.dirname(fileURLToPath(import.meta.url));
const OUT = path.join(HERE, "..", "search-index.json");
env.cacheDir = path.join(HERE, "models");
const MODEL = "Xenova/all-MiniLM-L6-v2";
const docs = JSON.parse(fs.readFileSync(path.join(HERE, "docs.json"), "utf8"));
const embed = await pipeline("feature-extraction", MODEL, { dtype: "q8" });
export const docText = d => `${d.p}: ${d.s ? d.s + " › " : ""}${d.t}. ${d.a || ""} ${d.x || ""}`.slice(0, 900);
const vecs = new Int8Array(docs.length * 384);
for (let i = 0; i < docs.length; i += 32) {
  const batch = docs.slice(i, i + 32);
  const out = (await embed(batch.map(docText), { pooling: "mean", normalize: true })).tolist();
  out.forEach((v, j) => v.forEach((x, k) => { vecs[(i + j) * 384 + k] = Math.max(-127, Math.min(127, Math.round(x * 127))); }));
}
const index = { model: MODEL, dtype: "q8", dims: 384, scale: 127, built: new Date().toISOString().slice(0, 10),
  docs: docs.map(d => ({ u: d.u, t: d.t, p: d.p, s: d.s || "" , x: (d.x || "").slice(0, 160) })),
  vectors: Buffer.from(vecs.buffer).toString("base64") };
fs.writeFileSync(OUT, JSON.stringify(index));
console.log("docs", docs.length, "bytes", fs.statSync(OUT).size, "→", OUT);
