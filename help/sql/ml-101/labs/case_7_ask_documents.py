"""Use case 7. Answer questions from your own documents (RAG).
All policies are invented. Search runs with scikit-learn only.
To search by meaning and write answers with local models, install Ollama, then:
  ollama pull nomic-embed-text ; ollama pull llama3.2:3b
  python case_7_ask_documents.py llama3.2:3b"""
import json
import sys
import urllib.request
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.pipeline import make_union

# [passages]
passages = pd.DataFrame([
    ("refill-1", "Refill policy", "A refill can be filled when 80 percent of the days of supply have passed."),
    ("refill-2", "Refill policy", "Patients who travel may ask for one early refill each year. A pharmacist must approve it."),
    ("cold-1", "Storage policy", "Keep vaccines between 2 and 8 degrees Celsius. Record the fridge temperature twice a day."),
    ("cold-2", "Storage policy", "If the fridge was out of range, do not use the vaccines. Label them and call the lead pharmacist."),
    ("visit-1", "Discharge policy", "Call every patient with heart failure within 48 hours of leaving the hospital."),
    ("visit-2", "Discharge policy", "Book a follow-up visit within 7 days for patients who live alone."),
    ("loan-1", "Hardship policy", "A borrower who lost a job can ask to pause payments for up to 6 months."),
    ("loan-2", "Hardship policy", "Ask for proof of income before a loan change is approved."),
    ("priv-1", "Privacy policy", "Never send patient names by email. Use the secure portal."),
], columns=["id", "title", "text"])
# [/passages]

# [search]
search = make_union(TfidfVectorizer(stop_words="english", ngram_range=(1, 2)),
                    TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5)))
index = search.fit_transform(passages.title + ". " + passages.text)

def find(question, k=3):
    """Search by words: good for names, codes, and exact terms."""
    scores = (search.transform([question]) @ index.T).toarray()[0] / 2      # 0 to 1
    return passages.assign(score=scores.round(2)).nlargest(k, "score")
# [/search]

# [meaning]
def ollama(path, body):
    """Call a model on this computer. Nothing leaves it."""
    request = urllib.request.Request(
        f"http://localhost:11434/api/{path}", json.dumps(body).encode(),
        {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=300) as reply:
        return json.load(reply)

def embed(texts):
    """Turn each text into a list of numbers. Texts with similar meaning get similar numbers."""
    v = np.array(ollama("embed", {"model": "nomic-embed-text", "input": texts})["embeddings"])
    return v / np.linalg.norm(v, axis=1, keepdims=True)

def find_by_meaning(question, k=3):
    vectors = embed([f"search_document: {p.title}. {p.text}" for p in passages.itertuples()])
    scores = vectors @ embed([f"search_query: {question}"])[0]
    return passages.assign(score=scores.round(2)).nlargest(k, "score")
# [/meaning]

# [prompt]
def build_prompt(question, found):
    sources = "\n".join(f"[{p.id}] {p.text}" for p in found.itertuples())
    return f"""Answer the question using only the sources below.
After each fact, write the source id in square brackets.
If the sources do not contain the answer, reply exactly: I don't know.

Sources:
{sources}

Question: {question}"""

def ask(question, model=None):
    prompt = build_prompt(question, find_by_meaning(question) if model else find(question))
    if model is None:
        return prompt                                     # read it before you send it anywhere
    return ollama("generate", {"model": model, "prompt": prompt, "stream": False,
                               "options": {"temperature": 0}})["response"].strip()
# [/prompt]

# [test]
tests = [("How early can I get a refill?", "refill-1"),
         ("What temperature should vaccines be stored at?", "cold-1"),
         ("The fridge was too warm last night. What now?", "cold-2"),
         ("When do we phone heart failure patients?", "visit-1"),
         ("Can a homeowner stop paying for a while after losing work?", "loan-1"),
         ("May I email a patient's name?", "priv-1")]

def check_search(name, finder):
    found = [(q, want, list(finder(q).id)) for q, want in tests]
    first = sum(ids[0] == want for _, want, ids in found)
    top_three = sum(want in ids for _, want, ids in found)
    print(f"{name}: right passage first {first} of {len(tests)}, "
          f"in the top three {top_three} of {len(tests)}")
    for q, want, ids in found:
        if ids[0] != want:
            print(f"   missed: {q} Found {ids[0]}, wanted {want}")

model = sys.argv[1] if len(sys.argv) > 1 else None
check_search("By words", find)
if model:
    check_search("By meaning", find_by_meaning)
# [/test]

for question in ["When do we phone heart failure patients?", "Who won the football match?"]:
    print(f"\nQ: {question}\n{ask(question, model)}")
