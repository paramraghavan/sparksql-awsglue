"""Let a language model write the note for an investigator, from graph facts only.
python fraud_11_explain.py              prints the prompt
python fraud_11_explain.py llama3.2:3b  asks a local model (needs Ollama)"""
import json
import sys
import urllib.request
from graph import run

# [facts]
FACTS = """
MATCH (c:Customer {id: $id})
MATCH (c)-[r:HAS_PHONE|LIVES_AT|USES_DEVICE]->(i:Identifier)<--(o:Customer)
WHERE COUNT { (i)<--() } <= 10
WITH c, r, i, count(o) AS others, count(o.fraud_confirmed_on) AS known_frauds
RETURN 'Customer ' + c.id + ' ' +
       CASE type(r) WHEN 'HAS_PHONE' THEN 'has phone ' WHEN 'LIVES_AT' THEN 'lives at ' ELSE 'uses device ' END +
       i.value + ', shared with ' + others + ' other customer(s). Confirmed frauds among them: ' + known_frauds + '.' AS fact
ORDER BY fact
"""
def prompt(customer):
    facts = run(FACTS, id=customer).fact.tolist()
    return ("Write two short sentences for a fraud investigator. Use only these facts. "
            "Do not say that the customer is a fraud. Say what to check next.\n\n- " + "\n- ".join(facts))
# [/facts]

text = prompt(3262)
if len(sys.argv) == 1:
    print(text)
else:
    body = json.dumps({"model": sys.argv[1], "prompt": text, "stream": False, "options": {"temperature": 0}}).encode()
    with urllib.request.urlopen(urllib.request.Request("http://localhost:11434/api/generate", body)) as answer:
        print(json.load(answer)["response"].strip())
