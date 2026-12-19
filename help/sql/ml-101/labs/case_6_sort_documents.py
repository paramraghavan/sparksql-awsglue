"""Use case 6. Send each document to the right team.
All text is invented."""
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report
from sklearn.pipeline import make_pipeline

rng = np.random.default_rng(4)
WORDS = {
    "pay stub": "gross pay net pay hours overtime employer deductions period earnings withholding federal year",
    "bank statement": "opening balance closing balance deposit withdrawal account statement period interest fee transfer",
    "appraisal": "appraised value property square feet bedrooms comparable sale condition market site garage",
    "insurance": "policy premium coverage dwelling deductible insured period property liability renewal agent",
}
COMMON = "date name address page total amount borrower loan number signed copy please see attached".split()

def scan(kind):
    """A short, messy text, like the output of a scanner."""
    other = rng.choice([k for k in WORDS if k != kind])
    words = list(rng.choice(WORDS[kind].split(), int(rng.integers(2, 9))))
    words += list(rng.choice(WORDS[other].split(), int(rng.integers(0, 5)))) + list(rng.choice(COMMON, 10))
    rng.shuffle(words)
    return " ".join(w.replace("e", "c").replace("o", "0") if rng.random() < .12 else w for w in words)

kinds = rng.choice(list(WORDS), 2400, p=[.4, .3, .2, .1])
docs = pd.DataFrame({"text": [scan(k) for k in kinds], "kind": kinds})

# [model]
train, test = docs.iloc[:1800], docs.iloc[1800:].copy()
model = make_pipeline(
    # Pieces of words survive scan errors
    TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5)),
    LogisticRegression(max_iter=1000),
).fit(train.text, train.kind)

chance = model.predict_proba(test.text)
test["guess"] = model.classes_[chance.argmax(axis=1)]
test["sure"] = chance.max(axis=1)
print(classification_report(test.kind, test.guess, digits=2))

auto = test[test.sure >= 0.80]
share, right = len(auto) / len(test), (auto.kind == auto.guess).mean()
print(f"Sorted by the model: {share:.0%}, and {right:.1%} of those are right")
print(f"Sent to a person:    {1 - share:.0%}")
# [/model]
