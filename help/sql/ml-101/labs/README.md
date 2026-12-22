# Data engineering with ML: the labs

All data is invented. The labs run on a laptop, with no cloud account.

    python3 -m venv .venv
    source .venv/bin/activate          # Windows: .venv\Scripts\activate
    python -m pip install -r requirements.txt

| Run | What it does |
|---|---|
| `python learn_loans.py` | **Start here.** 22 short lessons with one example (`learn_loans.csv`) |
| `python run_lesson.py 1` | One lesson only: its code, then its result |
| `python quick_notes.py` | Common NumPy and pandas calls, and which model to use |
| `python learn_clinic.py` | The same steps in a clinic, in short form |
| `python starter.py` | **For your own question.** Copy it, and change five parts. Needs only `learn_loans.csv` |
| `python asof_small.py` | The as-of date with one loan and six payments |
| `python mortgage_run_all.py` | The whole mortgage pipeline, from files to monitoring |
| `python mortgage_look_at_data.py` | A first look at the sample loans, with one query |
| `python mortgage_4b_leakage.py` | What a leak looks like |
| `python mortgage_3_features_spark.py` | The same features in PySpark (optional install) |
| `uvicorn mortgage_7_api:app` | The model behind an API (optional install) |
| `python mlflow_example.py` | Keep a record of training runs (optional install) |
| `python deeper_1_luck.py` | Go deeper: is the model better than the rule, or lucky? |
| `python deeper_2_recalibrate.py` | Go deeper: correct chances that are too low |
| `python deeper_3_choose_and_explain.py` | Go deeper: tune settings, draw the line by cost, and see which features matter |
| `python case_1_medicine_refills.py` | Who is running out of medicine? SQL only |
| `python case_2_readmission.py` | Who may come back to hospital? |
| `python case_3_card_fraud.py` | Which card payments look wrong? |
| `python case_4_medicine_demand.py` | How many packs to order? |
| `python case_5_match_patients.py` | Is this the same patient? |
| `python case_6_sort_documents.py` | Which team gets this document? |
| `python prepay_run_all.py` | Portfolio project: which loans are paid off early, and when? |
| `python case_7_ask_documents.py` | Answer questions from your own documents |

This is teaching code. Don't use it to decide about real borrowers or patients.
