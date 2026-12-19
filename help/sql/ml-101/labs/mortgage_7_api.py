"""Mortgage lab, step 7. Answer one request at a time.
Run: uvicorn mortgage_7_api:app   then open http://127.0.0.1:8000/docs"""
import joblib
import pandas as pd
from fastapi import FastAPI
from pydantic import BaseModel, Field

VERSION = "2025-10-01"
model = joblib.load(f"model_{VERSION}.joblib")
app = FastAPI(title="Loan early warning")

class Loan(BaseModel):
    days_late_now: int = Field(ge=0, lt=60)
    worst_12m: int = Field(ge=0)
    times_late_12m: int = Field(ge=0, le=12)
    months_since_late: int = Field(ge=0, le=12)
    credit_score: float | None = Field(default=None, ge=300, le=850)
    dti: float | None = Field(default=None, ge=0, le=100)
    rate: float = Field(gt=0, lt=25)
    current_ltv: float = Field(gt=0, lt=200)
    loan_age: int = Field(ge=0)
    channel: str

@app.post("/score")
def score(loan: Loan):
    row = pd.DataFrame([loan.model_dump()]).astype({"credit_score": float, "dti": float})
    return {"score": round(float(model.predict_proba(row)[0, 1]), 4), "model_version": VERSION}
