"""Optional. Keep a record of every training run with MLflow.
Needs: pip install mlflow. Then look at the runs: mlflow ui --backend-store-uri sqlite:///mlflow.db"""
import duckdb
import mlflow
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score

with duckdb.connect("mortgage.duckdb", read_only=True) as db:
    rows = db.sql("SELECT * FROM training_rows ORDER BY as_of, loan_id").df()
train = rows[rows.as_of <= "2024-06-05"]
test = rows[(rows.as_of >= "2025-01-05") & (rows.as_of <= "2025-03-05")]
features = ["days_late_now", "times_late_12m", "credit_score", "dti", "current_ltv"]

# [mlflow]
mlflow.set_tracking_uri("sqlite:///mlflow.db")         # one small file on your computer
mlflow.set_experiment("loan early warning")
for leaves in (7, 15, 31):
    with mlflow.start_run(run_name=f"leaves-{leaves}"):
        model = HistGradientBoostingClassifier(max_leaf_nodes=leaves, learning_rate=0.05,
                                               random_state=0)
        model.fit(train[features], train.went_60_late)
        chance = model.predict_proba(test[features])[:, 1]
        score = average_precision_score(test.went_60_late, chance)
        mlflow.log_params({"leaves": leaves, "trained_to": "2024-06-05",
                           "features": features})
        mlflow.log_metric("average_precision", score)
best = mlflow.search_runs(order_by=["metrics.average_precision DESC"])
print(best[["tags.mlflow.runName", "metrics.average_precision"]].round(3).to_string(index=False))
# [/mlflow]
