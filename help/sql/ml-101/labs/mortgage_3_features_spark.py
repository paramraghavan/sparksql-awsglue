"""Mortgage lab, step 3 in PySpark. Same features as the SQL file, then a check that they match.
Needs Java 17 or newer and: pip install pyspark"""
import os
import sys
import duckdb
from pyspark.sql import SparkSession, Window, functions as F

os.environ["PYSPARK_PYTHON"] = sys.executable
spark = (SparkSession.builder.master("local[4]").appName("features")
         .config("spark.sql.shuffle.partitions", 8).config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Bring the two clean tables over as Parquet files
with duckdb.connect("mortgage.duckdb", read_only=True) as db:
    for table in ("loans", "payments", "loan_features"):
        db.execute(f"COPY {table} TO 'data/{table}.parquet'")
loans = spark.read.parquet("data/loans.parquet")
payments = spark.read.parquet("data/payments.parquet")

# [spark]
as_of_dates = spark.sql("""
    SELECT explode(sequence(DATE '2023-01-05', DATE '2026-01-05', INTERVAL 1 MONTH)) AS as_of""")

newest_first = Window.partitionBy("as_of", "loan_id").orderBy(F.desc("month_end"))
known = (payments.join(F.broadcast(as_of_dates),
                       (F.col("received_on") <= F.col("as_of"))
                       & (F.col("month_end") > F.add_months("as_of", -12)))
         .withColumn("months_back", F.row_number().over(newest_first)))

late = F.col("days_past_due") > 0
history = known.groupBy("as_of", "loan_id").agg(
    F.max("month_end").alias("last_month"),
    F.max(F.when(F.col("months_back") == 1, F.col("days_past_due"))).alias("days_late_now"),
    F.max("days_past_due").alias("worst_12m"),
    F.count(F.when(late, 1)).alias("times_late_12m"),
    F.coalesce(F.min(F.when(late, F.col("months_back"))) - 1, F.lit(12)).alias("months_since_late"),
    F.max(F.when(F.col("months_back") == 1, F.col("balance"))).alias("balance"))

features = (history.join(loans, "loan_id")
    .where((F.col("days_late_now") < 60) & (F.col("last_month") > F.add_months("as_of", -1)))
    .select("as_of", "loan_id", "days_late_now", "worst_12m", "times_late_12m", "months_since_late",
            "credit_score", "dti", "rate", "channel",
            F.round(F.col("ltv") * F.col("balance") / F.col("amount"), 1).alias("current_ltv")))
# [/spark]

same = [c for c in features.columns if c != "current_ltv"]        # compare rounded decimals apart
from_sql = spark.read.parquet("data/loan_features.parquet")
a, b = features.select(same), from_sql.select([F.col(c).cast(features.schema[c].dataType) for c in same])
print("rows in Spark:", a.count(), " rows in DuckDB:", b.count())
print("rows that differ:", a.exceptAll(b).count() + b.exceptAll(a).count())
gap = (features.alias("a").join(from_sql.alias("b"), ["as_of", "loan_id"])
       .agg(F.max(F.abs(F.col("a.current_ltv") - F.col("b.current_ltv")))).first()[0])
print("largest difference in current_ltv:", round(gap, 3))

# [scale]
def score_batches(batches):
    """Runs on the workers. Each one loads the model once, then scores many batches."""
    import joblib
    model = joblib.load("model_2025-10-01.joblib")
    for pdf in batches:
        columns = model.feature_names_in_
        pdf["score"] = model.predict_proba(pdf[columns])[:, 1]
        yield pdf[["loan_id", "score"]]

newest = from_sql.where("as_of = DATE '2026-01-05'")
scores = newest.mapInPandas(score_batches, schema="loan_id long, score double")
# [/scale]
print("scored with Spark:", scores.count(), " highest:", round(scores.agg(F.max("score")).first()[0], 4))
