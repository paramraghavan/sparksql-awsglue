# PySpark 101 Examples For SQL And Database Users

This guide covers the PySpark operations used in most beginner and intermediate data engineering jobs. It is written for
people who already know SQL, tables, joins, keys, filters, aggregates, and ETL concepts.

## Before You Start: Prerequisites

Steps 1–4 get the local PySpark exercises running on a Mac or Windows PC. The core DataFrame and local CSV, JSON, and Parquet exercises need Java and Python. LocalStack is optional for the AWS labs. If you are using a Databricks notebook, start with [Run The DataFrame Examples In Databricks](#run-the-dataframe-examples-in-databricks).

| Tool    | Version | Why                                                                  |
| ------- | ------- | -------------------------------------------------------------------- |
| Java    | 17      | Spark runs on the JVM; Spark 3.5.x supports Java 8, 11, and 17       |
| Python  | 3.11    | Matches AWS Glue 5.x                                                 |
| PySpark | 3.5.6   | The version these examples were tested with; close to AWS Glue 5.x   |

`pip install pyspark` includes Spark itself, so you do not need to download Spark or set `SPARK_HOME` for the local
examples. Full step-by-step guides, including LocalStack, are in [setup-mac-local-spark.md](setup-mac-local-spark.md)
and [setup-windows-local-spark.md](setup-windows-local-spark.md).

### Step 1: Install Java 17 And Python 3.11

#### macOS Terminal

If you are new to Homebrew, start with [Install Homebrew](setup-mac-local-spark.md#step-1-install-homebrew).

```bash
brew install openjdk@17 python@3.11
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
python3.11 --version
```

Expect Java 17 and Python 3.11. Add the two `export` lines to `~/.zshrc` if you want new Terminal windows to load them automatically. If you paste a block with comments directly into zsh, run `setopt interactive_comments` first.

#### Windows PowerShell

Install [Java 17](setup-windows-local-spark.md#step-1-install-java-17) and [Python 3.11](setup-windows-local-spark.md#step-2-install-python-311) using the Windows setup guide. Set `JAVA_HOME` to the actual JDK installation folder, then open a new PowerShell window and verify:

```powershell
java -version
py -3.11 --version
$env:JAVA_HOME
```

Expect Java 17, Python 3.11, and the path to the JDK. Check that `JAVA_HOME` points to the directory containing `bin\java.exe`.

### Step 2: Create The Lab Folder And Virtual Environment

Use one lab folder for the notebook and the data. The file examples resolve paths such as `data/input/orders.csv` from that folder.

#### macOS Terminal

```bash
mkdir -p "$HOME/spark-glue-local-lab"
cd "$HOME/spark-glue-local-lab"
python3.11 -m venv .venv
source .venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
python -m pip install --upgrade pip
python -m pip install "pyspark==3.5.6" pandas pyarrow jupyterlab ipykernel
```

#### Windows PowerShell

```powershell
$lab = Join-Path $HOME "spark-glue-local-lab"
New-Item -ItemType Directory -Path $lab -Force | Out-Null
Set-Location $lab
py -3.11 -m venv .venv
$labPython = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:PYSPARK_PYTHON = $labPython
& $labPython -m pip install --upgrade pip
& $labPython -m pip install "pyspark==3.5.6" pandas pyarrow jupyterlab ipykernel
```

PowerShell calls the virtual environment's Python directly. This also works when your machine blocks the activation script. On both platforms, `PYSPARK_PYTHON` makes the Spark workers use the same Python as the lab. [Python virtual environments](https://docs.python.org/3.11/library/venv.html).

### Step 3: Create The Sample Data And Check Spark

Save this as a plain-text file named `check_setup.py` in the lab folder. On Windows, confirm the file name ends in `.py`.

```python
from pathlib import Path

from pyspark.sql import SparkSession

# 1. Create the input files used throughout this guide (safe to re-run).
input_dir = Path("data/input")
input_dir.mkdir(parents=True, exist_ok=True)
Path("data/output").mkdir(parents=True, exist_ok=True)

(input_dir / "orders.csv").write_text(
    "order_id,customer_id,order_date,status,category,amount\n"
    "1,C001,2026-01-01,COMPLETE,books,35.50\n"
    "2,C002,2026-01-01,COMPLETE,electronics,299.99\n"
    "3,C001,2026-01-02,CANCELLED,books,15.00\n"
    "4,C003,2026-01-02,COMPLETE,grocery,42.25\n"
    "5,C002,2026-01-03,COMPLETE,electronics,99.99\n"
    "6,C004,2026-01-03,RETURNED,grocery,18.75\n"
)

# JSON Lines: one JSON object per line, which is what spark.read.json expects by default.
(input_dir / "customers.json").write_text(
    '{"customer_id":"C001","customer_name":"Asha","state":"CA","segment":"retail"}\n'
    '{"customer_id":"C002","customer_name":"Ben","state":"NY","segment":"business"}\n'
    '{"customer_id":"C003","customer_name":"Cara","state":"TX","segment":"retail"}\n'
    '{"customer_id":"C004","customer_name":"Dev","state":"WA","segment":"retail"}\n'
)

# 2. Start Spark and read the files back.
spark = SparkSession.builder.appName("check-setup").master("local[2]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

orders = spark.read.option("header", True).option("inferSchema", True).csv("data/input/orders.csv")
customers = spark.read.json("data/input/customers.json")

print("Spark  :", spark.version)
print("Folder :", Path.cwd())
print("Orders :", orders.count(), "rows (expected 6)")
print("Custs  :", customers.count(), "rows (expected 4)")

assert orders.count() == 6 and customers.count() == 4
print("Setup OK")
spark.stop()
```

Run it from the lab folder in the same terminal or PowerShell session you used in Step 2.

**macOS Terminal**

```bash
python check_setup.py
```

**Windows PowerShell**

```powershell
& $labPython .\check_setup.py
```

Expected output (Spark may also print a few `WARN` lines, which are normal locally):

```text
Spark  : 3.5.6
Folder : <your lab folder>
Orders : 6 rows (expected 6)
Custs  : 4 rows (expected 4)
Setup OK
```

The lab folder now looks like this:

```text
spark-glue-local-lab/
├── .venv/
├── check_setup.py
└── data/
    ├── input/
    │   ├── orders.csv        6 orders + header row
    │   └── customers.json    4 customers, one JSON object per line
    └── output/               examples write results here
```

### Step 4: Run The Examples

Open JupyterLab from the lab folder. Run the kernel registration once per virtual environment. On later runs, repeat the folder, environment, and launch commands.

**macOS Terminal**

```bash
cd "$HOME/spark-glue-local-lab"
source .venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
python -m ipykernel install --user --name pyspark-101 --display-name "PySpark 101"
python -m jupyterlab
```

**Windows PowerShell**

```powershell
Set-Location (Join-Path $HOME "spark-glue-local-lab")
$labPython = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:PYSPARK_PYTHON = $labPython
& $labPython -m ipykernel install --user --name pyspark-101 --display-name "PySpark 101"
& $labPython -m jupyterlab
```

1. In JupyterLab, create a notebook at the lab folder's top level and select the **PySpark 101** kernel.
2. Check that you have the intended kernel and folder:

   ```python
   import sys
   from pathlib import Path

   print("Python:", sys.executable)
   print("Notebook folder:", Path.cwd())
   assert Path("data/input/orders.csv").is_file(), "Run Step 3 and open the notebook at the lab root."
   ```

   The Python path should include `.venv`. The notebook folder should be `spark-glue-local-lab`.
3. In a new cell, run the local Spark setup from [section 3](#3-setup-pattern-used-in-examples). In the next cell, run `spark.range(5).show()` and confirm you see IDs 0 through 4.
4. Use the in-memory `orders` and `customers` code from [section 4](#4-create-sample-data) for the first DataFrame exercises. For file-based practice, use the sample files created in Step 3 and start with [section 5](#5-read-files).

If you prefer scripts, put the local Spark setup and the example in a `.py` file, then run it with the same lab Python used for `check_setup.py`. If you already use a different Jupyter installation, the named kernel still selects the lab's Python. Launch Jupyter from the lab folder so the relative paths work. [IPython kernel installation](https://ipython.readthedocs.io/en/stable/install/kernel_install.html).

### If Something Fails

| Error or symptom                                      | Fix                                                                                       |
| ----------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `JAVA_GATEWAY_EXITED` or `Unable to locate a Java Runtime` | Java is missing or `JAVA_HOME` is wrong. Re-check `java -version` in the same terminal. |
| `UnsupportedClassVersionError` or errors mentioning Java 21+ | Spark 3.5 needs Java 8, 11, or 17. Point `JAVA_HOME` at Java 17.                   |
| `ModuleNotFoundError: No module named 'pyspark'` | Use the lab Python from Step 2. In a notebook, select the **PySpark 101** kernel. |
| `PATH_NOT_FOUND ... data/input/orders.csv` | Run Step 3 and open the notebook at the lab folder's top level. Check `Path.cwd()`. |
| `Python in worker has different version` | Restart the kernel and run Jupyter with the `PYSPARK_PYTHON` setting from Step 4. |
| Windows file operations fail with a Hadoop or `winutils.exe` error | See the [Windows Hadoop troubleshooting note](setup-windows-local-spark.md#hadoop-utility-note-only-if-needed). |

### Run The DataFrame Examples In Databricks

Open a Python notebook attached to Databricks compute. Use the notebook's existing `spark` session and run the in-memory `orders` and `customers` cells in [section 4](#4-create-sample-data). Run these imports first:

```python
from pyspark.sql import Window
from pyspark.sql import functions as F
```

Use `display(orders)` in Databricks for an interactive preview. `orders.show()` works in both environments. For file examples, replace the local paths with paths in a Unity Catalog volume you can access, such as `/Volumes/<catalog>/<schema>/<volume>/input/orders.csv`. Use `spark.table("catalog.schema.orders")` for a registered table. Databricks manages the notebook's Spark session. The sections that use LocalStack and the Glue Data Catalog are separate local or AWS labs. [Databricks DataFrame tutorial](https://docs.databricks.com/aws/en/getting-started/dataframes) · [Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/).

## 1. What You Will Learn

This guide is organized as a study path for SQL/database users who want their first data engineering job. Start with the
local PySpark sections first. After you are comfortable reading, transforming, joining, and writing files locally, move
to LocalStack and AWS Glue concepts.

Recommended study order:

1. Learn the SQL-to-PySpark mental model (section 2) and memorize the core constructs (section 3A).
2. Run local examples with small data.
3. Practice common transformations: filter, join, aggregate, window functions.
4. Write Parquet and understand partitioned output.
5. Learn why Spark CRUD is different from database CRUD.
6. Practice LocalStack S3 as a local AWS simulator.
7. Learn Glue Data Catalog for interview and real-world data lake work.

By the end, you should be able to explain and build a small batch ETL pipeline: read raw files, clean and join data,
write partitioned Parquet, validate output, and describe how the dataset would be cataloged for Athena or Glue.

## 2. SQL To PySpark Mental Model

For SQL users, the easiest way to learn PySpark is to map familiar SQL operations to DataFrame operations.

- A Spark DataFrame feels like a SQL table or view.
- Transformations build a plan. Examples: `select`, `filter`, `join`, `groupBy`.
- Actions run the plan. Examples: `show`, `count`, `write`, `collect`.
- Spark is distributed, so output is usually a folder with many `part-*` files.
- S3 is object storage, not a database. Updates usually mean rewriting files or partitions unless you use Iceberg,
  Delta, or Hudi.

### PySpark To SQL Cheat Sheet


| SQL                       | PySpark                                                |
| ------------------------- | ------------------------------------------------------ |
| `select a, b from t`      | `df.select("a", "b")`                                  |
| `where amount > 100`      | `df.where(F.col("amount") > 100)` or `df.filter(...)`  |
| `group by category`       | `df.groupBy("category").agg(...)`                      |
| `count(*)`                | `F.count("*")`                                         |
| `sum(amount)`             | `F.sum("amount")`                                      |
| `case when`               | `F.when(...).otherwise(...)`                           |
| `left join`               | `left.join(right, key, "left")`                        |
| `union all`               | `df1.unionByName(df2)`                                 |
| `row_number() over (...)` | `F.row_number().over(Window...)`                       |
| `sum(amount) over (...)`  | `F.sum("amount").over(Window...)`                      |
| `create table as select`  | `df.write.saveAsTable(...)` or `df.write.parquet(...)` |

### `where` And `filter` Are The Same Method

`df.where(...)` is another name for `df.filter(...)`. Both keep the rows where the condition is true and return a new
DataFrame. Pick one and use it consistently: `where` reads like SQL, `filter` is more common in PySpark code. This
guide uses both.

Sample rows for the examples below:

```text
order_id  status     amount
1         COMPLETE   35.50
2         COMPLETE   299.99
3         CANCELLED  150.00
4         COMPLETE   NULL
```

```python
# SQL: WHERE amount > 100                               -> orders 2, 3
df.where(F.col("amount") > 100)
df.filter(F.col("amount") > 100)                        # same result
df.filter("amount > 100")                               # same, written as Spark SQL text

# SQL: WHERE amount > 100 AND status = 'COMPLETE'       -> order 2
df.filter((F.col("amount") > 100) & (F.col("status") == "COMPLETE"))
df.filter(F.col("amount") > 100).filter(F.col("status") == "COMPLETE")   # chained filters also mean AND
df.filter("amount > 100 AND status = 'COMPLETE'")

# SQL: WHERE amount > 100 OR status = 'CANCELLED'       -> orders 2, 3
df.filter((F.col("amount") > 100) | (F.col("status") == "CANCELLED"))

# SQL: WHERE NOT (amount > 100)                         -> order 1 only
df.filter(~(F.col("amount") > 100))

# SQL: WHERE amount BETWEEN 100 AND 300                 -> orders 2, 3
df.filter(F.col("amount").between(100, 300))

# SQL: WHERE status IN ('COMPLETE', 'RETURNED')         -> orders 1, 2, 4
df.filter(F.col("status").isin("COMPLETE", "RETURNED"))
```

Rules for combining conditions:

| Write             | Not                     | Why                                                                                      |
| ----------------- | ----------------------- | ---------------------------------------------------------------------------------------- |
| `&`, `\|`, `~`    | `and`, `or`, `not`      | Python's keywords need a True/False value: `CANNOT_CONVERT_COLUMN_INTO_BOOL`             |
| `(a > 1) & (b == 2)` | `a > 1 & b == 2`     | `&` binds tighter than `>` and `==` in Python, so each condition needs its own brackets   |

**NULL rows are dropped by both a condition and its opposite.** Order 4 has `amount` NULL, so `amount > 100` is
unknown, not false. It appears in neither `F.col("amount") > 100` nor `~(F.col("amount") > 100)`. To keep it, add
`| F.col("amount").isNull()`. This is the same three-valued logic as SQL `WHERE`.

### Cheat Sheet Examples: SQL And PySpark Side By Side

Each example below shows the SQL from the cheat sheet, the PySpark version, and the result. Both versions return the
same rows; this was checked with Spark 3.5.6. Paste the setup block once into a notebook or the `pyspark` shell, then
run any example.

Setup: two small tables, also registered as SQL views so the SQL versions run too:

```python
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("cheat-sheet").master("local[2]").getOrCreate()

orders = spark.createDataFrame(
    [(1, "C001", "books",       35.50,  "COMPLETE"),
     (2, "C002", "electronics", 299.99, "COMPLETE"),
     (3, "C001", "books",       150.00, "CANCELLED"),
     (4, "C003", "grocery",     42.25,  "COMPLETE"),
     (5, "C002", "electronics", 99.99,  "COMPLETE")],
    "order_id int, customer_id string, category string, amount double, status string",
)
customers = spark.createDataFrame(
    [("C001", "Asha"), ("C002", "Ben"), ("C004", "Dev")],
    "customer_id string, customer_name string",
)

orders.createOrReplaceTempView("orders")        # lets spark.sql("... FROM orders ...") work
customers.createOrReplaceTempView("customers")
```

Spark does not guarantee row order, so the examples end with `.orderBy(...)` to make the output repeatable.

#### 1. `SELECT a, b FROM t` → `df.select("a", "b")`

```python
spark.sql("SELECT order_id, amount FROM orders").orderBy("order_id").show()

orders.select("order_id", "amount").orderBy("order_id").show()
```

```text
+--------+------+
|order_id|amount|
+--------+------+
|       1|  35.5|
|       2|299.99|
|       3| 150.0|
|       4| 42.25|
|       5| 99.99|
+--------+------+
```

#### 2. `WHERE amount > 100` → `df.where(F.col("amount") > 100)`

```python
spark.sql("SELECT order_id, amount FROM orders WHERE amount > 100").orderBy("order_id").show()

orders.where(F.col("amount") > 100).select("order_id", "amount").orderBy("order_id").show()
# orders.filter(F.col("amount") > 100) is the same: filter and where are one method.
```

```text
+--------+------+
|order_id|amount|
+--------+------+
|       2|299.99|
|       3| 150.0|
+--------+------+
```

#### 3. `GROUP BY` with `count(*)` and `sum(amount)` → `groupBy(...).agg(F.count("*"), F.sum(...))`

The cheat sheet lists `group by`, `count(*)`, and `sum(amount)` separately; they are almost always used together:

```python
spark.sql("""
    SELECT category, count(*) AS order_count, sum(amount) AS total_amount
    FROM orders
    GROUP BY category
""").orderBy("category").show()

(orders
    .groupBy("category")
    .agg(
        F.count("*").alias("order_count"),      # count(*)    AS order_count
        F.sum("amount").alias("total_amount"),  # sum(amount) AS total_amount
    )
    .orderBy("category")
    .show())
```

```text
+-----------+-----------+------------+
|   category|order_count|total_amount|
+-----------+-----------+------------+
|      books|          2|       185.5|
|electronics|          2|      399.98|
|    grocery|          1|       42.25|
+-----------+-----------+------------+
```

`F.count("*")` counts rows. `F.count("amount")` would count only rows where `amount` is not NULL.

#### 4. `CASE WHEN` → `F.when(...).otherwise(...)`

```python
spark.sql("""
    SELECT order_id, amount,
           CASE WHEN amount >= 100 THEN 'HIGH' ELSE 'LOW' END AS amount_band
    FROM orders
""").orderBy("order_id").show()

(orders
    .select(
        "order_id",
        "amount",
        F.when(F.col("amount") >= 100, "HIGH").otherwise("LOW").alias("amount_band"),
    )
    .orderBy("order_id")
    .show())
```

```text
+--------+------+-----------+
|order_id|amount|amount_band|
+--------+------+-----------+
|       1|  35.5|        LOW|
|       2|299.99|       HIGH|
|       3| 150.0|       HIGH|
|       4| 42.25|        LOW|
|       5| 99.99|        LOW|
+--------+------+-----------+
```

More branches chain like `CASE WHEN ... WHEN ...`: `F.when(c1, "A").when(c2, "B").otherwise("C")`. Without
`.otherwise`, unmatched rows get NULL, the same as SQL without `ELSE`.

#### 5. `LEFT JOIN` → `left.join(right, key, "left")`

```python
spark.sql("""
    SELECT o.order_id, o.customer_id, c.customer_name
    FROM orders o
    LEFT JOIN customers c ON o.customer_id = c.customer_id
""").orderBy("order_id").show()

(orders
    .join(customers, "customer_id", "left")     # key given as a name: one customer_id column in the result
    .select("order_id", "customer_id", "customer_name")
    .orderBy("order_id")
    .show())
```

```text
+--------+-----------+-------------+
|order_id|customer_id|customer_name|
+--------+-----------+-------------+
|       1|       C001|         Asha|
|       2|       C002|          Ben|
|       3|       C001|         Asha|
|       4|       C003|         NULL|
|       5|       C002|          Ben|
+--------+-----------+-------------+
```

Every order is kept. `C003` has no customer row, so `customer_name` is NULL. Customer `C004` has no orders and does
not appear, because a left join keeps all rows from the **left** side only.

**Which `customer_id` does the DataFrame version return?** In SQL you choose with `o.customer_id`. In the DataFrame
version you don't have to: passing the key **as a name** (`"customer_id"`) works like SQL `JOIN ... USING
(customer_id)`. Spark **merges** the two key columns into one, filled from the side that keeps all its rows:

| Join type | Merged `customer_id` comes from |
|---|---|
| `"left"` | The left table (`orders`), the same as `o.customer_id` in the SQL. That's why order 4 still shows `C003` |
| `"right"` | The right table (`customers`) |
| `"full"` | Whichever side has a value, i.e. `coalesce(orders.customer_id, customers.customer_id)` |
| `"inner"` | Either: on matched rows the two values are equal |

If you join with an **expression** instead, both columns are kept, and Spark refuses to guess:

```python
orders.join(customers, orders.customer_id == customers.customer_id, "left").select("customer_id")
# AnalysisException: [AMBIGUOUS_REFERENCE] Reference `customer_id` is ambiguous
```

Then pick the side explicitly with aliases, exactly like the SQL:

```python
(orders.alias("o")
    .join(customers.alias("c"), F.col("o.customer_id") == F.col("c.customer_id"), "left")
    .select("o.order_id", "o.customer_id", "c.customer_name"))
```

Rule of thumb: if the key has the **same name** on both sides, pass the name (`"customer_id"`, or
`["k1", "k2"]` for several keys). If the names differ or you need extra conditions, use an expression with aliases.

#### 6. `UNION ALL` → `df1.unionByName(df2)`

```python
new_orders = spark.createDataFrame([(6, "C004", "books", 20.00, "COMPLETE")], orders.schema)
new_orders.createOrReplaceTempView("new_orders")

spark.sql("""
    SELECT order_id, amount FROM orders
    UNION ALL
    SELECT order_id, amount FROM new_orders
""").orderBy("order_id").show()

orders.unionByName(new_orders).select("order_id", "amount").orderBy("order_id").show()
```

```text
+--------+------+
|order_id|amount|
+--------+------+
|       1|  35.5|
|       2|299.99|
|       3| 150.0|
|       4| 42.25|
|       5| 99.99|
|       6|  20.0|
+--------+------+
```

`unionByName` matches columns by name. `union` matches them by position, which silently mixes up columns if the two
DataFrames list them in a different order. Like `UNION ALL`, both keep duplicates; add `.distinct()` for SQL `UNION`.

#### 7. `row_number() OVER (...)` → `F.row_number().over(Window...)`

Number each customer's orders from the largest amount down:

```python
spark.sql("""
    SELECT customer_id, order_id, amount,
           row_number() OVER (PARTITION BY customer_id ORDER BY amount DESC) AS rn
    FROM orders
""").orderBy("customer_id", "rn").show()

w = Window.partitionBy("customer_id").orderBy(F.col("amount").desc())   # the OVER (...) part

(orders
    .select("customer_id", "order_id", "amount", F.row_number().over(w).alias("rn"))
    .orderBy("customer_id", "rn")
    .show())
```

```text
+-----------+--------+------+---+
|customer_id|order_id|amount| rn|
+-----------+--------+------+---+
|       C001|       3| 150.0|  1|
|       C001|       1|  35.5|  2|
|       C002|       2|299.99|  1|
|       C002|       5| 99.99|  2|
|       C003|       4| 42.25|  1|
+-----------+--------+------+---+
```

Keep only `rn == 1` to get each customer's largest order: `.filter(F.col("rn") == 1)`.

#### 7A. `sum(amount) OVER (PARTITION BY ...)` → `F.sum("amount").over(Window...)`

`GROUP BY customer_id` collapses each customer to one row. `sum(...) OVER (PARTITION BY customer_id)` computes the same
total but **keeps every row** and puts the total next to it. Any aggregate works this way: `sum`, `count`, `avg`, `min`,
`max`.

**Customer total on every row** (no `ORDER BY` inside `OVER`, so the window is the whole partition):

```python
spark.sql("""
    SELECT customer_id, order_id, amount,
           sum(amount) OVER (PARTITION BY customer_id) AS customer_total,
           round(amount / sum(amount) OVER (PARTITION BY customer_id) * 100, 1) AS pct_of_customer
    FROM orders
""").orderBy("customer_id", "order_id").show()

by_customer = Window.partitionBy("customer_id")                         # PARTITION BY customer_id

(orders
    .select("customer_id", "order_id", "amount",
            F.sum("amount").over(by_customer).alias("customer_total"),
            F.round(F.col("amount") / F.sum("amount").over(by_customer) * 100, 1).alias("pct_of_customer"))
    .orderBy("customer_id", "order_id")
    .show())
```

```text
+-----------+--------+------+--------------+---------------+
|customer_id|order_id|amount|customer_total|pct_of_customer|
+-----------+--------+------+--------------+---------------+
|       C001|       1|  35.5|         185.5|           19.1|
|       C001|       3| 150.0|         185.5|           80.9|
|       C002|       2|299.99|        399.98|           75.0|
|       C002|       5| 99.99|        399.98|           25.0|
|       C003|       4| 42.25|         42.25|          100.0|
+-----------+--------+------+--------------+---------------+
```

Compare with example 3: there `groupBy` returned one row per category. Here all 5 orders are still present.

**Running total per customer** (add `ORDER BY` and a frame: from the first row of the partition up to this row):

```python
spark.sql("""
    SELECT customer_id, order_id, amount,
           sum(amount) OVER (PARTITION BY customer_id ORDER BY order_id
                             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total
    FROM orders
""").orderBy("customer_id", "order_id").show()

running = (Window.partitionBy("customer_id")
           .orderBy("order_id")
           .rowsBetween(Window.unboundedPreceding, Window.currentRow))  # ROWS BETWEEN ... AND CURRENT ROW

(orders
    .select("customer_id", "order_id", "amount", F.sum("amount").over(running).alias("running_total"))
    .orderBy("customer_id", "order_id")
    .show())
```

```text
+-----------+--------+------+-------------+
|customer_id|order_id|amount|running_total|
+-----------+--------+------+-------------+
|       C001|       1|  35.5|         35.5|
|       C001|       3| 150.0|        185.5|
|       C002|       2|299.99|       299.99|
|       C002|       5| 99.99|        399.98|
|       C003|       4| 42.25|        42.25|
+-----------+--------+------+-------------+
```

| `OVER (...)` contains                         | Rows each sum covers                                     |
| --------------------------------------------- | -------------------------------------------------------- |
| `PARTITION BY c` only                         | The whole partition: every row gets the same total       |
| `PARTITION BY c ORDER BY x`                   | Start of partition up to this row **and its ties** on `x` |
| `PARTITION BY c ORDER BY x ROWS BETWEEN ...`  | Exactly the rows you name                                |

Adding `ORDER BY` changes the result even without a frame clause: the default frame becomes `RANGE BETWEEN UNBOUNDED
PRECEDING AND CURRENT ROW`. Here `order_id` is unique, so it gives the same running total. If two rows share the
`ORDER BY` value (for example two orders on the same date), `RANGE` gives both rows the same total, including each
other. `ROWS` adds them one at a time, but which tied row comes first is arbitrary. Write the frame explicitly, and
order by a unique column (or add one as a tie-breaker, such as `.orderBy("order_date", "order_id")`) for repeatable
running totals.

#### 8. `CREATE TABLE AS SELECT` → `df.write.saveAsTable(...)` or `df.write.parquet(...)`

```python
spark.sql("""
    CREATE TABLE completed_orders_sql USING parquet AS
    SELECT * FROM orders WHERE status = 'COMPLETE'
""")

completed = orders.where(F.col("status") == "COMPLETE")

# A table: files plus a catalog entry, so SQL can use it by name.
completed.write.mode("overwrite").saveAsTable("completed_orders")

# Files only: no catalog entry; read it back by path.
completed.write.mode("overwrite").parquet("data/output/completed_orders_parquet")

spark.table("completed_orders").count()                                  # 4
spark.read.parquet("data/output/completed_orders_parquet").count()       # 4
spark.sql("SHOW TABLES").show()
```

```text
+---------+--------------------+-----------+
|namespace|           tableName|isTemporary|
+---------+--------------------+-----------+
|  default|    completed_orders|      false|
|  default|completed_orders_sql|      false|
|         |           customers|       true|
|         |          new_orders|       true|
|         |              orders|       true|
+---------+--------------------+-----------+
```

- `saveAsTable` writes Parquet files into the warehouse folder (`spark-warehouse/` in the folder you started from) and
  registers the table, like `CREATE TABLE AS SELECT`.
- `write.parquet` only writes files. This is what most S3 pipelines do; a catalog table is added later if needed
  (see section 27).
- `mode("overwrite")` replaces existing data. Without it, writing to an existing table or path fails. The SQL
  `CREATE TABLE` also fails if the table exists; in the same session, run `DROP TABLE IF EXISTS completed_orders_sql`
  first.
- **Rerunning in a new session fails** with `LOCATION_ALREADY_EXISTS`, even with `mode("overwrite")`. The local
  in-memory catalog forgets the tables when the session stops, but their folders stay in `spark-warehouse/`, and Spark
  will not create a new table over an existing folder. Delete the old folders first, for example
  `rm -rf spark-warehouse/completed_orders spark-warehouse/completed_orders_sql`. `write.parquet(...)` to a path has no
  such problem.

**Temporary view or permanent table: which one, and when?**

`SHOW TABLES` above lists two kinds of names. `orders`, `customers` and `new_orders` have `isTemporary = true`.
`completed_orders` and `completed_orders_sql` have `isTemporary = false`: they are real tables with their own files.

| | Temporary view (`createOrReplaceTempView`) | Permanent table (`saveAsTable`, `CREATE TABLE ... AS SELECT`) |
| --- | --- | --- |
| Writes data? | No. It is only a name for a DataFrame; the query reruns each time you use it | Yes. Parquet files are written to the warehouse folder or a path you give |
| Who can see it? | Only this Spark session | Any session or job that uses the same catalog |
| How long does it last? | Until the session stops | The files stay until you drop the table or delete them |
| Use it for | Running SQL on a DataFrame inside one notebook or job; naming intermediate steps | Results other jobs, people or tools (Athena, BI dashboards, other notebooks) query **by name** |

When to create a permanent table like `completed_orders`:

- **Another job or person reads the result by name.** For example, a nightly job builds `completed_orders` and a
  reporting job runs `SELECT ... FROM completed_orders` without knowing where the files are.
- **You want a curated, reusable dataset.** Clean once, save as a table, and let many queries reuse it instead of
  recomputing from raw data each time.
- **Query tools need it.** Athena, Redshift Spectrum and most BI tools find data through a catalog (on AWS, the Glue
  Data Catalog), not through raw paths.

When **not** to: for an intermediate step used only inside the same job, a temporary view (or just keeping the
DataFrame in a variable) is enough. Writing a table there only adds files to clean up.

Two things to know before relying on permanent tables:

- **The catalog in this local lab is in-memory.** The files are permanent, but the table *names* are forgotten when the
  session stops (that is why the rerun above fails). On EMR or Glue configured with the Glue Data Catalog, or with a
  Hive metastore, the names are kept too. Section 27 covers the Glue Data Catalog.
- **Managed vs external tables.** `saveAsTable("t")` with no path creates a **managed** table: Spark owns the files, and
  `DROP TABLE t` deletes them. Add a path to create an **external** table, where `DROP TABLE` removes only the name
  and leaves the files:

  ```python
  completed.write.mode("overwrite").option("path", "data/output/completed_orders_ext").saveAsTable("completed_orders_ext")
  ```

  In SQL, add `LOCATION 'path'` after `USING parquet`. Shared data on S3 is usually external, so dropping a table by
  mistake does not delete the data. `DESCRIBE TABLE EXTENDED t` shows `Type: MANAGED` or `EXTERNAL`.

### When To Use `F.col("x")` And When A Plain `"x"` Is Enough

`"amount"` is just a Python string. `F.col("amount")` is a Spark **Column expression**: something Spark can compare,
calculate with, rename, or sort. Rule of thumb: **if you only name a column, a string is enough; if you do anything to
the column, use `F.col`.**

A plain string is fine when a method or function only needs the column's name:

```python
df.select("order_id", "amount")
df.groupBy("category").agg(F.sum("amount"))     # F.sum, F.upper, F.to_date, ... accept names
df.orderBy("amount", ascending=False)
df.drop("status")
df.dropDuplicates(["order_id"])
df.join(other, on="customer_id", how="left")
df.withColumnRenamed("amount", "order_amount")
```

Use `F.col` when you build an expression with the column:

```python
df.filter(F.col("amount") > 100)                                # comparison
df.withColumn("amount_x2", F.col("amount") * 2)                 # arithmetic
df.select(F.col("amount").alias("order_amount"))                # .alias
df.withColumn("amount", F.col("amount").cast("decimal(12,2)"))  # .cast
df.orderBy(F.col("amount").desc())                              # .desc / .asc_nulls_last
df.filter(F.col("currency").isNull())                           # .isNull / .isin / .like / .between
df.filter((F.col("amount") > 0) & (F.col("status") == "COMPLETE"))   # combining conditions
```

What goes wrong if you use a string instead:

| You write                           | What happens                                                                                  |
| ----------------------------------- | --------------------------------------------------------------------------------------------- |
| `df.filter("amount" > 100)`         | Python compares a string to a number before Spark sees it: `TypeError`                        |
| `"amount".alias("a")`               | `AttributeError`: a Python string has no `.alias`                                             |
| `df.withColumn("x", "amount")`      | `PySparkTypeError [NOT_COLUMN]`: the second argument must be a Column; use `F.col("amount")`  |
| `F.coalesce("currency", "UNKNOWN")` | `UNKNOWN` is treated as a **column name** and is not found; write `F.lit("UNKNOWN")`          |

**Literal values need `F.lit`.** Most functions read a string argument as a column name, so wrap constant values:
`F.lit("UNKNOWN")`, `F.lit(0)`. Two common exceptions: the result values in `F.when(cond, "HIGH").otherwise("LOW")`
and the right-hand side of a comparison such as `F.col("status") == "COMPLETE"` are already treated as literals.

**`F.col("x")` vs `df["x"]` vs `df.x`.** All three create a Column. `df["x"]` and `df.x` are tied to that specific
DataFrame variable. `F.col("x")` is resolved against whatever DataFrame it is used on, so it also works for columns
created earlier in the same chain:

```python
(df.withColumn("amount_x2", F.col("amount") * 2)
   .filter(F.col("amount_x2") > 200))       # works
# .filter(df["amount_x2"] > 200)            # fails: the original df has no amount_x2
```

Prefer `F.col` in pipelines. Use `df["x"]` when two joined DataFrames have the same column name and you must say which
one you mean, for example `orders.join(customers, orders["customer_id"] == customers["customer_id"])`.

**A SQL string also works in some places:** `df.filter("amount > 100")` and `df.selectExpr("amount * 2 AS amount_x2")`
take Spark SQL text. This is handy for quick tests, but typos are found only when Spark parses the text at run time.

For guidance on choosing either style, see [When to use Spark SQL vs DataFrame functions](#when-to-use-spark-sql-vs-pyspark-dataframe-functions) after the sample data.

## 3. Setup Pattern Used In Examples

`F` below is an alias for `pyspark.sql.functions`, the module containing built-in Spark column functions. `Window` defines window specifications, and `SparkSession` is the entry point for working with Spark.

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

# local = run Spark on your own machine, not on a cluster.
# [2] = use 2 local worker threads.
spark = (
    SparkSession.builder
    .appName("pyspark-101")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
```

For local files:

```python
orders_path = "data/input/orders.csv"
customers_path = "data/input/customers.json"
```

These relative paths work when you start Python, Jupyter, or `spark-submit` from the lab folder created in
[Before You Start: Prerequisites](#before-you-start-prerequisites), where `check_setup.py` created `data/input/`. If you
get `PATH_NOT_FOUND`, check `os.getcwd()`: either restart from the lab folder or use absolute paths, for example
`orders_path = str(Path("data/input/orders.csv").resolve())`. On a cluster, local relative paths do not work for
executors on other machines; use S3, HDFS, or another shared path instead.

For LocalStack S3, skip this until you reach the LocalStack sections later in the guide:

```python
spark = (
    SparkSession.builder
    .appName("pyspark-101-localstack")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    # The S3 jars. Without this line: ClassNotFoundException ... S3AFileSystem not found.
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:4566")
    .config("spark.hadoop.fs.s3a.access.key", "test")
    .config("spark.hadoop.fs.s3a.secret.key", "test")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
```

The plain `pyspark-101` session above **cannot read `s3a://` paths**: it has neither the S3 jars nor the LocalStack
settings, and fails with `ClassNotFoundException: Class org.apache.hadoop.fs.s3a.S3AFileSystem not found`. Use the
LocalStack session instead:

- **Notebook or `python` script:** use the session above as written. If the kernel already started the plain session,
  choose **Kernel → Restart Kernel** first, because the jars load only when the first session starts.
- **`spark-submit` or the `pyspark` shell:** you can pass the jars on the command line instead of in the code:

```bash
spark-submit \
  --packages "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262" \
  jobs/your_job.py
```

To make every session in your lab folder S3-ready, including the plain one, see [Add The S3 Jars And LocalStack Settings To Spark](setup-mac-local-spark.md#add-the-s3-jars-and-localstack-settings-to-spark) (Way 3) in the setup guide.

## 3A. PySpark Mental Model: Constructs To Know By Heart

Section 2 maps SQL ideas to PySpark. This section is the muscle-memory version: the small set of constructs you should be
able to type **without looking anything up**. With these you can open almost any dataset, clean it, aggregate it, and
inspect the result.

Keep three rules in your head:

1. **DataFrame in, DataFrame out.** `withColumn`, `filter`, `groupBy(...).agg(...)`, `join`, and `select` each return a
   *new* DataFrame. Nothing is modified in place, so you either chain calls or reassign (`df = df.withColumn(...)`).
2. **`F.something(...)` describes a column; it does not compute anything.** `F.upper(F.col("name"))` is an expression
   that Spark evaluates later, row by row, inside the engine.
3. **Nothing runs until an action.** `show()`, `count()`, `collect()`, and `write` trigger execution. Everything before
   them only builds a plan.

The examples in this section use their own small DataFrames, so they run right after the section 3 setup.

### Imports: Pick One Style

```python
# Recommended: short aliases, no name clashes.
from pyspark.sql import SparkSession, Window, functions as F, types as T

# Also common in notebooks and tutorials:
# from pyspark.sql.functions import *
# from pyspark.sql.types import *
```

`from pyspark.sql.functions import *` lets you write `col("x")` instead of `F.col("x")`, but it **replaces Python
built-ins** such as `sum`, `max`, `min`, `round`, `abs`, and `filter` with Spark versions. After that import, plain Python
code such as `sum([1, 2, 3])` no longer does what you expect. The `F.` prefix avoids this and makes Spark functions easy
to spot, so this guide uses `F` and `T` everywhere.

### Sample Data For This Section

```python
# Make timestamp-to-date conversion deterministic for these examples.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# An explicit schema: column name, type, and whether NULL is allowed.
customers_schema = T.StructType([
    T.StructField("customer_id", T.IntegerType(), nullable=False),
    T.StructField("name", T.StringType()),
    T.StructField("email", T.StringType()),
])

customers = spark.createDataFrame(
    [
        (1, "asha", "asha@gmail.com"),
        (2, "Ben", "ben@yahoo.com"),
        (3, "cara", "cara@gmail.com"),
        (4, "Dev", None),
        (5, "eve", "eve@corp.com"),
    ],
    customers_schema,
)

# The same idea with a DDL-style schema string. T4 is duplicated on purpose,
# T5 has a NULL amount, and T6 has a NULL currency.
txns = spark.createDataFrame(
    [
        ("T1", "A1", 100.00, "USD", 1.00, "2026-01-01 03:30:00"),
        ("T2", "A1", -20.00, "USD", 1.00, "2026-01-02 15:00:00"),
        ("T3", "A1", 0.00, "USD", 1.00, "2026-01-03 10:00:00"),
        ("T4", "A2", 50.00, "EUR", 1.10, "2026-01-02 12:00:00"),
        ("T4", "A2", 50.00, "EUR", 1.10, "2026-01-02 12:00:00"),
        ("T5", "A2", None, "EUR", 1.10, "2026-01-03 09:00:00"),
        ("T6", "A3", 75.00, None, None, "2026-01-03 11:00:00"),
    ],
    "txn_id string, account string, amount double, currency string, "
    "fx_rate double, event_ts string",
).withColumn("event_ts", F.to_timestamp("event_ts"))  # string -> timestamp

customers.show()
customers.printSchema()
txns.printSchema()
```

`customers`:

| customer_id | name | email          |
| ----------- | ---- | -------------- |
| 1           | asha | asha@gmail.com |
| 2           | Ben  | ben@yahoo.com  |
| 3           | cara | cara@gmail.com |
| 4           | Dev  | NULL           |
| 5           | eve  | eve@corp.com   |

`txns`:

| txn_id | account | amount | currency | fx_rate | event_ts            |
| ------ | ------- | ------ | -------- | ------- | ------------------- |
| T1     | A1      | 100.0  | USD      | 1.0     | 2026-01-01 03:30:00 |
| T2     | A1      | -20.0  | USD      | 1.0     | 2026-01-02 15:00:00 |
| T3     | A1      | 0.0    | USD      | 1.0     | 2026-01-03 10:00:00 |
| T4     | A2      | 50.0   | EUR      | 1.1     | 2026-01-02 12:00:00 |
| T4     | A2      | 50.0   | EUR      | 1.1     | 2026-01-02 12:00:00 |
| T5     | A2      | NULL   | EUR      | 1.1     | 2026-01-03 09:00:00 |
| T6     | A3      | 75.0   | NULL     | NULL    | 2026-01-03 11:00:00 |

`printSchema()` is the first thing to run on any new data. It shows each column's type and whether it can be NULL.

### Construct 1: Add Or Replace A Column

```python
df = customers
df = df.withColumn("name", F.upper(F.col("name")))                # same name -> replaces the column
df = df.withColumn("domain", F.split(F.col("email"), "@")[1])     # new name -> adds a column
df.show()

customers_clean = df
```

| customer_id | name | email          | domain    |
| ----------- | ---- | -------------- | --------- |
| 1           | ASHA | asha@gmail.com | gmail.com |
| 2           | BEN  | ben@yahoo.com  | yahoo.com |
| 3           | CARA | cara@gmail.com | gmail.com |
| 4           | DEV  | NULL           | NULL      |
| 5           | EVE  | eve@corp.com   | corp.com  |

- `F.split(col, "@")` returns an array; `[1]` (same as `.getItem(1)`) takes the second element. Indexes start at 0.
- A NULL email gives a NULL domain. Spark functions pass NULL through instead of raising an error.
- Put one `df = df.withColumn(...)` per line, or chain them in one expression inside parentheses.

### Construct 2: Group And Count, Four Equivalent Ways

**a. Quick count.** `groupBy(...).count()` always names the result column `count`:

```python
customers_clean.groupBy("domain").count().orderBy("domain").show()
```

**b. Rename the `count` column:**

```python
(customers_clean
    .groupBy("domain")
    .count()
    .withColumnRenamed("count", "total_customers")
    .orderBy("domain")
    .show())
```

**c. `agg` + `alias` — the form to memorize**, because it scales to many aggregates (construct 4):

```python
by_domain = (customers_clean
    .groupBy("domain")
    .agg(F.count(F.col("customer_id")).alias("total_customers"))
    .orderBy(F.col("total_customers").desc(), F.col("domain").asc_nulls_last()))
by_domain.show()
```

**d. The same thing in SQL:**

```python
customers_clean.createOrReplaceTempView("customers_mm")

by_domain_sql = spark.sql("""
    SELECT domain, COUNT(customer_id) AS total_customers
    FROM customers_mm
    GROUP BY domain
    ORDER BY total_customers DESC, domain ASC NULLS LAST
""")
by_domain_sql.show()
```

Output of c and d:

| domain    | total_customers |
| --------- | --------------- |
| gmail.com | 2               |
| corp.com  | 1               |
| yahoo.com | 1               |
| NULL      | 1               |

- NULL is its own group in `groupBy`, just like `GROUP BY` in SQL.
- Without `orderBy`, row order is **not guaranteed**. Always sort before you compare outputs.
- `.sort(...)` and `.orderBy(...)` are the same method.
- `display(df)` is a Databricks notebook helper, not PySpark. Use `df.show()` everywhere else.

### Construct 3: A Cleaning Pipeline In One Chain

Wrap the chain in parentheses so each step can sit on its own line without `\` line continuations:

```python
out = (txns
    .filter(F.col("currency").isNotNull())                                   # WHERE currency IS NOT NULL
    .withColumn("amount_usd", F.round(F.col("amount") * F.col("fx_rate"), 2))
    .withColumn("bucket", F.when(F.col("amount").isNull(), "unknown")      # CASE WHEN ... END
                           .when(F.col("amount") < 0, "refund")
                           .when(F.col("amount") == 0, "zero")
                           .otherwise("charge"))
    .withColumn("event_date", F.to_date("event_ts"))                         # timestamp -> date (UTC here)
    .withColumn("ny_date", F.to_date(F.from_utc_timestamp("event_ts", "America/New_York")))
    .withColumnRenamed("account", "account_id")
    .select("txn_id", "account_id", "amount", "currency", "amount_usd",
            "bucket", "event_date", "ny_date"))

out.orderBy("txn_id").show()
```

| txn_id | account_id | amount | currency | amount_usd | bucket  | event_date | ny_date    |
| ------ | ---------- | ------ | -------- | ---------- | ------- | ---------- | ---------- |
| T1     | A1         | 100.0  | USD      | 100.0      | charge  | 2026-01-01 | 2025-12-31 |
| T2     | A1         | -20.0  | USD      | -20.0      | refund  | 2026-01-02 | 2026-01-02 |
| T3     | A1         | 0.0    | USD      | 0.0        | zero    | 2026-01-03 | 2026-01-03 |
| T4     | A2         | 50.0   | EUR      | 55.0       | charge  | 2026-01-02 | 2026-01-02 |
| T4     | A2         | 50.0   | EUR      | 55.0       | charge  | 2026-01-02 | 2026-01-02 |
| T5     | A2         | NULL   | EUR      | NULL       | unknown | 2026-01-03 | 2026-01-03 |

- T6 is gone because its currency is NULL.
- **Check NULL first in `F.when`.** `NULL < 0` is neither true nor false, so without the first branch T5 would fall
  through to `otherwise("charge")`.
- T1 happened at 03:30 UTC, which is still 31 December in New York. `from_utc_timestamp` treats `event_ts` as UTC and
  shifts it to the named time zone. `to_date` on a timestamp uses `spark.sql.session.timeZone`.
- `select` at the end fixes the column list and order of the output, like the `SELECT` list in SQL.

### Construct 4: Many Aggregates At Once

```python
agg = (out
    .groupBy("account_id", "currency")
    .agg(F.count("*").alias("n"),                         # all rows
         F.count("amount").alias("n_amount"),             # non-NULL amounts only
         F.sum("amount").alias("total"),                  # NULLs are skipped
         F.countDistinct("txn_id").alias("distinct_txns"),
         F.max("event_date").alias("last_date")))

agg.orderBy("account_id").show()
```

| account_id | currency | n | n_amount | total | distinct_txns | last_date  |
| ---------- | -------- | - | -------- | ----- | ------------- | ---------- |
| A1         | USD      | 3 | 3        | 80.0  | 3             | 2026-01-03 |
| A2         | EUR      | 3 | 2        | 100.0 | 2             | 2026-01-03 |

For A2, `n` = 3 counts every row, `n_amount` = 2 skips T5's NULL amount, and `distinct_txns` = 2 reveals the duplicate
T4. When keys can be NULL, compare `count("txn_id")` with `countDistinct("txn_id")` to detect repeated non-NULL keys
and compare `count("*")` with `count("txn_id")` to detect missing keys. The total of 100.0 also counts T4 twice.
Construct 6 removes the duplicate.

### Construct 5: Join

```python
accounts = spark.createDataFrame(
    [("A1", 1), ("A2", 2), ("A9", 3)],
    "account_id string, customer_id int",
)

# LEFT JOIN customers ON customer_id
accounts_with_customer = (accounts
    .join(customers_clean, on="customer_id", how="left")
    .select("account_id", "customer_id", "name", "domain"))
accounts_with_customer.orderBy("account_id").show()

# Accounts that have no transactions: a LEFT ANTI JOIN keeps left rows with no match.
accounts.join(agg, on="account_id", how="left_anti").show()
```

| account_id | customer_id | name | domain    |
| ---------- | ----------- | ---- | --------- |
| A1         | 1           | ASHA | gmail.com |
| A2         | 2           | BEN  | yahoo.com |
| A9         | 3           | CARA | gmail.com |

The anti join returns one row: `A9`, customer 3. Remember the join types: `inner` (default), `left`, `right`, `full`,
`left_semi` (rows with a match, like `WHERE EXISTS`), and `left_anti` (rows without a match, like `WHERE NOT EXISTS`).
`on="customer_id"` keeps one key column in the output; joining on an expression such as
`accounts.customer_id == customers_clean.customer_id` keeps both.

### Construct 6: Remove Duplicates And Keep The Latest Row Per Key

```python
deduped = out.dropDuplicates(["txn_id"])   # 6 rows -> 5 rows
deduped.count()

latest_first = Window.partitionBy("account_id").orderBy(
    F.col("event_date").desc(), F.col("txn_id").desc()   # txn_id breaks ties
)
latest_per_account = (deduped
    .withColumn("rn", F.row_number().over(latest_first))
    .filter(F.col("rn") == 1)
    .drop("rn"))

latest_per_account.select("account_id", "txn_id", "event_date").orderBy("account_id").show()
```

| account_id | txn_id | event_date |
| ---------- | ------ | ---------- |
| A1         | T3     | 2026-01-03 |
| A2         | T5     | 2026-01-03 |

`dropDuplicates([...])` keeps an arbitrary row for each key. Use the `row_number()` pattern when you must decide *which*
row survives. This is the most common window-function interview question.

### Construct 7: Running Total And Previous Row

```python
by_time = Window.partitionBy("account_id").orderBy("event_date", "txn_id")
running = by_time.rowsBetween(Window.unboundedPreceding, Window.currentRow)

(deduped
    .withColumn("prev_amount", F.lag("amount").over(by_time))
    .withColumn("running_total", F.sum(F.coalesce("amount", F.lit(0.0))).over(running))
    .select("account_id", "txn_id", "event_date", "amount", "prev_amount", "running_total")
    .orderBy("account_id", "event_date", "txn_id")
    .show())
```

| account_id | txn_id | event_date | amount | prev_amount | running_total |
| ---------- | ------ | ---------- | ------ | ----------- | ------------- |
| A1         | T1     | 2026-01-01 | 100.0  | NULL        | 100.0         |
| A1         | T2     | 2026-01-02 | -20.0  | 100.0       | 80.0          |
| A1         | T3     | 2026-01-03 | 0.0    | -20.0       | 80.0          |
| A2         | T4     | 2026-01-02 | 50.0   | NULL        | 50.0          |
| A2         | T5     | 2026-01-03 | NULL   | 50.0        | 50.0          |

`lag` reads the previous row in the window (`lead` reads the next). `rowsBetween(...)` makes the running total add one
row at a time even when two rows share the same `event_date`.

### Construct 8: Handle NULLs

```python
(txns
    .na.fill({"currency": "UNKNOWN", "amount": 0.0})          # per-column defaults
    .withColumn("fx_rate", F.coalesce("fx_rate", F.lit(1.0))) # first non-NULL value
    .select("txn_id", "amount", "currency", "fx_rate")
    .orderBy("txn_id")
    .show())
```

T5's amount becomes `0.0`, and T6 gets currency `UNKNOWN` and fx_rate `1.0`. Other useful forms:
`df.na.drop(subset=["txn_id"])` removes rows with a NULL key, and `F.col("x").isNull()` / `.isNotNull()` test for NULL.
Never write `F.col("x") == None`; like `= NULL` in SQL, it never matches.

### Construct 9: Filter Conditions

```python
# AND = &, OR = |, NOT = ~. Each condition needs its own parentheses.
deduped.filter((F.col("amount") > 0) & F.col("currency").isin("USD", "EUR")).show()   # T1, T4

customers_clean.filter(F.col("email").like("%@gmail.com")).show()                    # customers 1, 3

customers_clean.filter(~F.col("domain").isin("gmail.com") | F.col("domain").isNull()).show()  # 2, 4, 5
```

Python's `and`, `or`, and `not` do **not** work on Spark columns. Use `&`, `|`, `~`. Without parentheses,
`F.col("amount") > 0 & F.col("x")` is parsed as `F.col("amount") > (0 & F.col("x"))`. The last example adds an explicit
`isNull()` branch because `NOT (NULL IN (...))` is NULL, and `filter` drops NULL rows.

Other filters to know: `.between(10, 100)`, `.startswith("A")`, `.rlike("^T[0-9]+$")`, and `F.col("x").isin(list_var)`.
`filter` and `where` are the same method.

### Construct 10: Rows To Arrays And Back

```python
txn_lists = (deduped
    .groupBy("account_id")
    .agg(F.array_sort(F.collect_list("txn_id")).alias("txn_ids")))   # many rows -> one array
txn_lists.orderBy("account_id").show(truncate=False)

txn_lists.select("account_id", F.explode("txn_ids").alias("txn_id")).show()  # one array -> many rows
```

| account_id | txn_ids      |
| ---------- | ------------ |
| A1         | [T1, T2, T3] |
| A2         | [T4, T5]     |

`explode` turns this back into five `(account_id, txn_id)` rows. Use `collect_set` instead of `collect_list` to drop
duplicates. The order of `collect_list` is not guaranteed, so sort the array when order matters.

### Construct 11: Read And Write

```python
(out.write
    .mode("overwrite")                 # or "append"; the default "error" fails if the path exists
    .partitionBy("event_date")         # one sub-folder per date
    .parquet("data/output/mental_model_txns"))

txns_back = spark.read.parquet("data/output/mental_model_txns")
txns_back.printSchema()                # event_date comes back from the folder names, as the last column

csv_df = (spark.read
    .option("header", True)
    .option("inferSchema", True)       # convenient for exploring; use a schema in real jobs
    .csv("data/input/orders.csv"))     # created in section 4
```

Sections 5 and 17 cover reading and writing in detail.

### Memorize This Table

| I want to…                         | Write                                                                 |
| ---------------------------------- | --------------------------------------------------------------------- |
| See the columns and types          | `df.printSchema()`                                                    |
| Look at rows                       | `df.show(20, truncate=False)`                                         |
| Count rows                         | `df.count()`                                                          |
| Pick, rename, or compute columns   | `df.select("a", F.col("b").alias("c"), (F.col("x") * 2).alias("x2"))` |
| Add or replace a column            | `df.withColumn("c", expr)`                                            |
| Rename a column                    | `df.withColumnRenamed("old", "new")`                                  |
| Drop a column                      | `df.drop("c")`                                                        |
| Change a type                      | `F.col("amount").cast("decimal(12,2)")`                               |
| Add a constant                     | `F.lit("orders")`                                                     |
| Filter rows                        | `df.filter((cond1) & (cond2))`                                        |
| CASE WHEN                          | `F.when(cond, v).when(cond2, v2).otherwise(v3)`                       |
| String cleanup                     | `F.trim`, `F.upper`, `F.lower`, `F.regexp_replace`, `F.split`, `F.concat_ws` |
| Dates                              | `F.to_date`, `F.to_timestamp`, `F.date_format`, `F.datediff`, `F.current_date()` |
| Default for NULL                   | `F.coalesce(F.col("x"), F.lit(0))` or `df.na.fill({...})`             |
| GROUP BY                           | `df.groupBy("k").agg(F.count("*").alias("n"), F.sum("v").alias("total"))` |
| ORDER BY                           | `df.orderBy(F.col("n").desc(), "k")`                                  |
| DISTINCT / de-dupe                 | `df.distinct()` / `df.dropDuplicates(["key"])`                        |
| JOIN                               | `a.join(b, on="key", how="left")`                                     |
| UNION ALL                          | `df1.unionByName(df2)`                                                |
| Latest row per key                 | `F.row_number().over(Window.partitionBy("k").orderBy(F.col("ts").desc()))` |
| Running total                      | `F.sum("v").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow))` |
| Use SQL instead                    | `df.createOrReplaceTempView("t")` then `spark.sql("SELECT ...")`      |
| Read / write                       | `spark.read.parquet(path)` / `df.write.mode("overwrite").parquet(path)` |

### Common Slips

- Two statements on one line, such as `df = df.withColumn(...) df = df.withColumn(...)`, is a Python syntax error.
- Copying code from documents can bring curly quotes (`”`) instead of straight quotes (`"`). Python rejects them.
- `groupBy(...)` alone does nothing useful; follow it with `.count()` or `.agg(...)`.
- `withColumn` with an existing name replaces that column silently.
- `count("*")` counts rows; `count("col")` skips NULLs; `countDistinct("col")` counts unique non-NULL values.
- Results come back in no fixed order unless you call `orderBy`.
- Calling `withColumn` in a long Python loop (hundreds of columns) makes a very large plan. Build a list of
  expressions and use one `select(...)` instead.

## 4. Create Sample Data

You can practice in two ways:

- Create DataFrames directly in code.
- Create small files under `data/input/` and read them like a real ETL job.

For interview and job practice, file-based examples are more realistic because most data engineering work starts by
reading files, tables, or streams.

If you ran `check_setup.py` from [Before You Start: Prerequisites](#before-you-start-prerequisites), these files
already exist. Otherwise, create them from the lab folder:

```bash
mkdir -p data/input data/output

cat > data/input/orders.csv <<'EOF'
order_id,customer_id,order_date,status,category,amount
1,C001,2026-01-01,COMPLETE,books,35.50
2,C002,2026-01-01,COMPLETE,electronics,299.99
3,C001,2026-01-02,CANCELLED,books,15.00
4,C003,2026-01-02,COMPLETE,grocery,42.25
5,C002,2026-01-03,COMPLETE,electronics,99.99
6,C004,2026-01-03,RETURNED,grocery,18.75
EOF

cat > data/input/customers.json <<'EOF'
{"customer_id":"C001","customer_name":"Asha","state":"CA","segment":"retail"}
{"customer_id":"C002","customer_name":"Ben","state":"NY","segment":"business"}
{"customer_id":"C003","customer_name":"Cara","state":"TX","segment":"retail"}
{"customer_id":"C004","customer_name":"Dev","state":"WA","segment":"retail"}
EOF
```

Or create small DataFrames directly in code:

```python
orders = spark.createDataFrame(
    [
        (1, "C001", "2026-01-01", "COMPLETE", "books", 35.50),
        (2, "C002", "2026-01-01", "COMPLETE", "electronics", 299.99),
        (3, "C001", "2026-01-02", "CANCELLED", "books", 15.00),
        (4, "C003", "2026-01-02", "COMPLETE", "grocery", 42.25),
        (5, "C002", "2026-01-03", "COMPLETE", "electronics", 99.99),
        (6, "C004", "2026-01-03", "RETURNED", "grocery", 18.75),
    ],
    ["order_id", "customer_id", "order_date", "status", "category", "amount"],
)

customers = spark.createDataFrame(
    [
        ("C001", "Asha", "CA", "retail"),
        ("C002", "Ben", "NY", "business"),
        ("C003", "Cara", "TX", "retail"),
        ("C004", "Dev", "WA", "retail"),
    ],
    ["customer_id", "customer_name", "state", "segment"],
)
```

Register as SQL views:

```python
orders.createOrReplaceTempView("orders")
customers.createOrReplaceTempView("customers")
```

SQL equivalent:

```python
spark.sql("""
select category, count(*) as order_count, sum(amount) as total_amount
from orders
group by category
""").show()
```

### What The Sample DataFrames Look Like

`createDataFrame` turns the Python tuples into rows. The list of names becomes the column headers.

Before (the Python list of tuples above) and after `orders = spark.createDataFrame(...)`:


| order_id | customer_id | order_date | status    | category    | amount |
| -------- | ----------- | ---------- | --------- | ----------- | ------ |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   |
| 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99 |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75  |

After `customers = spark.createDataFrame(...)`:


| customer_id | customer_name | state | segment  |
| ----------- | ------------- | ----- | -------- |
| C001        | Asha          | CA    | retail   |
| C002        | Ben           | NY    | business |
| C003        | Cara          | TX    | retail   |
| C004        | Dev           | WA    | retail   |

**SQL view example.** The `spark.sql(...)` query groups `orders` by `category`:


| category    | order_count | total_amount |
| ----------- | ----------- | ------------ |
| books       | 2           | 50.5         |
| electronics | 2           | 399.98       |
| grocery     | 2           | 61.0         |

Each category row sums only that category's orders. The view is temporary, so it disappears when the Spark session ends.

### When to Use Spark SQL vs PySpark DataFrame Functions

**Choose the style your team can most easily read, write, and review. If you already know SQL, start with Spark SQL for relational business logic.** Window functions, CASE WHEN, joins, and aggregations often read naturally as SQL. Use DataFrame functions where Python makes the pipeline simpler, especially for reusable rules, dynamic column lists, and file input/output. Both styles support these transformations.

Both interfaces use Spark's structured query engine and optimizer. Equivalent built-in expressions can produce the same execution plan; neither interface is automatically faster. `spark.sql(...)` returns a DataFrame, so you can freely combine them. See the [Spark SQL and DataFrame guide](https://spark.apache.org/docs/3.5.6/sql-programming-guide.html).


| Decision factor        | Spark SQL is a good fit when…                                                         | DataFrame functions are a good fit when…                                            |
| ---------------------- | -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| Familiarity with SQL   | You or the reviewers already think in SELECT, CASE, JOIN, GROUP BY, and window clauses | The team is more comfortable with Python expressions and method chains               |
| Readability            | A query or a few named CTEs show the business logic clearly                            | Named DataFrames and small helper functions make each step easier to follow          |
| Ease of use            | You can express the transformation directly without generating SQL dynamically         | You need read/write options, schema handling, or columns selected from configuration |
| Reuse                  | Shared SQL queries or views fit the team's workflow                                    | The same validation/cleanup rule must be applied across many columns or datasets     |
| Review and maintenance | Analysts and SQL developers will own the rules                                         | Python developers will maintain a reusable ingestion framework                       |
| Existing project style | The surrounding transformations are already clear SQL                                  | The surrounding code is already a clear DataFrame pipeline                           |

**A practical starting point for SQL users:** read files with the DataFrame API, register a temporary view, express business rules in SQL, then use the returned DataFrame to validate or write the result. Use `F.expr` or `selectExpr` for a short SQL expression inside a DataFrame pipeline.

Choose locally within a job: a window calculation can stay in SQL while a configurable validation step uses DataFrame functions. Avoid switching styles for every small expression, and split long SQL queries or long method chains into named steps. The shortest code is not always the easiest to maintain.

**Example: the same CASE WHEN and window in both styles.** Run sections 3–4 first, including the sample `orders` DataFrame. These examples label orders of at least 100 as HIGH and number orders newest-first for each customer.

Spark SQL:

```python
orders.createOrReplaceTempView("orders_sql_demo")

ranked_sql = spark.sql("""
SELECT
    order_id,
    customer_id,
    amount,
    CASE WHEN amount >= 100 THEN 'HIGH' ELSE 'STANDARD' END AS amount_band,
    ROW_NUMBER() OVER (
        PARTITION BY customer_id
        ORDER BY to_date(order_date) DESC NULLS LAST, order_id DESC
    ) AS rn
FROM orders_sql_demo
""")
```

PySpark DataFrame functions:

```python
from pyspark.sql import Window
from pyspark.sql import functions as F

latest_first = Window.partitionBy("customer_id").orderBy(
    F.to_date("order_date").desc_nulls_last(), F.col("order_id").desc()
)
ranked_df = (
    orders
    .withColumn("amount_band",
                F.when(F.col("amount") >= 100, F.lit("HIGH"))
                 .otherwise(F.lit("STANDARD")))
    .withColumn("rn", F.row_number().over(latest_first))
    .select("order_id", "customer_id", "amount", "amount_band", "rn")
)
```

Both keep all six sample rows. Only order 2 has the HIGH band. The secondary ordering by `order_id` breaks same-date ties in this sample; real pipelines need an agreed source version and a unique tie-breaker.

**Combine the styles:** apply DataFrame operations to the SQL result:

```python
latest_orders = ranked_sql.filter(F.col("rn") == 1)
latest_orders.orderBy("customer_id").show()
```

Expected latest orders: C001 → 3, C002 → 5, C003 → 4, C004 → 6. This selects the latest order of any status, including CANCELLED or RETURNED. Filtering to COMPLETE before ranking would answer a different business question.

For a single SQL expression, use `F.expr` directly:

```python
orders.select(
    "order_id",
    F.expr("CASE WHEN amount >= 100 THEN 'HIGH' ELSE 'STANDARD' END")
     .alias("amount_band"),
).show()
```

Useful habits:

- Prefer built-in Spark expressions (`F.when`, `F.sum`, `F.to_date`, SQL functions) before writing a Python UDF. A Python helper that builds a Column expression still uses native Spark operations; it is not a row-by-row Python UDF.
- Specify tie-breakers and the intended window frame. A running total over rows may need `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, or `.rowsBetween(...)`, to avoid peer-group behavior.
- Make null/default handling explicit. In the CASE example, a null amount takes the ELSE branch; add a separate missing-value rule if that is not intended.
- A temporary view belongs to its Spark session; creating one does not copy, persist, or register the data in Glue.
- Use `ranked_sql.explain("formatted")` and `ranked_df.explain("formatted")` when comparing execution plans. Syntax alone does not remove shuffle, sorting, or skew costs.

#### UDF: custom Python logic and its cost

A **user-defined function (UDF)** lets you apply custom logic that built-in Spark expressions cannot conveniently express. A regular scalar Python UDF, created with `F.udf`, evaluates Python logic for each input row processed by that expression. It can add substantial overhead on large datasets.

1. **Row-wise logic and data transfer:** Spark moves input values from an executor's JVM to a separate Python worker process and returns the results. Serialization, inter-process transfer, and Python function calls add cost. Transfers can be batched; this does not imply one JVM-to-Python round trip per row.
2. **Python runtime requirement:** Executors are JVM processes. The machines/containers running Python UDF tasks must also have a compatible Python interpreter and the UDF's dependencies available. Spark launches Python workers as needed and normally reuses them (`spark.python.worker.reuse=true`); it does not launch an interpreter for every row. Installing dependencies only on the submitting laptop is insufficient for remote executors.
3. **Optimization limits:** Spark still schedules and manages the computation, but its SQL optimizer generally cannot inspect arbitrary Python logic as it can built-in expressions. The Python boundary and reduced optimization opportunities can make a UDF slower than an equivalent native expression. Writing the call inside SQL does not remove that Python cost.

**Prefer built-in functions first:** use `F.when` for conditional logic, `F.upper`/`F.trim` for text, and native date, array, or aggregation functions where possible. A Python helper that returns these Column expressions is not a Python UDF and does not run that helper once per row.

Use a Python UDF when necessary custom logic or a Python library cannot reasonably be expressed with built-ins. Handle nulls, specify the return type, and benchmark representative data. Spark may retry or reevaluate work, so do not rely on a UDF being called exactly once or use it for per-row external writes.

**Simple example: uppercase a name using a Python UDF.** This demonstrates how a UDF works; for this task, the built-in Spark function below is the preferred choice.

Run in an existing `spark` session:

```python
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def uppercase_name(name):
    if name is None:
        return None
    return name.upper()  # Python str.upper()


uppercase_name_udf = F.udf(uppercase_name, StringType(), useArrow=False)

name_samples = spark.createDataFrame([
    (1, "Asha"),
    (2, "ben"),
    (3, None),
], "customer_id long, customer_name string")

uppercased = name_samples.withColumn(
    "name_upper_udf", uppercase_name_udf(F.col("customer_name"))
)
uppercased.orderBy("customer_id").show()
```

| customer_id | customer_name | name_upper_udf |
|---|---|---|
| 1 | Asha | ASHA |
| 2 | ben | BEN |
| 3 | NULL | NULL |

`uppercase_name` is a normal Python function. `F.udf` wraps it as a Spark Column expression with a string return type. `withColumn` applies it to the name column; `show()` triggers execution. The null check prevents calling `.upper()` on `None`.

**Preferred alternative: `pyspark.sql.functions.upper`.** Because `F` aliases `pyspark.sql.functions`, use `F.upper` directly:

```python
uppercased_builtin = name_samples.withColumn(
    "name_upper", F.upper(F.col("customer_name"))
)
uppercased_builtin.orderBy("customer_id").show()
```

This produces the same uppercase values for the sample and handles nulls automatically. **`F.upper` is generally faster and can be much faster on large datasets** because it uses Spark's native expression engine without Python UDF serialization, data transfer, or per-row Python calls. Use this UDF only to learn the mechanism; use the built-in for ordinary uppercase conversion.

Pandas UDFs process batches using Arrow and can reduce overhead for suitable vectorized logic. Arrow-optimized scalar UDFs improve data transfer but still apply scalar Python logic; neither option automatically makes arbitrary Python code as efficient as a built-in expression.

References: [Python UDF API](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.functions.udf.html), [Python worker configuration](https://spark.apache.org/docs/3.5.6/configuration.html#runtime-environment), and [Arrow/Pandas UDFs](https://spark.apache.org/docs/3.5.6/api/python/user_guide/sql/arrow_pandas.html).

#### What does `F` mean?

```python
from pyspark.sql import functions as F
```

`F` is a conventional alias for the **`pyspark.sql.functions` module**. The import above is equivalent to `import pyspark.sql.functions as F`. It lets you write `F.col`, `F.when`, and `F.sum` without importing each function separately. `F` is not a DataFrame or a Spark session.


| Expression                              | Kind                                            | Meaning                                          |
| --------------------------------------- | ----------------------------------------------- | ------------------------------------------------ |
| `F.col("amount")`                       | Built-in function returning a Column expression | Reference the amount column                      |
| `F.lit("UNKNOWN")`                      | Built-in function returning a Column expression | Create a constant value                          |
| `F.upper("status")`                     | Built-in function returning a Column expression | Uppercase values from the status column          |
| `orders.withColumn(...)`                | DataFrame method                                | Return a DataFrame with an added/replaced column |
| `F.col("amount").cast("decimal(12,2)")` | Column method                                   | Convert the column expression to another type    |
| `orders.show()`                         | DataFrame action                                | Execute the plan and display rows                |

The DataFrame method controls the operation; the `F.*` expression describes a calculation inside it. For example, `orders.withColumn("source", F.lit("orders"))` adds the constant string `orders`; `F.col("orders")` would instead reference a column named `orders`.

#### More DataFrame examples and when to use them

Run these after the sample `orders` and `customers` DataFrames in section 4. They complement the SQL/window examples above.

**1. Standardize several source fields before applying business rules.** Use DataFrame functions for ingestion cleanup and type conversion:

```python
prepared_orders = (
    orders
    .withColumn("status", F.coalesce(F.upper(F.trim("status")), F.lit("UNKNOWN")))
    .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
    .withColumn("amount", F.col("amount").cast("decimal(12,2)"))
    .withColumn("source_system", F.lit("orders_feed"))
)
prepared_orders.select("order_id", "status", "order_date", "amount", "source_system").show()
```

This preserves six rows, converts the dates and amounts, and adds `source_system`. The fallback handles null statuses; empty strings need a separate rule. This sample assumes valid dates/numbers. Real ingestion should classify parse failures explicitly rather than silently accepting nulls or relying on a particular ANSI setting.

**2. Build reusable data-quality expressions.** Use Python helpers when the same rule applies to multiple columns or datasets:

```python
def has_required_value(column_name):
    value = F.col(column_name)
    return value.isNotNull() & (F.length(F.trim(value.cast("string"))) > 0)

checked_orders = orders.withColumn(
    "keys_present",
    has_required_value("order_id") & has_required_value("customer_id"),
)
accepted_orders = checked_orders.filter(F.col("keys_present"))
rejected_orders = checked_orders.filter(~F.col("keys_present"))
```

All six sample rows have both keys, so accepted = 6 and rejected = 0. The helper also rejects blank/whitespace values. It builds a native Spark Column expression; it does not execute a Python function once per row. This checks key presence, not uniqueness or whether the customer exists.

**3. Select columns from configuration.** Use DataFrame methods when the column list changes by dataset:

```python
selected_columns = ["order_id", "customer_id", "amount"]  # for example, from validated config
selected_orders = prepared_orders.select(*selected_columns).withColumn(
    "dataset", F.lit("orders")
)
selected_orders.show()
```

`*selected_columns` expands the Python list into select arguments. This is useful for reusable ingestion jobs and avoids constructing SQL strings for each column list. Validate that configured columns exist before running the transformation.

**4. Chain a join, filter, and aggregation in one Python pipeline.** Use this when it fits naturally with existing DataFrame-based code:

```python
state_totals = (
    prepared_orders
    .join(customers.select("customer_id", "state"), on="customer_id", how="left")
    .filter(F.col("status") == "COMPLETE")
    .groupBy("state")
    .agg(
        F.count("*").alias("order_count"),
        F.sum("amount").alias("total_amount"),
    )
)
state_totals.orderBy("state").show()
```

Expected results:


| state | order_count | total_amount |
| ----- | ----------- | ------------ |
| CA    | 1           | 35.50        |
| NY    | 2           | 399.98       |
| TX    | 1           | 42.25        |

The customer lookup must have one row per `customer_id` for these totals; duplicate lookup keys can multiply orders. Unmatched customers remain in the left join and produce a null state group if their orders pass the filter. The same logic can be written in SQL—use whichever is easier for your team to maintain.

## 5. Read Files

Read CSV:

```python
orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/input/orders.csv")
)
```

Production habit: define schema instead of using `inferSchema`.

```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

orders_schema = StructType([
    StructField("order_id", IntegerType(), False),
    StructField("customer_id", StringType(), False),
    StructField("order_date", StringType(), True),
    StructField("status", StringType(), True),
    StructField("category", StringType(), True),
    StructField("amount", DoubleType(), True),
])

orders = spark.read.option("header", True).schema(orders_schema).csv("data/input/orders.csv")
```

Read JSON:

```python
customers = spark.read.json("data/input/customers.json")
```

Read Parquet:

```python
orders_parquet = spark.read.parquet("data/output/orders_parquet")
```

Read from LocalStack S3:

```python
orders = spark.read.option("header", True).schema(orders_schema).csv(
    "s3a://de-lab/raw/orders/orders.csv"
)
```

### Read Files: Before And After

**Read CSV with `inferSchema`.** Before, the file on disk is plain text:

```text
order_id,customer_id,order_date,status,category,amount
1,C001,2026-01-01,COMPLETE,books,35.50
2,C002,2026-01-01,COMPLETE,electronics,299.99
...
```

After, `orders` is a DataFrame. Spark scanned the file to guess the types, so `order_date` became `date` and `order_id` became `integer`:


| order_id | customer_id | order_date | status    | category    | amount |
| -------- | ----------- | ---------- | --------- | ----------- | ------ |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   |
| 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99 |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75  |

**Read CSV with an explicit schema.** The same file is read with `orders_schema`. The table values match the table above, but `order_date` is now a `string` because the schema says so. Spark did not guess the types. Section 7 converts `order_date` to a date.

**Read JSON.** Before, `customers.json` has one JSON object per line:

```json
{"customer_id":"C001","customer_name":"Asha","state":"CA","segment":"retail"}
```

After, `customers` is a DataFrame with one row per object. In this run the columns came out alphabetically (`segment` before `state`), not in the order they appear in the file. Use `select(...)` when you need a fixed column order.


| customer_id | customer_name | segment  | state |
| ----------- | ------------- | -------- | ----- |
| C001        | Asha          | retail   | CA    |
| C002        | Ben           | business | NY    |
| C003        | Cara          | retail   | TX    |
| C004        | Dev           | retail   | WA    |

**Read Parquet and read from LocalStack S3** need files that the sample run did not create, so no output is shown for them. Parquet keeps its schema in the file, so no `inferSchema` is needed.

## 6. Inspect Data

```python
orders.show()
orders.show(truncate=False)
orders.printSchema()
orders.columns
orders.dtypes
orders.count()
orders.limit(5).show()
orders.describe("amount").show()
```

Use `explain` when learning performance:

```python
orders.where("amount > 100").explain()
```

### Inspect Data: Before And After

These calls read a DataFrame and print information about it. They do not change it. The input is the `orders` table from section 4.

- **`orders.show()` and `orders.show(truncate=False)`** print the rows as a table. By default, `show()` shortens any cell longer than 20 characters and ends it with `...`. `truncate=False` shows long values in full and widens the table to fit.

  Example with a long text column. The DataFrame has two rows:

  ```python
  notes = spark.createDataFrame(
      [(1, "Spark makes large-scale data processing easy"), (2, "short")],
      "order_id int, note string",
  )

  notes.show()
  notes.show(truncate=False)
  ```

  `notes.show()` prints:

  ```text
  +--------+--------------------+
  |order_id|                note|
  +--------+--------------------+
  |       1|Spark makes large...|
  |       2|               short|
  +--------+--------------------+
  ```

  `notes.show(truncate=False)` prints:

  ```text
  +--------+--------------------------------------------+
  |order_id|note                                        |
  +--------+--------------------------------------------+
  |1       |Spark makes large-scale data processing easy|
  |2       |short                                       |
  +--------+--------------------------------------------+
  ```

  The `orders` table in this guide has only short values, so both calls print the same output for it.
- **`orders.printSchema()`** prints the column names and types:

  ```text
  root
   |-- order_id: long
   |-- customer_id: string
   |-- order_date: string
   |-- status: string
   |-- category: string
   |-- amount: double
  ```
- **`orders.columns`** returns the names as a list: `['order_id', 'customer_id', 'order_date', 'status', 'category', 'amount']`.
- **`orders.dtypes`** returns each name with its type: `[('order_id', 'bigint'), ('customer_id', 'string'), ..., ('amount', 'double')]`. Python integers become `bigint`, so the type differs from the CSV read above.
- **`orders.count()`** returns `6`, the number of rows.
- **`orders.limit(5).show()`** prints only the first five rows:


  | order_id | customer_id | order_date | status    | category    | amount |
  | -------- | ----------- | ---------- | --------- | ----------- | ------ |
  | 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   |
  | 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99 |
  | 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   |
  | 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  |
  | 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  |
- **`orders.describe("amount").show()`** computes summary statistics for one column:


  | summary | amount             |
  | ------- | ------------------ |
  | count   | 6                  |
  | mean    | 85.24666666666667  |
  | stddev  | 109.55538337601976 |
  | min     | 15.0               |
  | max     | 299.99             |

**`orders.where("amount > 100").explain()`** prints the query plan instead of rows. It is not captured in the sample output.

## 7. Select, Rename, Cast, And Derive Columns

```python
clean_orders = (
    orders
    .select("order_id", "customer_id", "order_date", "status", "category", "amount")
    .withColumnRenamed("amount", "order_amount")
    .withColumn("order_amount", F.col("order_amount").cast("double"))
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("order_year", F.year("order_date"))
    .withColumn("load_ts", F.current_timestamp())
)
```

SQL equivalent:

```sql
select
  order_id,
  customer_id,
  cast(order_date as date) as order_date,
  year(cast(order_date as date)) as order_year,
  cast(amount as double) as order_amount,
  current_timestamp as load_ts
from orders
```

### Select, Rename, Cast, And Derive: Before And After

Before, `orders` is the table from section 4. The `amount` column is a `double`, and `order_date` is a `string`.

After the chain, the output has these columns: `order_id`, `customer_id`, `order_date` (now a `date`), `status`, `category`, `order_amount` (renamed from `amount`), and `order_year` (added).


| order_id | customer_id | order_date | status    | category    | order_amount | order_year |
| -------- | ----------- | ---------- | --------- | ----------- | ------------ | ---------- |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5         | 2026       |
| 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99       | 2026       |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0         | 2026       |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25        | 2026       |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99        | 2026       |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75        | 2026       |

- `withColumnRenamed` changes the name only. The values are unchanged.
- `cast("double")` changes the type. Here `amount` was already a `double`, so the values do not change.
- `to_date` turns the `"2026-01-01"` text into a date.
- `year` reads the year out of the date.
- The SQL equivalent gives the same result.

The doc code also adds `load_ts` with `current_timestamp()`. It is left out of the table above because its value changes on every run.

### Parse Timestamps And Money From Raw Strings

When a feed can contain invalid values, retain the raw fields alongside the parsed columns. That gives you enough information to separate a missing value from a failed conversion. Use a fixed-precision decimal for money.

```python
raw_orders = spark.createDataFrame(
    [
        (1, "35.50", "2026-01-01 09:15:00"),
        (2, "invalid", "2026-01-01 10:00:00"),
        (3, "8.00", "not-a-timestamp"),
        (4, None, "2026-01-01 11:00:00"),
    ],
    "order_id int, amount_raw string, ordered_at_raw string",
)

parsed_orders = (
    raw_orders
    .withColumn("amount", F.expr("try_cast(amount_raw AS DECIMAL(12, 2))"))
    .withColumn(
        "ordered_at",
        F.try_to_timestamp("ordered_at_raw", F.lit("yyyy-MM-dd HH:mm:ss")),
    )
    .withColumn(
        "reject_reason",
        F.when(F.col("amount_raw").isNull(), "missing amount")
         .when(F.col("amount").isNull(), "invalid amount")
         .when(F.col("ordered_at_raw").isNull(), "missing timestamp")
         .when(F.col("ordered_at").isNull(), "invalid timestamp"),
    )
)

accepted_orders = parsed_orders.where(F.col("reject_reason").isNull())
rejected_orders = parsed_orders.where(F.col("reject_reason").isNotNull())
rejected_orders.select("order_id", "reject_reason").orderBy("order_id").show()
```

Order 1 passes. Orders 2, 3, and 4 are rejected for invalid amount, invalid timestamp, and missing amount respectively. These conversions return NULL for the bad strings even when ANSI mode is enabled. The SQL expression form of `try_cast` works with the PySpark 3.5 lab. For production timestamps without an offset, establish the source time zone before converting or comparing instants. [Spark 3.5 timestamp parsing](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.functions.try_to_timestamp.html) · [Databricks try_cast](https://docs.databricks.com/aws/en/sql/language-manual/functions/try_cast).

## 8. Filter Rows

```python
complete_orders = orders.where(F.col("status") == "COMPLETE")
large_orders = orders.where(F.col("amount") >= 100)
books_or_grocery = orders.where(F.col("category").isin("books", "grocery"))
not_cancelled = orders.where(~(F.col("status") == "CANCELLED"))
```

String SQL style also works:

```python
orders.where("status = 'COMPLETE' and amount >= 25").show()
```

### Filter Rows: Before And After

The input is the `orders` table from section 4 (6 rows). Each filter keeps only the rows where its condition is true.

**`orders.where(F.col("status") == "COMPLETE")`** keeps 4 rows (orders 1, 2, 4, 5):


| order_id | customer_id | order_date | status   | category    | amount |
| -------- | ----------- | ---------- | -------- | ----------- | ------ |
| 1        | C001        | 2026-01-01 | COMPLETE | books       | 35.5   |
| 2        | C002        | 2026-01-01 | COMPLETE | electronics | 299.99 |
| 4        | C003        | 2026-01-02 | COMPLETE | grocery     | 42.25  |
| 5        | C002        | 2026-01-03 | COMPLETE | electronics | 99.99  |

**`orders.where(F.col("amount") >= 100)`** keeps 1 row (order 2):


| order_id | customer_id | order_date | status   | category    | amount |
| -------- | ----------- | ---------- | -------- | ----------- | ------ |
| 2        | C002        | 2026-01-01 | COMPLETE | electronics | 299.99 |

**`orders.where(F.col("category").isin("books", "grocery"))`** keeps 4 rows (orders 1, 3, 4, 6):


| order_id | customer_id | order_date | status    | category | amount |
| -------- | ----------- | ---------- | --------- | -------- | ------ |
| 1        | C001        | 2026-01-01 | COMPLETE  | books    | 35.5   |
| 3        | C001        | 2026-01-02 | CANCELLED | books    | 15.0   |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery  | 42.25  |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery  | 18.75  |

**`orders.where(~(F.col("status") == "CANCELLED"))`** removes the one cancelled order and keeps 5 rows (orders 1, 2, 4, 5, 6).

**`orders.where("status = 'COMPLETE' and amount >= 25")`** uses SQL text and keeps 4 rows (orders 1, 2, 4, 5):


| order_id | customer_id | order_date | status   | category    | amount |
| -------- | ----------- | ---------- | -------- | ----------- | ------ |
| 1        | C001        | 2026-01-01 | COMPLETE | books       | 35.5   |
| 2        | C002        | 2026-01-01 | COMPLETE | electronics | 299.99 |
| 4        | C003        | 2026-01-02 | COMPLETE | grocery     | 42.25  |
| 5        | C002        | 2026-01-03 | COMPLETE | electronics | 99.99  |

A filter never changes column values. It only removes rows. Each filter returns a new DataFrame, so `orders` itself is unchanged.

## 9. CASE WHEN Logic

```python
classified = orders.withColumn(
    "amount_bucket",
    F.when(F.col("amount") >= 100, "high")
    .when(F.col("amount") >= 25, "medium")
    .otherwise("low"),
)
```

SQL equivalent:

```sql
case
  when amount >= 100 then 'high'
  when amount >= 25 then 'medium'
  else 'low'
end as amount_bucket
```

### CASE WHEN: Before And After

The input is the `orders` table from section 4. The `when` conditions are checked in order, and the first one that is true wins.


| order_id | customer_id | order_date | status    | category    | amount | amount_bucket |
| -------- | ----------- | ---------- | --------- | ----------- | ------ | ------------- |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   | medium        |
| 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99 | high          |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   | low           |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  | medium        |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  | medium        |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75  | low           |

`amount_bucket` is the only new column. Order 1 gets `medium` because 35.5 is at least 25 but under 100. Order 3 gets `low` because 15.0 is under 25. Put the most specific conditions first, because `>= 25` would also match everything at or above 100.

## 10. Handle Nulls

Each example below starts from the same `orders` DataFrame:


| order_id | customer_id | status   | amount | category |
| -------- | ----------- | -------- | ------ | -------- |
| 1        | 101         | COMPLETE | 25.0   | books    |
| 2        | NULL        | COMPLETE | 40.0   | toys     |
| 3        | 103         | NULL     | NULL   | books    |
| 4        | 104         | PENDING  | 0.0    | NULL     |

### `orders.na.drop()`

Removes every row that has a null in **any** column.

```python
orders.na.drop()
```

After:


| order_id | customer_id | status   | amount | category |
| -------- | ----------- | -------- | ------ | -------- |
| 1        | 101         | COMPLETE | 25.0   | books    |

Rows 2, 3, and 4 are removed because each has at least one null.

### `orders.na.drop(subset=["customer_id", "order_id"])`

Removes a row only when one of the listed columns is null. Nulls in other columns are ignored.

```python
orders.na.drop(subset=["customer_id", "order_id"])
```

After:


| order_id | customer_id | status   | amount | category |
| -------- | ----------- | -------- | ------ | -------- |
| 1        | 101         | COMPLETE | 25.0   | books    |
| 3        | 103         | NULL     | NULL   | books    |
| 4        | 104         | PENDING  | 0.0    | NULL     |

Row 2 is removed because its `customer_id` is null. Rows 3 and 4 stay even though they have other nulls.

### `orders.na.fill({"status": "UNKNOWN", "amount": 0.0})`

Replaces nulls only in the listed columns. Other columns keep their nulls.

```python
orders.na.fill({"status": "UNKNOWN", "amount": 0.0})
```

After:


| order_id | customer_id | status   | amount | category |
| -------- | ----------- | -------- | ------ | -------- |
| 1        | 101         | COMPLETE | 25.0   | books    |
| 2        | NULL        | COMPLETE | 40.0   | toys     |
| 3        | 103         | UNKNOWN  | 0.0    | books    |
| 4        | 104         | PENDING  | 0.0    | NULL     |

Row 3's null `status` becomes `UNKNOWN`, and its null `amount` becomes `0.0`. `customer_id` and `category` stay null because they were not listed.

### `F.coalesce(F.col("amount"), F.lit(0.0))`

Returns the first non-null value from its arguments. Here it replaces a null `amount` with `0.0`. It produces a column expression, so assign the result back with `withColumn`.

```python
df = orders.withColumn("amount", F.coalesce(F.col("amount"), F.lit(0.0)))
```

After:


| order_id | customer_id | status   | amount | category |
| -------- | ----------- | -------- | ------ | -------- |
| 1        | 101         | COMPLETE | 25.0   | books    |
| 2        | NULL        | COMPLETE | 40.0   | toys     |
| 3        | 103         | NULL     | 0.0    | books    |
| 4        | 104         | PENDING  | 0.0    | NULL     |

Only the `amount` column changes. Row 3 now looks like a real $0.00 order, so sums and averages will count it.

### `F.col("customer_id").isNotNull()`

Adds a `true` or `false` column and keeps every row. Use it to flag rows, then filter on the flag if needed.

```python
df = orders.withColumn("has_customer", F.col("customer_id").isNotNull())
```

After:


| order_id | customer_id | status   | amount | category | has_customer |
| -------- | ----------- | -------- | ------ | -------- | ------------ |
| 1        | 101         | COMPLETE | 25.0   | books    | true         |
| 2        | NULL        | COMPLETE | 40.0   | toys     | false        |
| 3        | 103         | NULL     | NULL   | books    | true         |
| 4        | 104         | PENDING  | 0.0    | NULL     | true         |

## 11. Aggregations

```python
category_summary = (
    orders
    .groupBy("category")
    .agg(
        F.count("*").alias("order_count"),
        F.countDistinct("customer_id").alias("customer_count"),
        F.round(F.sum("amount"), 2).alias("total_amount"),
        F.round(F.avg("amount"), 2).alias("avg_amount"),
        F.min("amount").alias("min_amount"),
        F.max("amount").alias("max_amount"),
    )
    .orderBy("category")
)
```

Multiple grouping columns:

```python
orders.groupBy("status", "category").agg(F.sum("amount").alias("total_amount")).show()
```

### Monthly Metrics With Conditional And Approximate Aggregates

```python
monthly_kpis = (
    orders
    .withColumn("order_month", F.trunc(F.to_date("order_date"), "month"))
    .groupBy("order_month")
    .agg(
        F.count("*").alias("orders"),
        F.count_if(F.col("status") == "COMPLETE").alias("completed_orders"),
        F.count_distinct("customer_id").alias("customers"),
        F.percentile_approx("amount", 0.90, 10_000).alias("p90_order_amount"),
    )
    .orderBy("order_month")
)
monthly_kpis.show()
```

January has six orders, four complete orders, and four distinct customers. `count_if` counts true conditions. The p90 here uses amounts across all six orders. To measure p90 for completed orders, filter before grouping or condition the amount passed to the percentile. Use `approx_count_distinct` when an estimated customer count is acceptable at scale. [Spark 3.5 aggregate functions](https://spark.apache.org/docs/3.5.6/sql-ref-functions-builtin.html#aggregate-functions).

### Aggregations: Before And After

The input is the `orders` table from section 4. `groupBy` collapses each group of rows into one output row.

**Category summary.** Before, there are 6 order rows. After, there are 3 rows, one per category:


| category    | order_count | customer_count | total_amount | avg_amount | min_amount | max_amount |
| ----------- | ----------- | -------------- | ------------ | ---------- | ---------- | ---------- |
| books       | 2           | 1              | 50.5         | 25.25      | 15.0       | 35.5       |
| electronics | 2           | 1              | 399.98       | 199.99     | 99.99      | 299.99     |
| grocery     | 2           | 2              | 61.0         | 30.5       | 18.75      | 42.25      |

`order_count` counts all rows in the group, including the cancelled order. `customer_count` counts distinct customers, so the two `books` orders from C001 count as 1.

**Group by two columns.** After `groupBy("status", "category")`, there is one row per status and category pair:


| status    | category    | total_amount |
| --------- | ----------- | ------------ |
| COMPLETE  | books       | 35.5         |
| COMPLETE  | electronics | 399.98       |
| CANCELLED | books       | 15.0         |
| COMPLETE  | grocery     | 42.25        |
| RETURNED  | grocery     | 18.75        |

## 12. Joins

Inner join:

```python
enriched = orders.join(customers, "customer_id", "inner")
```

Left join:

```python
enriched = orders.join(customers, "customer_id", "left")
```

Join with different column names:

```python
joined = orders.alias("o").join(
    customers.alias("c"),
    F.col("o.customer_id") == F.col("c.customer_id"),
    "left",
)
```

Avoid duplicate columns:

```python
joined = (
    orders.alias("o")
    .join(customers.alias("c"), F.col("o.customer_id") == F.col("c.customer_id"), "left")
    .select("o.*", "c.customer_name", "c.state", "c.segment")
)
```

Broadcast small lookup table:

```python
joined = orders.join(F.broadcast(customers), "customer_id", "left")
```

Use broadcast when one side is small enough to fit in executor memory.


### Match By Existence And Check Join Grain

```python
# Simulate a lookup table that contains duplicate keys.
customer_keys = spark.createDataFrame(
    [("C001",), ("C001",), ("C003",)],
    "customer_id string",
)

matched_orders = orders.join(customer_keys, "customer_id", "left_semi")
unmatched_orders = orders.join(customer_keys, "customer_id", "left_anti")
duplicate_keys = customer_keys.groupBy("customer_id").count().where("count > 1")

matched_orders.select("order_id").orderBy("order_id").show()    # 1, 3, 4
unmatched_orders.select("order_id").orderBy("order_id").show()  # 2, 5, 6
duplicate_keys.show()                                         # C001, count 2
```

A semi join keeps a left row once if it has any match. An anti join keeps it if it has none. Both return only left-side columns. An inner or left join that brings back lookup columns would match each C001 order twice in this example. Before enriching a fact table, check that the lookup has one row per key, or choose the correct version with a deterministic rule.

Use `column.eqNullSafe(other_column)` (SQL `<=>`) when two NULL values should compare equal, such as when checking whether a nullable attribute changed. For ordinary joins on business IDs, keep standard equality unless missing IDs have an explicit matching rule. [Databricks PySpark join](https://docs.databricks.com/aws/en/pyspark/reference/classes/dataframe/join).

### Joins: Before And After

The inputs are `orders` (6 rows) and `customers` (4 rows) from section 4. Every order here has a matching customer, so the inner and left joins return the same rows.

**Inner join** (`orders.join(customers, "customer_id", "inner")`) keeps only rows that match on both sides. The join key `customer_id` appears once, first in the output:


| customer_id | order_id | order_date | status    | category    | amount | customer_name | state | segment  |
| ----------- | -------- | ---------- | --------- | ----------- | ------ | ------------- | ----- | -------- |
| C001        | 1        | 2026-01-01 | COMPLETE  | books       | 35.5   | Asha          | CA    | retail   |
| C001        | 3        | 2026-01-02 | CANCELLED | books       | 15.0   | Asha          | CA    | retail   |
| C002        | 2        | 2026-01-01 | COMPLETE  | electronics | 299.99 | Ben           | NY    | business |
| C003        | 4        | 2026-01-02 | COMPLETE  | grocery     | 42.25  | Cara          | TX    | retail   |
| C002        | 5        | 2026-01-03 | COMPLETE  | electronics | 99.99  | Ben           | NY    | business |
| C004        | 6        | 2026-01-03 | RETURNED  | grocery     | 18.75  | Dev           | WA    | retail   |

**Left join** (`orders.join(customers, "customer_id", "left")`) keeps every order. Orders with no matching customer would show nulls in the customer columns. This sample has none, so the output matches the inner join.

**Join with different column names** (`orders.alias("o").join(customers.alias("c"), ...).select("o.*", ...)`) returns the same six rows, but keeps only the order columns plus the three selected customer columns. Here, `customer_id` appears once because `o.*` includes it.


| order_id | customer_id | order_date | status    | category    | amount | customer_name | state | segment  |
| -------- | ----------- | ---------- | --------- | ----------- | ------ | ------------- | ----- | -------- |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   | Asha          | CA    | retail   |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   | Asha          | CA    | retail   |
| 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99 | Ben           | NY    | business |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  | Cara          | TX    | retail   |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  | Ben           | NY    | business |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75  | Dev           | WA    | retail   |

**Broadcast join** (`F.broadcast(customers)`) returns the same rows as the left join. The broadcast is a hint that sends the small `customers` table to every executor. It does not change the result, only how Spark runs the join.

## 13. De-Duplicate Data

```python
orders.dropDuplicates()
orders.dropDuplicates(["order_id"])
```

### De-Duplicate: Before And After

**Before**, `orders` has an extra copy of order 1 added to the end:


| order_id | customer_id | order_date | status    | category    | amount |
| -------- | ----------- | ---------- | --------- | ----------- | ------ |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   |
| 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99 |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75  |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   |

**After `dropDuplicates()`** removes rows that match on every column. Here that removes the extra order 1, leaving 6 rows. The row order is not guaranteed.

**After `dropDuplicates(["order_id"])`** keeps one row per `order_id`. Which copy is kept is not guaranteed.

For a deterministic choice, use the window pattern in section 14. It keeps the row with the latest `updated_at`.

**Before**, `updated` has two versions of order 1:


| order_id | status   | updated_at          |
| -------- | -------- | ------------------- |
| 1        | COMPLETE | 2026-01-05 10:00:00 |
| 1        | RETURNED | 2026-01-06 09:00:00 |
| 2        | COMPLETE | 2026-01-04 08:00:00 |

**After** `row_number()` over `order_id` ordered by `updated_at` descending, filtered to `rn = 1` and then `drop("rn")`:


| order_id | status   | updated_at          |
| -------- | -------- | ------------------- |
| 1        | RETURNED | 2026-01-06 09:00:00 |
| 2        | COMPLETE | 2026-01-04 08:00:00 |

The newest version of order 1 (`RETURNED`) is kept and the older one is dropped.

## 14. Window Functions

Keep the latest version per business key. Use a source sequence to break timestamp ties.

```python
order_versions = spark.createDataFrame(
    [
        (1, "2026-01-02 09:00:00", 1, "PENDING"),
        (1, "2026-01-02 09:00:00", 2, "COMPLETE"),
        (2, "2026-01-03 10:00:00", 1, "RETURNED"),
    ],
    "order_id int, updated_at string, source_seq int, status string",
).withColumn("updated_at", F.to_timestamp("updated_at"))

by_version = Window.partitionBy("order_id").orderBy(
    F.col("updated_at").desc_nulls_last(), F.col("source_seq").desc()
)
latest = (
    order_versions.withColumn("rn", F.row_number().over(by_version))
    .where(F.col("rn") == 1)
    .drop("rn")
)
latest.orderBy("order_id").show()
```

Order 1 keeps the `COMPLETE` row with sequence 2. The timestamp by itself leaves the two versions tied.

Row number:

```python
w = Window.partitionBy("customer_id").orderBy(
    F.to_date("order_date").desc_nulls_last(), F.col("order_id").desc()
)

latest_order = (
    orders
    .withColumn("rn", F.row_number().over(w))
    .where(F.col("rn") == 1)
)
```

Running total:

```python
w = (
    Window
    .partitionBy("customer_id")
    .orderBy("order_date", "order_id")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

orders.withColumn("running_amount", F.sum("amount").over(w)).show()
```

Rank within category:

```python
w = Window.partitionBy("category").orderBy(F.col("amount").desc())
orders.withColumn("amount_rank", F.dense_rank().over(w)).show()
```

### Window Functions: Before And After

The input is the `orders` table from section 4. A window function computes a value for each row using the other rows in its partition. Unlike `groupBy`, it keeps every row.

**Row number** (`row_number` partitioned by `customer_id`, ordered by `order_date` and `order_id` descending, filtered to `rn = 1`). Each customer keeps only their latest order. Order 1 and order 3 are both C001 orders; order 3 is later, so it is kept.


| order_id | customer_id | order_date | status    | category    | amount | rn |
| -------- | ----------- | ---------- | --------- | ----------- | ------ | -- |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   | 1  |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  | 1  |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  | 1  |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75  | 1  |

The `rn` column is still in the output. Add `.drop("rn")` if you do not want it.

**Running total** (`sum` over rows from the start of each customer's partition up to the current row). Each row shows the total so far for its customer:


| order_id | customer_id | order_date | status    | category    | amount | running_amount |
| -------- | ----------- | ---------- | --------- | ----------- | ------ | -------------- |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   | 35.5           |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   | 50.5           |
| 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99 | 299.99         |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  | 399.98         |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  | 42.25          |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75  | 18.75          |

Every row is kept. C001's second row shows 50.5 because 35.5 + 15.0 = 50.5.

**Rank within category** (`dense_rank` partitioned by `category`, ordered by `amount` descending). Rank 1 is the largest amount in each category:


| order_id | customer_id | order_date | status    | category    | amount | amount_rank |
| -------- | ----------- | ---------- | --------- | ----------- | ------ | ----------- |
| 1        | C001        | 2026-01-01 | COMPLETE  | books       | 35.5   | 1           |
| 3        | C001        | 2026-01-02 | CANCELLED | books       | 15.0   | 2           |
| 2        | C002        | 2026-01-01 | COMPLETE  | electronics | 299.99 | 1           |
| 5        | C002        | 2026-01-03 | COMPLETE  | electronics | 99.99  | 2           |
| 4        | C003        | 2026-01-02 | COMPLETE  | grocery     | 42.25  | 1           |
| 6        | C004        | 2026-01-03 | RETURNED  | grocery     | 18.75  | 2           |

`dense_rank` gives tied amounts the same rank and continues without gaps, as in `1, 1, 2`. `rank` leaves a gap after the tie, as in `1, 1, 3`. Use `row_number` with a tie-breaker for up to N rows per partition, or `dense_rank` for the top N distinct amounts including ties.

### Compare Adjacent Orders And Read The Last Value In A Partition

```python
by_order = Window.partitionBy("customer_id").orderBy("order_date", "order_id")
full_history = by_order.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

order_history = (
    orders
    .withColumn("previous_amount", F.lag("amount").over(by_order))
    .withColumn("next_amount", F.lead("amount").over(by_order))
    .withColumn("first_amount", F.first_value("amount").over(full_history))
    .withColumn("last_amount", F.last_value("amount").over(full_history))
    .select("customer_id", "order_id", "amount", "previous_amount", "next_amount",
            "first_amount", "last_amount")
    .orderBy("customer_id", "order_id")
)
order_history.show()
```

For C001, the first order has no previous amount and its next amount is 15.00. Both C001 rows get 35.50 as their first amount and 15.00 as their last. The explicit full frame lets `last_value` see later rows. With an ordered window and no frame specified, the default frame ends at the current ordering value, including ties, so `last_value` can return the current row's value. Keep the frame off `lag` and `lead`. They navigate by row offset. [Spark Window reference](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.Window.html).

## 15. Date, String, Union, Pivot, And Explode

```python
df = (
    orders
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("order_ts", F.to_timestamp(F.concat_ws(" ", F.col("order_date"), F.lit("12:00:00"))))
    .withColumn("order_year", F.year("order_date"))
    .withColumn("order_month", F.month("order_date"))
    .withColumn("order_yyyymm", F.date_format("order_date", "yyyyMM"))
    .withColumn("next_day", F.date_add("order_date", 1))
)
```

### String Operations

```python
df = (
    customers
    .withColumn("customer_name_upper", F.upper("customer_name"))
    .withColumn("state_clean", F.trim(F.upper("state")))
    .withColumn("first_char", F.substring("customer_name", 1, 1))
)
```

Split and concatenate:

```python
df = customers.withColumn("customer_key", F.concat_ws("-", "state", "customer_id"))
```

### Union Data

Use `unionByName` for safer appends:

```python
combined = df_2025.unionByName(df_2026)
```

When one side has extra columns:

```python
combined = df_old.unionByName(df_new, allowMissingColumns=True)
```

This is similar to inserting rows into a table with column-name alignment.

### Pivot

```python
pivoted = (
    orders
    .groupBy("customer_id")
    .pivot("category")
    .agg(F.round(F.sum("amount"), 2))
    .na.fill(0)
)
```

SQL idea:

```sql
sum(case when category = 'books' then amount else 0 end) as books
```

Full SQL that produces the same output as the PySpark pivot above:

```sql
select
  customer_id,
  round(sum(case when category = 'books' then amount else 0 end), 2) as books,
  round(sum(case when category = 'electronics' then amount else 0 end), 2) as electronics,
  round(sum(case when category = 'grocery' then amount else 0 end), 2) as grocery
from orders
group by customer_id
```

The `else 0` gives `0.0` for categories a customer did not buy, which matches `.na.fill(0)` in the PySpark version. Unlike `pivot`, SQL needs each category listed by hand.

### Explode Arrays

```python
from pyspark.sql.types import ArrayType

events = spark.createDataFrame(
    [(1, ["view", "cart", "buy"]), (2, ["view"])],
    ["session_id", "events"],
)

events.select("session_id", F.explode("events").alias("event")).show()
```

Use this when JSON has arrays.

### Parse And Flatten Nested JSON

Use `from_json` when an existing column contains JSON text, such as a message payload. Give it a schema, use dot paths to read struct fields, and use an outer explode when the parent should remain visible even without children.

```python
messages = spark.createDataFrame(
    [
        (1, '{"event_id":"E1","items":[{"sku":"B01","qty":2},{"sku":"X01","qty":0}]}'),
        (2, '{"event_id":"E2","items":[]}'),
        (3, "bad JSON"),
    ],
    "message_id int, payload_raw string",
)
payload_schema = "STRUCT<event_id: STRING, items: ARRAY<STRUCT<sku: STRING, qty: INT>>>"
parsed_messages = messages.withColumn("payload", F.from_json("payload_raw", payload_schema))

bad_messages = parsed_messages.where(F.col("payload.event_id").isNull())
valid_messages = parsed_messages.where(F.col("payload.event_id").isNotNull())
item_rows = (
    valid_messages
    .select(
        F.col("payload.event_id").alias("event_id"),
        F.explode_outer(
            F.filter(F.col("payload.items"), lambda item: item["qty"] > 0)
        ).alias("item"),
    )
    .select("event_id", "item.sku", "item.qty")
    .orderBy("event_id")
)
item_rows.show()
```

E1 yields B01 with quantity 2. E2 stays visible with NULL item fields. Message 3 goes to `bad_messages` because it has no parsed event ID. This check also catches valid JSON that lacks the required field. Use `explode` for a child table that should contain only actual items. The lambda passed to `F.filter` builds a Spark column expression. [Spark 3.5 functions reference](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/functions.html).

### Date, String, Union, Pivot, And Explode: Before And After

**Date functions.** The input is `orders`. Each date function adds a column:


| order_id | order_date | order_ts            | order_year | order_month | order_yyyymm | next_day   |
| -------- | ---------- | ------------------- | ---------- | ----------- | ------------ | ---------- |
| 1        | 2026-01-01 | 2026-01-01 12:00:00 | 2026       | 1           | 202601       | 2026-01-02 |
| 2        | 2026-01-01 | 2026-01-01 12:00:00 | 2026       | 1           | 202601       | 2026-01-02 |
| 3        | 2026-01-02 | 2026-01-02 12:00:00 | 2026       | 1           | 202601       | 2026-01-03 |
| 4        | 2026-01-02 | 2026-01-02 12:00:00 | 2026       | 1           | 202601       | 2026-01-03 |
| 5        | 2026-01-03 | 2026-01-03 12:00:00 | 2026       | 1           | 202601       | 2026-01-04 |
| 6        | 2026-01-03 | 2026-01-03 12:00:00 | 2026       | 1           | 202601       | 2026-01-04 |

The table shows only the columns this example creates, plus `order_id` and `order_date`. `to_timestamp` joins the date with `12:00:00`, `date_format` gives `202601`, and `date_add` adds one day.

**String operations.** The input is `customers`. Before:


| customer_id | customer_name | state | segment  |
| ----------- | ------------- | ----- | -------- |
| C001        | Asha          | CA    | retail   |
| C002        | Ben           | NY    | business |
| C003        | Cara          | TX    | retail   |
| C004        | Dev           | WA    | retail   |

After `upper`, `trim(upper(...))`, and `substring(..., 1, 1)`:


| customer_id | customer_name | state | segment  | customer_name_upper | state_clean | first_char |
| ----------- | ------------- | ----- | -------- | ------------------- | ----------- | ---------- |
| C001        | Asha          | CA    | retail   | ASHA                | CA          | A          |
| C002        | Ben           | NY    | business | BEN                 | NY          | B          |
| C003        | Cara          | TX    | retail   | CARA                | TX          | C          |
| C004        | Dev           | WA    | retail   | DEV                 | WA          | D          |

**Split and concatenate.** `concat_ws("-", "state", "customer_id")` builds one key column:


| customer_id | customer_name | state | segment  | customer_key |
| ----------- | ------------- | ----- | -------- | ------------ |
| C001        | Asha          | CA    | retail   | CA-C001      |
| C002        | Ben           | NY    | business | NY-C002      |
| C003        | Cara          | TX    | retail   | TX-C003      |
| C004        | Dev           | WA    | retail   | WA-C004      |

**Union with `unionByName`.** The sample uses two small DataFrames, because `df_2025` and `df_2026` are placeholders in the doc. Before:


| order_id | category | amount |
| -------- | -------- | ------ |
| 1        | books    | 10.0   |

and, with the columns in a different order:


| order_id | amount | category |
| -------- | ------ | -------- |
| 2        | 20.0   | grocery  |

After `df_2025.unionByName(df_2026)`, the rows are stacked and matched by column name, not by position:


| order_id | category | amount |
| -------- | -------- | ------ |
| 1        | books    | 10.0   |
| 2        | grocery  | 20.0   |

**Union with `allowMissingColumns=True`.** The two inputs have different columns. Before, `df_old` has `order_id` and `category`. `df_new` also has `status`. After the union, the missing `status` value for the old row is `NULL`:


| order_id | category | status   |
| -------- | -------- | -------- |
| 1        | books    | NULL     |
| 2        | books    | COMPLETE |

**Pivot.** The input is `orders` grouped by `customer_id`, with one column per category. Missing combinations are filled with `0`:


| customer_id | books | electronics | grocery |
| ----------- | ----- | ----------- | ------- |
| C001        | 50.5  | 0.0         | 0.0     |
| C002        | 0.0   | 399.98      | 0.0     |
| C003        | 0.0   | 0.0         | 42.25   |
| C004        | 0.0   | 0.0         | 18.75   |

Pivot column order is not guaranteed. Customer rows also come out in no particular order.

**Explode.** Before, `events` has one row per session, with an array in each row:


| session_id | events            |
| ---------- | ----------------- |
| 1          | [view, cart, buy] |
| 2          | [view]            |

After `explode("events")`, each array element becomes its own row. Session 1 has three rows, and session 2 has one:


| session_id | event |
| ---------- | ----- |
| 1          | view  |
| 1          | cart  |
| 1          | buy   |
| 2          | view  |

## 16. CRUD In Spark vs CRUD In Databases

SQL/database users usually think of CRUD like this:


| Database CRUD      | SQL example                      | Spark/file-lake equivalent                                         |
| ------------------ | -------------------------------- | ------------------------------------------------------------------ |
| Create             | `insert into table ...`          | Write a new dataset or append files                                |
| Read               | `select * from table`            | Read CSV, JSON, Parquet, or a catalog table                        |
| Update             | `update table set ... where ...` | Read old data, create corrected DataFrame, write replacement files |
| Delete rows        | `delete from table where ...`    | Filter out rows and write replacement files                        |
| Delete table/files | `drop table` or remove data      | Delete metadata, S3 objects, or local output folders               |

The important shift: plain CSV and Parquet files are not OLTP database tables. PySpark does not update one row inside an
existing Parquet file. It usually rewrites a new dataset.

## 17. Write Files

Write Parquet:

```python
orders.write.mode("overwrite").parquet("data/output/orders_parquet")
```

Write partitioned Parquet:

```python
orders_with_date = orders.withColumn("order_year", F.year(F.to_date("order_date")))

orders_with_date.write.mode("overwrite").partitionBy("order_year", "category").parquet(
    "data/output/orders_partitioned"
)
```

Write CSV:

```python
orders.coalesce(1).write.mode("overwrite").option("header", True).csv(
    "data/output/orders_csv"
)
```

Save modes:


| Mode        | Meaning                               |
| ----------- | ------------------------------------- |
| `overwrite` | Replace existing output path          |
| `append`    | Add new files to existing output path |
| `error`     | Fail if output exists                 |
| `ignore`    | Do nothing if output exists           |

For a deeper beginner note on Parquet file format, file sizes, reads, troubleshooting slow jobs, partition updates, and lakehouse table formats, read `parquet-spark-performance-and-updates.md`.

## 18. Partitioning

Partitioning creates folders such as:

```text
orders_partitioned/order_year=2026/category=books/part-00000-...
```

Good partition columns:

- Frequently used in filters.
- Low or medium cardinality.
- Stable values such as date, country, region, category.

Bad partition columns:

- Unique IDs.
- Email addresses.
- Timestamps down to second/millisecond.

Read one partition efficiently:

```python
df = spark.read.parquet("data/output/orders_partitioned")
df.where("order_year = 2026 and category = 'books'").show()
```

## 19. Update And Delete Plain Parquet Or CSV

Plain CSV and Parquet files do not support database-style row-level `UPDATE` and `DELETE`.

Very important: PySpark does not update the existing Parquet file in place. It reads the old Parquet dataset, creates a
new DataFrame with the corrected data, and writes a new Parquet dataset. For small examples this may look like "updating
a file", but Spark is really recreating the output files.

For plain Parquet, an "update" usually means:

1. Read the existing Parquet dataset.
2. Create a new DataFrame with changed values.
3. Write the result to a replacement path.
4. Optionally replace the old path after validation.

### Update A Parquet Dataset Locally

This example changes `order_id = 2` from `COMPLETE` to `RETURNED`.

First, create a small Parquet dataset if you do not already have one:

```python
from pyspark.sql import functions as F

orders_with_date = (
    orders
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("order_year", F.year("order_date"))
)

orders_with_date.write.mode("overwrite").partitionBy("order_year", "category").parquet(
    "data/output/orders_partitioned"
)
```

Now update it by reading, changing, and writing a new Parquet dataset:

```python
df = spark.read.parquet("data/output/orders_partitioned")

updated = df.withColumn(
    "status",
    F.when(F.col("order_id") == 2, F.lit("RETURNED")).otherwise(F.col("status")),
).withColumn(
    "updated_at",
    F.when(F.col("order_id") == 2, F.current_timestamp()).otherwise(F.lit(None)),
)

updated.write.mode("overwrite").partitionBy("order_year", "category").parquet(
    "data/output/orders_partitioned_updated"
)
```

Verify the update:

```python
spark.read.parquet("data/output/orders_partitioned_updated").where(
    F.col("order_id") == 2
).show(truncate=False)
```

Expected idea:

```text
order_id = 2 now has status = RETURNED
```

After validation, you can treat `data/output/orders_partitioned_updated` as the new dataset. In production, teams often
write to a temporary path, validate counts and quality checks, then promote the new path using orchestration.

**Note: when the temporary-path pattern is used, and why**

- **Readers must never see partial data.** `mode("overwrite")` deletes the old files before the new ones finish writing. If the job fails halfway, the dataset is empty or incomplete. Writing to a new path first keeps the old data readable until the new data is good.
- **Downstream consumers exist.** Athena, Glue jobs, dashboards, or other Spark jobs read the table while the pipeline runs. Promoting only after validation means they get either the old version or the new one, not a mix.
- **Validation gates the release.** Row counts, null checks, duplicate keys, and schema checks run against the temporary path. A failed check stops the promotion, and the old data stays in place.
- **Rollback is cheap.** If a bad version is promoted, point the table back to the previous path. You do not need to rebuild the data.
- **S3 has no atomic rename.** Moving a folder on S3 is a copy followed by a delete, so it is not one step. The promotion is usually a pointer change instead: update the Glue catalog table location or a `current` pointer, which is a single metadata change.

This pattern is common in scheduled batch pipelines (Airflow, Step Functions, Glue workflows) and in curated zones that feed analytics. It is less common for small, one-off local practice like this lab, where a direct overwrite is fine.

Some teams avoid the pattern altogether by using a table format such as Delta, Iceberg, or Hudi. Those formats commit each write atomically and keep older versions, so a failed write never shows up to readers.

### Update A Parquet Dataset In LocalStack S3

The same pattern works with LocalStack S3. Only the paths change, but the session must be the **LocalStack session**
from [section 3](#3-setup-pattern-used-in-examples), with the S3 jars and LocalStack settings. The plain `pyspark-101`
session fails here with `ClassNotFoundException: Class org.apache.hadoop.fs.s3a.S3AFileSystem not found`.

```python
df = spark.read.parquet("s3a://de-lab/curated/orders_parquet")

updated = df.withColumn(
    "status",
    F.when(F.col("order_id") == 2, F.lit("RETURNED")).otherwise(F.col("status")),
).withColumn(
    "updated_at",
    F.when(F.col("order_id") == 2, F.current_timestamp()).otherwise(F.lit(None)),
)

updated.write.mode("overwrite").partitionBy("order_year", "category").parquet(
    "s3a://de-lab/curated/orders_parquet_updated"
)
```

Verify in Spark:

```python
spark.read.parquet("s3a://de-lab/curated/orders_parquet_updated").where(
    F.col("order_id") == 2
).show(truncate=False)
```

Verify with LocalStack:

```bash
lstk aws s3 ls s3://de-lab/curated/orders_parquet_updated/ --recursive
```

Important: this does not edit one Parquet file in place. It writes a new Parquet dataset with the corrected records.

Simulate delete by filtering and rewriting:

```python
df = spark.read.parquet("data/output/orders_partitioned")

after_delete = df.where(F.col("order_id") != 3)

after_delete.write.mode("overwrite").partitionBy("order_year", "category").parquet(
    "data/output/orders_partitioned_after_delete"
)
```

Delete an entire output folder from S3:

```bash
lstk aws s3 rm s3://de-lab/curated/orders_csv/ --recursive
```

For real row-level `UPDATE`, `DELETE`, and `MERGE`, learn one of:

- Apache Iceberg
- Delta Lake
- Apache Hudi

These formats add table metadata and transaction-like behavior on top of object storage.

### Promote A New Dataset With A Pointer Change

Moving a folder on S3 is not one step. S3 has no rename. `aws s3 mv` copies each object, then deletes the source. If the job fails partway, some files are in the new place and some are not, so readers can see a mix.

Instead, write the new data to its own versioned path, validate it, and then change a small pointer that readers follow. The pointer change is one metadata update, so readers switch from the old version to the new one in a single step.

**Step 1: write to a new versioned path.** The old data stays where it is:

```python
new_path = "s3a://de-lab/curated/orders/run_date=2026-01-02/"

updated.write.mode("overwrite").parquet(new_path)
```

**Step 2: validate the new path.** Run the checks from section 21 against `new_path`. Stop here if they fail. The pointer still points at the old data.

**Step 3: promote by changing the pointer.** There are two common ways to do it.

Option A: update the Glue catalog table location. Readers that query the table through Athena or Spark read the new location:

```sql
ALTER TABLE curated.orders SET LOCATION 's3://de-lab/curated/orders/run_date=2026-01-02/'
```

For a partitioned table, each partition has its own location, so update those too. Changing only the table location does not move existing partitions.

Option B: write a `_current` pointer file. Readers read the path from the file first:

```bash
echo "s3a://de-lab/curated/orders/run_date=2026-01-02/" > current_pointer.txt
lstk aws s3 cp current_pointer.txt s3://de-lab/curated/orders/_current.txt
```

```python
current = spark.read.text("s3a://de-lab/curated/orders/_current.txt").first()[0].strip()
orders = spark.read.parquet(current)
```

A single-object upload is all-or-nothing, so a reader sees either the old pointer or the new one.

**Rollback** is the same step in reverse. Point the catalog or the `_current` file back at the previous `run_date`. The old data is still there, so nothing needs to be rebuilt.

These commands are not run in this lab. They show the pattern for a team that uses the Glue catalog or a pointer file.

## 20. Incremental Loads

Common incremental pattern using a timestamp or date column:

```python
last_processed_date = "2026-01-02"

new_orders = (
    orders
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("order_year", F.year("order_date"))
    .where(F.col("order_date") > F.lit(last_processed_date))
)
```

Append new data:

```python
new_orders.write.mode("append").partitionBy("order_year", "category").parquet(
    "data/output/orders_incremental"
)
```

AWS Glue job bookmarks help track processed inputs for some source types. Bookmarks are useful, but you should still
understand your business watermark, deduplication key, and late-arriving data rules.

### Databricks Batch Upsert Into A Delta Table

Use a **Delta MERGE** when an incremental batch can contain new keys, corrections, late records, or replays. This example assumes the upstream system supplies a non-NULL, increasing `source_version` per order and one logical record per order and version. Change `scratch_schema` to a Unity Catalog catalog and schema where you can create a practice table.

```python
from uuid import uuid4

scratch_schema = "main.sandbox"
suffix = uuid4().hex[:8]
target_table = f"{scratch_schema}.pyspark101_orders_{suffix}"
source_view = f"pyspark101_incoming_{suffix}"
schema = "order_id long, amount_cents long, source_version long"

initial_orders = spark.createDataFrame([(1, 3550, 1), (2, 2000, 3)], schema)
initial_orders.write.format("delta").mode("errorifexists").saveAsTable(target_table)

incoming = spark.createDataFrame(
    [(1, 3600, 2), (1, 3750, 3), (2, 1900, 2), (3, 1250, 1)],
    schema,
)
latest_first = Window.partitionBy("order_id").orderBy(F.col("source_version").desc())
(
    incoming.withColumn("rn", F.row_number().over(latest_first))
    .where(F.col("rn") == 1)
    .drop("rn")
    .createOrReplaceTempView(source_view)
)

merge_sql = f"""
MERGE INTO {target_table} AS t
USING {source_view} AS s
ON t.order_id = s.order_id
WHEN MATCHED AND s.source_version > t.source_version THEN
  UPDATE SET t.amount_cents = s.amount_cents, t.source_version = s.source_version
WHEN NOT MATCHED THEN
  INSERT (order_id, amount_cents, source_version)
  VALUES (s.order_id, s.amount_cents, s.source_version)
"""

spark.sql(merge_sql)
spark.table(target_table).orderBy("order_id").show()
```

The result is order 1 at 3,750 cents and version 3, order 2 at 2,000 cents and version 3, and order 3 at 1,250 cents and version 1. Order 2's incoming version is older, so its value stays the same. Running `spark.sql(merge_sql)` again against this table leaves those rows unchanged. The window supplies one incoming row per key. If several source rows can share a key and version but disagree, resolve that conflict before merging. [Databricks Delta MERGE](https://docs.databricks.com/aws/en/delta/merge).

### Databricks Incremental File Ingestion With Auto Loader

Use Auto Loader when new files arrive throughout the day. This example reads JSON Lines into a bronze Delta table. Put a sample line such as `{"order_id":1,"amount_cents":3550}` in a JSON file under the input directory. Replace the sample volume and table names with a volume and a scratch table you can write to.

```python
volume = "/Volumes/main/sandbox/lab_files"
bronze_table = "main.sandbox.pyspark101_orders_bronze"

orders_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema("order_id LONG, amount_cents LONG")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("rescuedDataColumn", "_rescued_data")
    .load(f"{volume}/incoming/orders")
)

query = (
    orders_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{volume}/checkpoints/pyspark101_orders_bronze")
    .trigger(availableNow=True)
    .toTable(bronze_table)
)
query.awaitTermination()
```

`availableNow` processes the available files and stops. Reuse the same checkpoint for the same stream on subsequent runs so it can resume with its file progress. Give each independent stream a dedicated checkpoint. Review `_rescued_data` for unexpected fields and type mismatches. File tracking still allows two distinct files to carry the same business key. Deduplicate or merge those records in the downstream table. [Databricks Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/) · [Rescued data and schema evolution](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema).

## 21. Data Quality Checks

Basic checks:

```python
required_columns = ["order_id", "customer_id", "order_date", "amount"]

missing_columns = [c for c in required_columns if c not in orders.columns]
if missing_columns:
    raise ValueError(f"Missing columns: {missing_columns}")

bad_rows = orders.where(
    F.col("order_id").isNull()
    | F.col("customer_id").isNull()
    | F.col("amount").isNull()
    | (F.col("amount") < 0)
)

if not bad_rows.isEmpty():
    bad_rows.show(truncate=False)
    raise ValueError("Data quality check failed")
```

Duplicate key check:

```python
duplicates = (
    orders
    .groupBy("order_id")
    .count()
    .where("count > 1")
)

if not duplicates.isEmpty():
    duplicates.show()
    raise ValueError("Duplicate order_id values found")
```

## 22. Error Handling Pattern

```python
def main() -> None:
    spark = SparkSession.builder.appName("job-with-errors").getOrCreate()
    try:
        df = spark.read.option("header", True).csv("data/input/orders.csv")
        if df.isEmpty():
            raise ValueError("Input is empty")
        df.write.mode("overwrite").parquet("data/output/orders")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
```

In production, use logging instead of many `print` statements.

## 23. Performance Basics

Cache an expensive DataFrame when multiple actions reuse it and your compute supports caching. Databricks serverless has version and configuration requirements. [Serverless caching limits](https://docs.databricks.com/aws/en/compute/serverless/limitations#caching-limitations).

```python
enriched = orders.join(customers, "customer_id", "left").cache()
enriched.count()
enriched.groupBy("category").count().show()
enriched.groupBy("state").count().show()
enriched.unpersist()
```

Control output file count:

```python
orders.repartition(8).write.mode("overwrite").parquet("data/output/repartitioned")
orders.coalesce(1).write.mode("overwrite").csv("data/output/single_file_for_demo")
```

Rules of thumb:

- `repartition` can increase or decrease partitions and causes a shuffle.
- `coalesce` usually reduces partitions and avoids a full shuffle.
- Avoid `collect()` on large data.
- Avoid Python UDFs when built-in Spark functions can do the work.
- Use broadcast joins for small lookup tables.
- Use Parquet instead of CSV for curated data.

### Read The Plan Before Tuning

```python
complete_by_state = (
    orders.where(F.col("status") == "COMPLETE")
    .select("customer_id", "amount")
    .join(customers.select("customer_id", "state"), "customer_id", "left")
    .groupBy("state")
    .agg(F.sum("amount").alias("total_amount"))
)

complete_by_state.explain("formatted")
```

- Check the scan and filter first. For file inputs, look for the projected columns and, when applicable, pushed or partition filters.
- Look for `Exchange` before joins or aggregations. It marks repartitioning or broadcast, both of which move data.
- Check the join operator. `BroadcastHashJoin` distributes the small input. `SortMergeJoin` joins ordered inputs, which often requires shuffle and sort.

The plan from `explain` is useful before running an action. After the job runs, compare rows read, shuffle bytes, spill, and uneven task durations in the Spark UI on classic compute or in Query Profile on supported Databricks compute. Adaptive query execution can change the physical plan after it has runtime statistics. [Databricks adaptive query execution](https://docs.databricks.com/aws/en/optimizations/aqe) · [Databricks Query Profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile).

## 24. Local Files vs LocalStack S3

Not every example in this guide uses LocalStack.

All AWS-style examples in this guide are local AWS practice. They use Docker + LocalStack, not a real AWS account. Install Docker Desktop and start LocalStack before running any command that uses `lstk aws` or any Spark path that starts with `s3a://de-lab/...`.

There are two kinds of paths:


| Path style                            | Where it writes                                    | Example                               |
| ------------------------------------- | -------------------------------------------------- | ------------------------------------- |
| `data/input/...` or `data/output/...` | Your local computer, inside the lab/project folder | `data/output/orders_parquet`          |
| `s3a://de-lab/...`                    | The LocalStack S3 bucket named`de-lab`             | `s3a://de-lab/curated/orders_parquet` |

If your lab folder is `~/spark-glue-local-lab`, then this code:

```python
orders.write.mode("overwrite").parquet("data/output/orders_parquet")
```

writes here on Mac/Linux:

```text
~/spark-glue-local-lab/data/output/orders_parquet/
```

and here on Windows:

```text
C:\spark-glue-local-lab\data\output\orders_parquet\
```

That output is a folder, not a single file. Inside it you will usually see files such as:

```text
part-00000-....snappy.parquet
_SUCCESS
```

LocalStack is used only when the path starts with `s3a://` or when commands use `lstk aws s3 ...`.

## 25. What LocalStack Is

LocalStack is a local AWS simulator. For this lab, assume Docker is acting like a small local AWS account running on
your laptop.

Docker is required because LocalStack runs as a container. Install Docker Desktop first, confirm `docker ps` works, then start LocalStack.

When you start LocalStack, Docker runs a container that exposes AWS-like services on:

```text
http://localhost:4566
```

In this guide:

- Real AWS S3 is not used.
- LocalStack S3 runs inside Docker.
- `lstk aws s3 ...` talks to LocalStack instead of real AWS.
- Spark talks to LocalStack S3 when the path starts with `s3a://`.
- The bucket `de-lab` is a LocalStack bucket, not a real AWS bucket.

Think of it like this:

```text
Your laptop
  |
  |-- local project folder
  |     |-- data/input/orders.csv
  |     |-- data/output/orders_parquet/
  |
  |-- Docker
        |-- LocalStack container
              |-- fake/local AWS S3
                    |-- bucket: de-lab
                          |-- raw/orders/orders.csv
                          |-- curated/orders_parquet/
```

So this writes to your normal local folder:

```python
orders.write.mode("overwrite").parquet("data/output/orders_parquet")
```

But this writes to LocalStack S3 inside Docker:

```python
orders.write.mode("overwrite").parquet("s3a://de-lab/curated/orders_parquet")
```

You do not browse to the Docker folder directly. You inspect LocalStack S3 using AWS-style commands:

```bash
lstk aws s3 ls s3://de-lab/curated/orders_parquet/ --recursive

# Real AWS equivalent, shown for learning only:
# aws s3 ls s3://your-real-bucket/curated/orders_parquet/ --recursive
```

To copy LocalStack output back to your project folder:

```bash
mkdir -p data/downloaded/orders_parquet

lstk aws s3 cp \
  s3://de-lab/curated/orders_parquet/ \
  data/downloaded/orders_parquet/ \
  --recursive

# Real AWS equivalent, shown for learning only:
# aws s3 cp \
#   s3://your-real-bucket/curated/orders_parquet/ \
#   data/downloaded/orders_parquet/ \
#   --recursive
```

This downloads from fake/local S3 to:

```text
data/downloaded/orders_parquet/
```

## 26. LocalStack S3 End-To-End Example

Prerequisite: Docker Desktop must be running, `lstk` must be installed, and you must be logged in with `lstk login`. If you have not done that yet, follow Part 2 of `setup-mac-local-spark.md` or `setup-windows-local-spark.md`.

Start LocalStack:

```bash
lstk start
lstk aws s3 mb s3://de-lab
lstk aws s3 cp data/input/orders.csv s3://de-lab/raw/orders/orders.csv

# Real AWS equivalent, shown for learning only:
# aws s3 mb s3://your-real-unique-bucket-name
# aws s3 cp data/input/orders.csv s3://your-real-bucket/raw/orders/orders.csv
```

Job:

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("localstack-s3-demo")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:4566")
    .config("spark.hadoop.fs.s3a.access.key", "test")
    .config("spark.hadoop.fs.s3a.secret.key", "test")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)

orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("s3a://de-lab/raw/orders/orders.csv")
)

curated = (
    orders
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("order_year", F.year("order_date"))
    .where("status = 'COMPLETE'")
)

curated.write.mode("overwrite").partitionBy("order_year", "category").parquet(
    "s3a://de-lab/curated/orders_parquet"
)

spark.read.parquet("s3a://de-lab/curated/orders_parquet").show()
spark.stop()
```

Verify:

```bash
lstk aws s3 ls s3://de-lab/curated/orders_parquet/ --recursive

# Real AWS equivalent, shown for learning only:
# aws s3 ls s3://your-real-bucket/curated/orders_parquet/ --recursive
```

At this point, you have only created data files in LocalStack S3. You have not created a Glue table yet.

To practice table metadata end to end, use the `Self-Contained LocalStack Catalog Lab` section below. That lab creates:

1. The actual Parquet files in LocalStack S3.
2. A database and external table definition in Spark's SQL catalog, which follows the same pattern as the Glue Data Catalog.

LocalStack's Glue service needs a paid license, so this lab does not use `lstk aws glue`.

## 27. AWS Glue Data Catalog

The AWS Glue Data Catalog is a central metadata store for data lake tables. For SQL/database users, think of it as a
shared metastore that tells tools where data is, what columns it has, how it is partitioned, and how to read it.

It does not store the actual rows for a normal S3 Parquet or CSV table. The actual data files stay in S3. The Data
Catalog stores metadata about those files.

SQL mental model:


| Database concept        | Glue Data Catalog equivalent                                     |
| ----------------------- | ---------------------------------------------------------------- |
| Database/schema         | Glue database                                                    |
| Table definition        | Glue table                                                       |
| Columns and data types  | Glue table schema                                                |
| External table location | S3 path such as`s3://company-curated/orders/`                    |
| Partition metadata      | Known partition folders such as`order_year=2026/category=books/` |
| `CREATE EXTERNAL TABLE` | Create metadata that points to files outside the catalog         |
| `DROP TABLE`            | Delete the table metadata, not necessarily the S3 files          |

### What Is An External Table?

An external table is a table definition whose data lives outside the metastore. In AWS data lakes, that usually means:

```text
Table metadata lives in Glue Data Catalog.
Actual data files live in S3.
```

Example:

```text
Glue database: curated
Glue table: orders
S3 location: s3://de-lab/curated/orders_parquet/
File format: Parquet
Columns: order_id, customer_id, order_date, status, amount
Partitions: order_year, category
```

The table is called external because Glue does not own the actual data files like a traditional database owns table
pages on disk. Glue only stores the definition. The Parquet files remain in S3.

Important behavior:

- Creating the external table does not copy data into Glue.
- Querying the table reads files from S3.
- Dropping the table usually removes metadata, not the underlying S3 files.
- If S3 files are deleted, the table can still exist but queries may fail or return no data.
- If table metadata is deleted, the S3 files can still exist but tools lose the convenient table name and schema.

### How Data Is Ingested Before The Table Exists

A common beginner data lake flow looks like this:

```text
1. Raw data lands in S3.
   Example: s3://de-lab/raw/orders/orders.csv

2. PySpark reads raw data.
   Example: spark.read.csv("s3a://de-lab/raw/orders/orders.csv")

3. PySpark cleans, casts, filters, joins, and validates the data.

4. PySpark writes curated Parquet to S3.
   Example: s3://de-lab/curated/orders_parquet/

5. A Glue Data Catalog external table is created over that curated S3 location.

6. Athena, Glue Spark, EMR, Redshift Spectrum, or other tools query the table by name.
   Example: select * from curated.orders;
```

The table usually comes after the data location exists, because the table definition needs to point to a real S3
location and use the correct schema and partition design.

### Example S3 Layout And Glue Table Metadata

Actual data files in S3:

```text
s3://de-lab/curated/orders_parquet/
  order_year=2026/
    category=books/
      part-00000-....snappy.parquet
    category=electronics/
      part-00001-....snappy.parquet
```

Glue Data Catalog metadata:

```text
database: curated
table: orders
location: s3://de-lab/curated/orders_parquet/
columns: order_id, customer_id, order_date, status, amount
partition keys: order_year, category
file format: parquet
```

After this metadata exists, tools can query the same dataset consistently:

- Athena can run SQL against the table.
- Glue Spark jobs can read the table by database and table name.
- EMR/Spark can use the catalog as a Hive-compatible metastore.
- Redshift Spectrum can query cataloged S3 tables.
- Lake Formation can apply permissions on catalog databases and tables.

### How The User Creates The Table

For beginners, the cleanest mental model is manual or scripted table creation: you define the database, table name,
schema, partition columns, file format, and S3 location.

Example SQL-style table definition:

```sql
create external table curated.orders (
  order_id int,
  customer_id string,
  order_date date,
  status string,
  amount double
)
partitioned by (order_year int, category string)
stored as parquet
location 's3://de-lab/curated/orders_parquet/';
```

What this means:

```text
Create a table name called curated.orders.
The rows are not stored inside Glue.
Read Parquet files from s3://de-lab/curated/orders_parquet/.
Treat order_year and category as partition columns.
Expose the columns order_id, customer_id, order_date, status, and amount to SQL tools.
```

In real AWS, users commonly create this metadata using one of these controlled approaches:

- Athena SQL DDL, such as `CREATE EXTERNAL TABLE`.
- Glue Data Catalog APIs, such as `create_table`.
- Infrastructure-as-code, such as Terraform, CloudFormation, or CDK.
- A deployment script owned by the data engineering team.

For a first data engineering job, it is enough to understand the SQL DDL version first. It is the clearest bridge from
database knowledge to data lake metadata.

### Self-Contained LocalStack Catalog Lab

This mini-lab creates both pieces needed for an external table:

1. Actual Parquet data in LocalStack S3.
2. A table definition that points to that S3 location, stored in Spark's SQL catalog.

This lab uses LocalStack S3 running inside Docker. It does not create anything in a real AWS account. It does not use the Glue Data Catalog, because LocalStack Glue needs a paid license.

Run these commands from your lab folder:

```bash
cd ~/spark-glue-local-lab
source .venv/bin/activate
```

Start LocalStack:

```bash
lstk start
lstk status
```

Set local AWS variables for this terminal:

```bash
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL=http://localhost:4566
```

Create the S3 bucket:

```bash
lstk aws s3 mb s3://de-lab

# Real AWS equivalent, shown for learning only:
# aws s3 mb s3://your-real-unique-bucket-name
```

Create local sample input if you do not already have it:

```bash
mkdir -p data/input jobs

cat > data/input/orders.csv <<'EOF'
order_id,customer_id,order_date,status,category,amount
1,C001,2026-01-01,COMPLETE,books,35.50
2,C002,2026-01-01,COMPLETE,electronics,299.99
3,C001,2026-01-02,CANCELLED,books,15.00
4,C003,2026-01-02,COMPLETE,grocery,42.25
5,C002,2026-01-03,COMPLETE,electronics,99.99
6,C004,2026-01-03,RETURNED,grocery,18.75
EOF
```

Upload raw CSV to LocalStack S3:

```bash
lstk aws s3 cp data/input/orders.csv s3://de-lab/raw/orders/orders.csv

# Real AWS equivalent, shown for learning only:
# aws s3 cp data/input/orders.csv s3://your-real-bucket/raw/orders/orders.csv
```

Create a Spark job that reads raw CSV from LocalStack S3 and writes curated Parquet back to LocalStack S3:

```bash
cat > jobs/write_orders_parquet_to_localstack.py <<'EOF'
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("write-orders-parquet-to-localstack")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:4566")
        .config("spark.hadoop.fs.s3a.access.key", "test")
        .config("spark.hadoop.fs.s3a.secret.key", "test")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )

    orders = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv("s3a://de-lab/raw/orders/orders.csv")
    )

    curated = (
        orders
        .withColumn("order_date", F.to_date("order_date"))
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("order_year", F.year("order_date"))
    )

    curated.write.mode("overwrite").partitionBy("order_year", "category").parquet(
        "s3a://de-lab/curated/orders_parquet"
    )

    spark.read.parquet("s3a://de-lab/curated/orders_parquet").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
EOF
```

Run the Spark job:

```bash
spark-submit \
  --master "local[2]" \
  --packages "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262" \
  jobs/write_orders_parquet_to_localstack.py
```

Verify the Parquet files exist in LocalStack S3:

```bash
lstk aws s3 ls s3://de-lab/curated/orders_parquet/ --recursive

# Real AWS equivalent, shown for learning only:
# aws s3 ls s3://your-real-bucket/curated/orders_parquet/ --recursive
```

Now create the table definition. This job creates a database and a partitioned Parquet table in Spark's SQL catalog, points it at the S3 folder, and reads it back with SQL:

```bash
cat > jobs/create_orders_catalog_table.py <<'EOF'
from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("create-orders-catalog-table")
        .master("local[2]")
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:4566")
        .config("spark.hadoop.fs.s3a.access.key", "test")
        .config("spark.hadoop.fs.s3a.secret.key", "test")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )

    spark.sql("CREATE DATABASE IF NOT EXISTS curated")

    spark.sql("""
    CREATE TABLE IF NOT EXISTS curated.orders (
      order_id INT,
      customer_id STRING,
      order_date DATE,
      status STRING,
      amount DOUBLE
    )
    USING parquet
    PARTITIONED BY (order_year INT, category STRING)
    LOCATION 's3a://de-lab/curated/orders_parquet/'
    """)

    # Register the partition folders that already exist in S3.
    spark.sql("MSCK REPAIR TABLE curated.orders")

    spark.sql("SELECT * FROM curated.orders ORDER BY order_id").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
EOF
```

Run the job. It uses the same packages as the other S3 jobs:

```bash
spark-submit \
  --master "local[2]" \
  --packages "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262" \
  jobs/create_orders_catalog_table.py
```

Important: the `CREATE TABLE` statement stores metadata only. It does not create Parquet files. Spark keeps this catalog for the length of the job, so the table is created and queried in the same run. A persistent metastore, such as the Glue Data Catalog in AWS, keeps the table between runs. The Parquet files are created by the Spark job and live in LocalStack S3 at:

```text
s3://de-lab/curated/orders_parquet/
```

The relationship is:

```text
LocalStack S3:
  s3://de-lab/curated/orders_parquet/
  actual Parquet data files

Spark SQL catalog (the lab's stand-in for the Glue Data Catalog):
  database: curated
  table: orders
  metadata pointing to the S3 location above
```

### When To Create The Table

Create the Glue table when:

- The curated S3 location is known.
- The file format is known, such as Parquet or CSV.
- The schema is stable enough to share with users.
- The partition columns are decided.
- You want Athena, Glue Spark, EMR, Redshift Spectrum, or Lake Formation to use the dataset by table name.

Do not rush to create a catalog table for temporary experiment output. For quick local or development tests, reading
directly from a path is fine:

```python
orders = spark.read.parquet("s3a://de-lab/curated/orders_parquet/")
```

Create a catalog table when the dataset becomes a shared, named, reusable data product.

### Can More Than One Table Point To The Same Location?

Technically, yes. You can create more than one Glue table pointing to the same S3 location.

Example:

```text
curated.orders
  location: s3://de-lab/curated/orders_parquet/

analytics.orders_for_bi
  location: s3://de-lab/curated/orders_parquet/
```

But use this carefully. Multiple tables over the same location can confuse users if the schemas, partition definitions,
or permissions differ.

Good reasons to create more than one table for the same location:

- You are exposing the same dataset through different databases for permission boundaries.
- You are testing a new schema definition before replacing the official table.
- You need a temporary table name for migration or validation.

Bad reasons:

- Different teams independently create duplicate table names without coordination.
- One table says the data is CSV and another says it is Parquet.
- One table defines partitions and another does not.
- One table has old columns and another has new columns over the same files.

Beginner rule:

```text
Prefer one official Glue table per curated dataset location.
Create extra tables for the same location only when there is a clear governance, testing, or migration reason.
```

### Partitions In The Data Catalog

Partitions are very important for data engineering interviews.

Physical S3 layout:

```text
s3://de-lab/curated/orders_parquet/order_year=2026/category=books/
s3://de-lab/curated/orders_parquet/order_year=2026/category=grocery/
s3://de-lab/curated/orders_parquet/order_year=2026/category=electronics/
```

Catalog table:

```text
table: curated.orders
partition keys: order_year, category
```

When a query filters on partition columns:

```sql
select *
from curated.orders
where order_year = 2026
  and category = 'books';
```

the query engine can skip unrelated folders. This is called partition pruning. It reduces data scanned and usually
improves performance and cost.

New partition folders must be known to the catalog. Common controlled ways to add them are:

- Add partitions through Glue APIs or ETL code.
- Run `MSCK REPAIR TABLE` in Athena for Hive-style partition folders.
- Use a table format such as Iceberg that manages table metadata differently.

Beginner warning: creating a Glue table with partition keys does not automatically mean every future S3 partition folder is visible to query engines.

Example:

```text
Glue table:
  curated.orders
  location: s3://de-lab/curated/orders_parquet/
  partition keys: order_year, category

Known catalog partitions:
  order_year=2026/category=books
  order_year=2026/category=grocery
```

Later, Spark writes a new folder:

```text
s3://de-lab/curated/orders_parquet/order_year=2027/category=books/
```

The files exist in S3, but Athena may not query that new partition until the catalog knows about it. A query like this may return no 2027 rows:

```sql
select *
from curated.orders
where order_year = 2027
  and category = 'books';
```

Fix it by adding the partition through controlled ETL/catalog code, or by running a repair command for Hive-style folders:

```sql
MSCK REPAIR TABLE curated.orders;
```

The exact command depends on the query engine and table format. The important idea is:

```text
S3 folder exists does not always mean Glue partition metadata exists.
```

### Register And Remove Partitions

Files in S3 are not enough for a query to see them. The query engine reads only the partitions that the catalog lists. A new folder such as `order_year=2027/` returns zero rows until its partition is registered. The query does not raise an error, so the problem is easy to miss.

**Register one partition.** Use the folder path as the `LOCATION`:

```sql
ALTER TABLE curated.orders ADD IF NOT EXISTS PARTITION (order_year=2027, category='books')
LOCATION 's3://de-lab/curated/orders_parquet/order_year=2027/category=books/'
```

**Register every missing partition.** Scan the table location and add each partition that is not in the catalog:

```sql
MSCK REPAIR TABLE curated.orders
```

`MSCK REPAIR TABLE` is fine for labs, backfills, and tables with a few partitions. It lists the whole table location and adds partitions one at a time, so it becomes slow when a table has thousands of partitions. For a scheduled pipeline, register each new partition right after the job writes it, with `ALTER TABLE ... ADD PARTITION` in Spark or Athena. In AWS Glue, use the `BatchCreatePartition` API, or run a Glue crawler on a schedule. Use `MSCK REPAIR TABLE` for catch-up work.

**Remove one partition.** Removing a partition from the catalog does not delete its files when the table is external. Those are two separate steps:

```sql
-- 1. Remove the catalog entry first.
ALTER TABLE curated.orders DROP IF EXISTS PARTITION (order_year=2027, category='books');
```

```bash
# 2. Then delete the files in S3.
lstk aws s3 rm s3://de-lab/curated/orders_parquet/order_year=2027/category=books/ --recursive
```

Drop the catalog entry first. If you delete the files first, queries can point at folders that no longer exist.

To delete the files from PySpark instead of the AWS CLI, use Hadoop's filesystem API through Spark. Run this in the same session that has the S3 settings:

```python
# 1. Remove the catalog entry first.
spark.sql("ALTER TABLE curated.orders DROP IF EXISTS PARTITION (order_year=2027, category='books')")

# 2. Delete the partition folder in S3 with Hadoop's filesystem API.
jvm = spark.sparkContext._jvm
hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

path = jvm.org.apache.hadoop.fs.Path("s3a://de-lab/curated/orders_parquet/order_year=2027/category=books")
fs = path.getFileSystem(hadoop_conf)
fs.delete(path, True)  # True = delete recursively
```

`spark.sparkContext._jvm` and `_jsc` are internal Spark APIs. They work in the PySpark versions in this guide, but they are not a public interface. I tested the same delete locally on a folder on disk; I have not run it against LocalStack S3.

**Remove stale entries.** If a folder was deleted but its catalog entry remains, Spark can remove the stale entry:

```sql
MSCK REPAIR TABLE curated.orders SYNC PARTITIONS;
```

Athena's `MSCK REPAIR TABLE` only adds partitions, so use `ALTER TABLE ... DROP PARTITION` there. In AWS Glue, use the `BatchDeletePartition` API or the Glue console.

I tested these Spark SQL commands on local files with Spark 4.0.1, using an external table. The check was: before `ADD PARTITION`, the 2027 query returned 0 rows; after it, the query returned 1 row. Dropping the partition left the files on disk. I have not tested these commands against LocalStack S3, Athena, or the Glue Data Catalog.

### When To Use Glue Data Catalog

Use Glue Data Catalog when:

- Data is stored in S3 and should be queried by Athena, Spark, EMR, Redshift Spectrum, or Lake Formation.
- Multiple teams need one shared table definition for the same dataset.
- You want SQL users to query S3 files as tables.
- You have partitioned data and want query engines to understand the partition columns.
- You want a central place to document dataset schema, file format, and S3 location.
- You want access control through Lake Formation or IAM-integrated AWS analytics tools.

You may not need it when:

- You are doing a tiny one-off local PySpark test.
- Your application needs OLTP-style row reads/writes; use a database instead.
- Your data is not meant to be discovered or queried by other AWS analytics tools.
- You are reading a single file path directly in a simple script.

### Data Catalog vs Actual Data

This distinction is critical:

```text
Glue Data Catalog = metadata
S3 = actual data files
```

If you create this catalog table:

```text
database: curated
table: orders
location: s3://de-lab/curated/orders_parquet/
```

you have not copied the data into Glue. You only told AWS:

```text
"There is a table called curated.orders, and its files live at this S3 path."
```

### Interview Explanation

Use this answer in interviews:

```text
AWS Glue Data Catalog is a central metadata repository for data lake tables. For S3-backed external tables, it stores the database name, table name, schema, partition keys, file format, and S3 location. The actual rows remain in S3. Data is usually ingested into S3 first, then a Glue external table is created so Athena, Glue Spark, EMR, Redshift Spectrum, and Lake Formation can discover and query the same dataset consistently.
```

## 28. Can Glue Do Create, Read, Update, Delete?

Short answer: yes for some meanings of CRUD, but not like an OLTP database.


| CRUD Meaning               | Glue Can Help? | Explanation                                                       |
| -------------------------- | -------------- | ----------------------------------------------------------------- |
| Create a dataset           | Yes            | Glue Spark writes files/tables to S3                              |
| Read a dataset             | Yes            | Glue Spark reads S3, JDBC, catalog tables                         |
| Update metadata            | Yes            | Glue Data Catalog APIs update databases/tables/partitions         |
| Delete metadata            | Yes            | Glue Data Catalog APIs delete databases/tables/partitions         |
| Update rows in CSV/Parquet | Indirectly     | Rewrite files/partitions or use Iceberg/Hudi/Delta                |
| Delete rows in CSV/Parquet | Indirectly     | Filter and rewrite, or use Iceberg/Hudi/Delta                     |
| OLTP row CRUD              | No             | Use a database such as PostgreSQL, MySQL, DynamoDB, or SQL Server |

Interview explanation:

```text
Glue is best for batch and streaming ETL, data lake processing, catalog metadata, and orchestration. It is not an OLTP database. For S3 data lakes, row-level update/delete semantics usually require a lakehouse table format such as Iceberg, Hudi, or Delta.
```

## 29. Common Interview Tasks And PySpark Patterns

Find top customers:

```python
orders.groupBy("customer_id").agg(F.sum("amount").alias("total_amount")).orderBy(
    F.col("total_amount").desc()
).show(10)
```

Find customers with no orders:

```python
customers.join(orders, "customer_id", "left_anti").show()
```

Find duplicate orders:

```python
orders.groupBy("order_id").count().where("count > 1").show()
```

Join and aggregate:

```python
orders.join(customers, "customer_id", "left").groupBy("state").agg(
    F.count("*").alias("order_count"),
    F.sum("amount").alias("total_amount"),
).show()
```

Latest record per key:

```python
w = Window.partitionBy("customer_id").orderBy(
    F.to_date("order_date").desc_nulls_last(), F.col("order_id").desc()
)
orders.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn").show()
```

Slowly changing dimension style current flag:

```python
customer_history = spark.createDataFrame(
    [("C001", "CA", "2026-01-01", 1), ("C001", "WA", "2026-02-01", 2),
     ("C002", "NY", "2026-01-05", 1)],
    "customer_id string, state string, effective_date string, version int",
)
w = Window.partitionBy("customer_id").orderBy(
    F.to_date("effective_date").desc_nulls_last(), F.col("version").desc()
)

current_customers = (
    customer_history
    .withColumn("rn", F.row_number().over(w))
    .withColumn("is_current", F.col("rn") == 1)
    .drop("rn")
)
current_customers.orderBy("customer_id", "effective_date").show()
```

This marks the latest version for each customer. If future-effective rows are present, filter to the reporting date before ranking to get the version that applies on that date.

## 30. What To Practice For The First Data Engineering Job

Practice until you can do these without copying:

- Read CSV, JSON, and Parquet.
- Define a schema.
- Clean column names and cast data types.
- Filter rows.
- Join fact and dimension data.
- Aggregate by date/category/customer.
- Use window functions for latest record per key.
- De-duplicate records.
- Write partitioned Parquet.
- Explain why Parquet is preferred over CSV for curated data.
- Explain why S3 files are not OLTP tables.
- Simulate update/delete by rewriting data.
- Use LocalStack S3 for local testing.
- Explain Glue Data Catalog, external tables, S3 locations, and partition metadata.
- On Databricks, read a Unity Catalog table, rerun a Delta MERGE, and resume an Auto Loader job with its checkpoint.

End every local Spark script with:

```python
spark.stop()
```
