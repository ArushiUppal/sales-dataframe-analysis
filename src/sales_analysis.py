import json
import sys
import time
from datetime import datetime
from functools import reduce
from operator import add

from pyspark.sql import SparkSession, functions as F

CSV = "data/sales_data.csv"
PARQUET = "tmp/clean_sales.parquet"
COLS = ["TransactionID", "ProductName", "Category", "StoreLocation", "QuantitySold", "UnitPrice", "TransactionDate"]


def money(c):
    """Sum of a column as a plain 2-decimal number (avoids 1.95E8 style output)."""
    return F.round(F.sum(c), 2).cast("decimal(18,2)")


def header(title):
    print(f"\n========== {title} ==========", flush=True)


spark = (SparkSession.builder
         .appName("SalesDataAnalysis")
         .master("local[4]")                          # one machine, 4 worker threads
         .config("spark.sql.shuffle.partitions", "8")  # default of 200 is far too many for 20k rows
         .getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("WARN")
summary = {}


def step(description):
    """Label the next job(s) so they are easy to find in the Spark UI."""
    sc.setJobDescription(description)


def load_typed(path=CSV):
    """Read the CSV (every column as text), then convert to proper types.
    try_cast / try_to_date return NULL for bad values instead of failing the whole job."""
    raw = spark.read.option("header", True).csv(path)
    typed = raw.select(
        *[F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))).alias(c) for c in COLS[:4]],
        F.expr("try_cast(trim(QuantitySold) as int)").alias("QuantitySold"),
        F.expr("try_cast(trim(UnitPrice) as double)").alias("UnitPrice"),
        F.expr("try_to_date(trim(TransactionDate), 'yyyy-MM-dd')").alias("TransactionDate"),
    )
    return raw, typed


def clean(typed):
    ok = reduce(lambda a, b: a & b, [F.col(c).isNotNull() for c in COLS]) & (F.col("QuantitySold") > 0) & (F.col("UnitPrice") > 0)
    return typed.filter(ok).dropDuplicates(["TransactionID"])


# ---------------------------------------------------------------- Task 2
header("Task 2: load the CSV as a DataFrame")
step("Task 2: load CSV and read header")
raw, typed = load_typed()
print("Raw schema (CSV reader with no type inference: everything is text, so bad values cannot break the load):")
raw.printSchema()

# ---------------------------------------------------------------- Task 3
header("Task 3a: schema and structure")
print("Typed schema used for the analysis:")
typed.printSchema()
step("Task 3a: row count")
total_rows = raw.count()
print(f"Rows: {total_rows}   Columns: {len(raw.columns)}")
step("Task 3a: sample rows")
raw.show(5, truncate=False)

header("Task 3b: missing or invalid values")
step("Task 3b: data quality checks")
q = raw.selectExpr(
    "count(*) as total_rows",
    "count(distinct TransactionID) as distinct_ids",
    *[f"sum(case when {c} is null or trim({c}) = '' then 1 else 0 end) as missing_{c}" for c in COLS],
    "sum(case when trim(QuantitySold) <> '' and try_cast(trim(QuantitySold) as int) is null then 1 else 0 end) as invalid_qty_not_a_number",
    "sum(case when try_cast(trim(QuantitySold) as int) <= 0 then 1 else 0 end) as invalid_qty_zero_or_negative",
    "sum(case when trim(UnitPrice) <> '' and try_cast(trim(UnitPrice) as double) is null then 1 else 0 end) as invalid_price_not_a_number",
    "sum(case when try_cast(trim(UnitPrice) as double) <= 0 then 1 else 0 end) as invalid_price_zero_or_negative",
    "sum(case when trim(TransactionDate) <> '' and try_to_date(trim(TransactionDate), 'yyyy-MM-dd') is null then 1 else 0 end) as invalid_date",
).first().asDict()
q["duplicate_rows"] = q["total_rows"] - q["distinct_ids"] - q["missing_TransactionID"]
for k, v in q.items():
    if k not in ("total_rows", "distinct_ids"):
        print(f"{k:<36}{v:>6}")

sales = (clean(typed)
         .withColumn("TotalSales", F.round(F.col("QuantitySold") * F.col("UnitPrice"), 2))
         .cache())
step("Task 3b: clean and cache (keeps only valid, de-duplicated rows)")
clean_rows = sales.count()
print(f"\nRows removed (missing, invalid or duplicate): {total_rows - clean_rows}")
print(f"Clean rows kept: {clean_rows}")
summary.update(total_rows=total_rows, clean_rows=clean_rows, issues={k: int(v) for k, v in q.items()})

header("Task 3c: total sales amount for each transaction (Quantity x Unit Price)")
step("Task 3c: total per transaction")
sales.select("TransactionID", "ProductName", "QuantitySold", "UnitPrice", "TotalSales").orderBy("TransactionID").show(10)

header("Task 3d: total revenue by product category")
cat_rev = (sales.groupBy("Category")
           .agg(money("TotalSales").alias("TotalRevenue"), F.count("*").alias("Transactions"))
           .orderBy(F.desc("TotalRevenue")))
step("Q: Revenue by category")
cat_rev.show(truncate=False)
summary["category_revenue"] = {r.Category: float(r.TotalRevenue) for r in cat_rev.collect()}

header("Task 3e: top five best-selling products")
by_product = (sales.groupBy("ProductName")
              .agg(F.sum("QuantitySold").alias("UnitsSold"), money("TotalSales").alias("Revenue")))
step("Q: Top 5 products by units sold")
top5 = by_product.orderBy(F.desc("UnitsSold"), F.desc("Revenue"), "ProductName").limit(5)
top5.show(truncate=False)
summary["top5_units"] = [[r.ProductName, int(r.UnitsSold)] for r in top5.collect()]
print("For comparison, top five by revenue (cheap items sell most units; expensive items earn most money):")
step("Q: Top 5 products by revenue")
by_product.orderBy(F.desc("Revenue"), "ProductName").limit(5).show(truncate=False)

header("Task 3f: location-wise revenue")
loc_rev = (sales.groupBy("StoreLocation")
           .agg(money("TotalSales").alias("TotalRevenue"), F.count("*").alias("Transactions"))
           .orderBy(F.desc("TotalRevenue")))
step("Q: Revenue by store location")
loc_rev.show(truncate=False)
summary["location_revenue"] = {r.StoreLocation: float(r.TotalRevenue) for r in loc_rev.collect()}

header("Task 3g: transactions with total sales above Rs 10,000")
high = sales.filter(F.col("TotalSales") > 10000)
step("Q: Transactions above 10000")
n_high = high.count()
print(f"Transactions above Rs 10,000: {n_high} of {clean_rows}")
high.select("TransactionID", "ProductName", "StoreLocation", "QuantitySold", "UnitPrice", "TotalSales") \
    .orderBy(F.desc("TotalSales"), "TransactionID").show(10)
summary["high_value_count"] = n_high

# ---------------------------------------------------------------- Task 4
header("Task 4: grouping, aggregation, sorting and filtering")
print("Monthly revenue:")
step("Task 4: monthly revenue")
(sales.groupBy(F.month("TransactionDate").alias("Month"))
 .agg(money("TotalSales").alias("Revenue"), F.count("*").alias("Transactions"))
 .orderBy("Month").show(12))

print("Category and location pairs with an average ticket above Rs 5,000 (a HAVING-style filter), best first:")
step("Task 4: category x location, avg ticket above 5000")
(sales.groupBy("Category", "StoreLocation")
 .agg(money("TotalSales").alias("Revenue"), F.round(F.avg("TotalSales"), 2).alias("AvgTicket"))
 .filter(F.col("AvgTicket") > 5000)
 .orderBy(F.desc("Revenue")).show(8))

print("The same category revenue query written as SQL gives an identical result:")
sales.createOrReplaceTempView("sales")
sql_cat = spark.sql("""SELECT Category, CAST(ROUND(SUM(TotalSales), 2) AS DECIMAL(18,2)) AS TotalRevenue, COUNT(*) AS Transactions
                       FROM sales GROUP BY Category ORDER BY TotalRevenue DESC""")
step("Task 4: category revenue via SQL")
print("Rows that differ between DataFrame API and SQL versions:", cat_rev.exceptAll(sql_cat).count())

# ---------------------------------------------------------------- Task 5
header("Task 5: RDD versus DataFrame (same job: revenue per category from the raw CSV)")


def parse(line):
    f = [x.strip() for x in line.split(",")]
    if len(f) != 7 or not all(f[:4]) or not f[6]:
        return None
    try:
        qty, price = int(f[4]), float(f[5])
        datetime.strptime(f[6], "%Y-%m-%d")
    except ValueError:
        return None
    if qty <= 0 or price <= 0:
        return None
    return f[0], (f[2], qty * price)


def rdd_category_revenue():
    return (sc.textFile(CSV)
            .filter(lambda l: not l.startswith("TransactionID"))
            .map(parse).filter(lambda x: x is not None)
            .reduceByKey(lambda a, b: a)                 # de-duplicate by transaction ID
            .map(lambda kv: kv[1])
            .reduceByKey(add)
            .collect())


def df_category_revenue():
    _, t = load_typed()
    return (clean(t).groupBy("Category")
            .agg(F.sum(F.col("QuantitySold") * F.col("UnitPrice")).alias("rev")).collect())


def timed(fn, desc, runs=5):
    fn()                                                  # warm-up, not counted
    times, out = [], None
    for _ in range(runs):
        step(desc)
        t0 = time.perf_counter()
        out = fn()
        times.append((time.perf_counter() - t0) * 1000)
    times.sort()
    return times[len(times) // 2], out


rdd_ms, rdd_out = timed(rdd_category_revenue, "RDD: revenue by category")
df_ms, df_out = timed(df_category_revenue, "DataFrame: revenue by category")
rdd_res = {k: round(v, 2) for k, v in rdd_out}
df_res = {r.Category: round(r.rev, 2) for r in df_out}
same = rdd_res.keys() == df_res.keys() and all(abs(rdd_res[k] - df_res[k]) < 0.5 for k in rdd_res)
print(f"{'Approach':<12}{'Median time (ms, 5 runs)':>26}")
print(f"{'RDD':<12}{rdd_ms:>26.0f}")
print(f"{'DataFrame':<12}{df_ms:>26.0f}")
print(f"Both give the same category revenue: {same}")
summary.update(rdd_ms=round(rdd_ms), df_ms=round(df_ms), rdd_df_match=same)

# ---------------------------------------------------------------- Task 6
header("Task 6: execution plan for the category revenue query (explain)")
print("Plan for the same query run straight from the CSV (without the cache), in the compact 'formatted' layout.")
print("Read the numbered tree from the bottom up: scan -> filter -> project -> aggregate (dedupe) -> project ->")
print("partial aggregate -> Exchange (shuffle) -> final aggregate -> Exchange -> sort.\n(AQE = Adaptive Query Execution; it re-plans using real statistics once a shuffle stage finishes.)\n")
sales.unpersist()   # otherwise Spark swaps in the cached copy and the plan would start from the cache
_, t6 = load_typed()
(clean(t6).withColumn("TotalSales", F.round(F.col("QuantitySold") * F.col("UnitPrice"), 2))
 .groupBy("Category").agg(money("TotalSales").alias("TotalRevenue"), F.count("*").alias("Transactions"))
 .orderBy(F.desc("TotalRevenue"))).explain(mode="formatted")

# ---------------------------------------------------------------- Task 7
header("Task 7a: lazy evaluation")
tracker = sc.statusTracker()
jobs_now = lambda: len(tracker.getJobIdsForGroup())      # jobs started so far, in this application
before = jobs_now()
step("Task 7a: lazy chain")
chain = (sales.select("ProductName", "Category", "TotalSales")
         .filter(F.col("Category") == "Electronics")
         .groupBy("ProductName").agg(money("TotalSales").alias("Revenue"))
         .orderBy(F.desc("Revenue")))
print(f"Jobs run before defining 4 transformations (select, filter, groupBy, orderBy): {before}")
print(f"Jobs run after defining them:                                                   {jobs_now()}   <- nothing executed")
chain.show()
print(f"Jobs run after calling the action show():                                       {jobs_now()}")
summary["lazy_jobs"] = [before, jobs_now()]

header("Task 7b: how Spark optimizes a DataFrame query (Catalyst)")
sales.write.mode("overwrite").parquet(PARQUET)
inefficient = (spark.read.parquet(PARQUET)
               .select("TransactionID", "ProductName", "Category", "StoreLocation", "QuantitySold", "UnitPrice", "TotalSales")
               .filter(F.col("Category") == "Electronics")
               .filter(F.col("TotalSales") > 10000)
               .select("ProductName", "TotalSales"))
print("Query as written: select 7 columns -> filter Category -> filter TotalSales -> select 2 columns.")
print("Compare the four plans below. In the optimized and physical plans the two filters are merged,")
print("pushed into the file scan (PushedFilters), and only the columns needed are read (ReadSchema).\n")
inefficient.explain(mode="extended")
step("Task 7b: optimized query")
print("Rows returned:", inefficient.count())

with open("output/summary.json", "w") as f:
    json.dump(summary, f, indent=1)

if "--keep-ui" in sys.argv:
    print(f"\nSpark UI: {sc.uiWebUrl}  (press Enter to exit)", flush=True)
    try:
        input()
    except EOFError:
        pass
spark.stop()
