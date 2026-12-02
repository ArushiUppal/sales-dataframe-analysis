# Sales Data Processing and Business Intelligence Using Spark DataFrames

Big Data Analytics, Assignment 2. PySpark 4.3.0 (needs Python 3.10+ and Java 17+).

## Files
- `data/sales_data.csv`: 20,015 synthetic sales rows (made up for this assignment, amounts in rupees). About 100 rows have deliberate defects and 15 are duplicates, so the cleaning task has real work to do.
- `src/generate_dataset.py`: creates the CSV (fixed random seed, so it is reproducible)
- `src/sales_analysis.py`: all analysis, written in PySpark
- `output/output.txt`: full program output, `output/summary.json`: key figures
- `screenshots/`: Spark UI (jobs, SQL queries, query plan, job DAG, optimized Parquet query)

## How to run
    pip install -r requirements.txt
    python src/generate_dataset.py     # optional, the CSV is already included
    python src/sales_analysis.py       # add --keep-ui to keep the Spark UI open at http://localhost:4040

## Data quality (Task 3: missing or invalid values)
| Problem | Rows |
|---|---|
| Missing ProductName / Category / StoreLocation | 12 / 10 / 8 |
| Missing QuantitySold / UnitPrice / TransactionDate | 15 / 10 / 6 |
| Quantity not a number / zero or negative | 8 / 10 |
| Price not a number / zero or negative | 5 / 6 |
| Impossible date (e.g. 2025-13-45) | 10 |
| Duplicate transaction IDs | 15 |

Treatment: rows with a missing or invalid value are **dropped**, not filled in, because a made-up
quantity, price or category would distort revenue. Duplicates are removed by `TransactionID`.
20,015 rows in, **19,900** kept. The CSV is first read as text and then converted with
`try_cast` / `try_to_date`, which turn bad values into NULL instead of crashing the job.

## Results
Revenue by category (Rs):

| Category | Revenue |
|---|---|
| Electronics | 195,781,981.32 |
| Home & Kitchen | 61,274,331.22 |
| Clothing | 39,542,001.10 |
| Stationery | 21,940,919.08 |
| Groceries | 13,664,599.89 |

Top five best-selling products by units sold:

| # | Product | Units |
|---|---|---|
| 1 | Cooking Oil 1L | 8,777 |
| 2 | Desk Lamp | 8,642 |
| 3 | Pen Pack | 8,616 |
| 4 | Sugar 1kg | 8,415 |
| 5 | T-Shirt | 8,308 |

Cheap items sell the most units, but Laptop, Tablet and Smartphone earn the most money
(see the second table in `output/output.txt`). Location-wise revenue is in the output file:
Mumbai is highest and Bengaluru lowest. **8,409** of 19,900 transactions exceed Rs 10,000.

## Task 5: RDD versus DataFrame
| | RDD | DataFrame |
|---|---|---|
| Data representation | Collection of Python objects or strings. Spark does not know what is inside | Rows with named, typed columns (a schema) |
| Optimization | None. Runs the functions in the order written | Catalyst optimizer rewrites the plan (see Task 7) |
| Execution | Python lambdas, so data is passed between the JVM and Python worker processes | Built-in expressions run inside the JVM with code generation (Tungsten) |
| Code | Parse lines, tuples, `reduceByKey` | `groupBy().agg()`, close to SQL |
| Best for | Unstructured data, custom low-level control | Structured and tabular data |

Measured here, for the same category revenue job read from the CSV (median of 5 runs):
RDD **320 ms**, DataFrame **521 ms**, and both return the same numbers.
The RDD was not slower here because this file is only 1.2 MB: the DataFrame pays a fixed
cost to build and optimize its plan, which only pays off on large data. Do not claim DataFrames are
always faster on small files; claim that they scale better because Spark can optimize them.

## Task 6: Spark UI, execution plan and DAG
- `screenshots/3_sql_plan_category_revenue.png`: the query plan from the SQL / DataFrame tab. Each box is
  an operator, and `Exchange` marks a shuffle. This query shows an `Exchange` for de-duplication, one for
  `groupBy(Category)` and one for `orderBy`.
- `screenshots/4_job_dag.png`: the job's DAG. Spark cuts it into **stages at each shuffle**. The grey stage was
  skipped because its shuffle output was already available from earlier work, which is normal Spark behaviour.
- In these screenshots the data comes from `InMemoryTableScan`, because the cleaned data is cached with `.cache()`.
  `output/output.txt` Task 6 shows the same query uncached (scan CSV, filter, project, aggregate, shuffle,
  sort), using `explain(mode="formatted")`.
- `AQEShuffleRead` appears because Adaptive Query Execution merges tiny shuffle partitions after seeing real sizes.
  `spark.sql.shuffle.partitions` is set to 8 instead of the default 200 for the same reason.

## Task 7: Lazy evaluation and optimization
**Lazy evaluation.** Defining `select`, `filter`, `groupBy` and `orderBy` ran no jobs: the job counter stayed at
77. Calling the action `show()` raised it to 80. Transformations only build a plan.
Because Spark sees the whole plan before running anything, it can optimize it.

**Optimization (Catalyst).** The query in Task 7b is deliberately written inefficiently (select seven columns,
then two separate filters, then select two columns). The plans in the output show Spark:
1. **Combining filters**: the two filters become a single `Filter` step.
2. **Column pruning**: only 3 columns (`ProductName`, `Category`, `TotalSales`) are read from the Parquet file,
   not all 8 (see `ReadSchema`).
3. **Predicate pushdown**: the conditions appear in `PushedFilters`, so the file reader can skip data early.
   (Parquet supports this; the CSV scans above show `PushedFilters: []` because the cleaning logic is not pushable.)
4. **Whole-stage code generation** (the `*(1)` marks): several operators compiled into one tight loop.

Other ideas worth knowing for viva: **Tungsten** (memory and CPU efficiency), **AQE** (re-planning at run time), and
**caching** (`.cache()` keeps the cleaned DataFrame in memory so it is not recomputed for every query).
