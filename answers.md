# Lab 12 – Part B answers

## Q1 pandas -> SQL (stg_sales.sql)
- to_datetime(errors="coerce") -> `try_cast(trim(order_date) as date)`
  try_cast returns NULL instead of crashing when the text is not a valid date (e.g. "not-a-date").
- fillna(0) -> `coalesce(try_cast(trim(quantity) as integer), 0)`
  if quantity is empty/unreadable it becomes 0 (e.g. order 1243 has an empty quantity).
- drop_duplicates(order_id) -> `qualify row_number() over (partition by order_id order by _source_file desc) = 1`
  numbers the copies of each order_id and keeps only copy #1.
- drop negative quantity -> `where quantity >= 0` (last line of stg_sales.sql)

## Q2 Where did 3 rows go?
raw = 244, staging = 242, fact = 241
- order_id 1011 : duplicate (appears twice) -> removed by `qualify row_number() ... = 1` in stg_sales.sql
- order_id 1241 : negative quantity (-1) -> removed by `where quantity >= 0` in stg_sales.sql
- order_id 1242 : bad date ("not-a-date" -> NULL) -> removed by `where order_date is not null` in fact_sales.sql

## Q3 Why is it a WARN?
Test: `not_null` on column `order_date` of `stg_sales` (severity: warn in staging/schema.yml).
Order 1242 has an unreadable date, so order_date is NULL in staging and the test complains.
But fact_sales already filters that row out, so the star schema and the report are still correct.
Stopping the whole daily pipeline for one bad source row would be worse than the problem itself,
so dbt only *reports* it (warn) so someone can fix the source data. An error would stop the pipeline.

## Q4 How does dbt know the build order?
Models never say "build X first". Instead they reference each other with `{{ ref('model') }}`
and `{{ source('raw', 'table') }}`. Before running, dbt reads every ref()/source() in all models
and builds a dependency graph (DAG): fact_sales uses ref('stg_sales'), so stg_sales must be built first;
stg_sales uses source('raw','sales'), so raw.sales must already exist.
dbt then runs the models in that order automatically. The lineage graph in `make docs` shows this graph.

# Part C – Airflow

## What I saw
- 5 tasks ran in order and turned green: check_source_files -> extract_load -> dbt_run -> dbt_test -> report
- report log: the monthly revenue table per ym and category
- `extract_load` returns its row counts as an XCom. The original files contain 20 customers,
  10 products and 244 sales rows

## Schedule
`schedule="@daily"` -> runs once a day at 00:00 (cron `0 0 * * *`), timezone Asia/Jakarta.
`catchup=False` -> it does NOT go back and run every missed day since start_date (2026-01-01).

## Retries
`default_args = {"retries": 1, "retry_delay": timedelta(seconds=20)}`
-> if a task fails, Airflow waits 20 s and tries it once more (good for temporary problems).
`dbt_test` sets `retries=0` because a failed data test will not fix itself — retrying bad data
gives the same failure, so it should fail immediately and alert someone.

## Task order
`loaded = extract_load(check_source_files())` -> passing the result creates the dependency
`loaded >> dbt_run >> dbt_test >> report()` -> `>>` means "run left, then right".
Exercise 6 later added `>> export_csv()` to the end.

## Task types
- `@task` = a Python function as a task (check_source_files, extract_load, report)
- `BashOperator` = a shell command as a task (dbt_run, dbt_test)
- a value a task `return`s is saved as an XCom so other tasks / the UI can read it

# Part D – Automation scenarios

## Scenario 1 – new data
After `make new-day` (sales_2024_07.csv) and a new trigger, 2024-07 appears in the report.
No code was changed: extract_load reads every `sales_*.csv`, so new files are picked up automatically.

## Scenario 2 – bad data
- Red task: `dbt_test`. Failing test: `relationships` on `fact_sales.customer_id` -> `dim_customer.customer_id`
  (customer_id 999 does not exist in dim_customer = an orphan row).
- Not run: `report` and `export_csv` (both upstream_failed). Good, because the report would otherwise show numbers
  built on bad data. The pipeline stops and someone gets alerted instead.

## Discussion
Yes. `dbt_run` finished before `dbt_test` started, and the failed `relationships` test found
1 row in `fact_sales` whose customer does not exist. The bad row had already been written.

Using one `dbt build` with only the current test is not enough. The test is on `fact_sales`, so the
bad row is written before the test fails. dbt then skips only `mart_sales_region_month` and
`mart_top_customers`, because they depend on both tables used by the test (`fact_sales` and `dim_customer`).

Adding a `relationships` test on `stg_sales` and running one `dbt build` is not enough either.
The test uses `stg_sales` and `stg_customers`, but `fact_sales` depends only on `stg_sales`,
so dbt does not make `fact_sales` wait for that test.

Proposed fix (not added to this pipeline): add an error-level `relationships` test on
`stg_sales.customer_id` -> `stg_customers`, then build staging and marts in two steps:

```bash
dbt build --select staging --profiles-dir . && dbt build --select marts --profiles-dir .
```

(Run from the `dbt/` folder.) If a staging test fails with an error, `&&` stops the marts step,
so the bad row does not reach `fact_sales`. The row is still in `raw` and visible in the `stg_sales` view.
