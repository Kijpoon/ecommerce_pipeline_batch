# E-commerce Batch Pipeline on Databricks

A config-driven batch pipeline that follows the **medallion architecture** (Bronze → Silver → Gold) on Databricks, Delta Lake and PySpark.

It ingests e-commerce data (`orders`, `order_items`, `products`), quarantines bad records with the reasons they failed, keeps change history with **SCD Type 2**, and publishes a **star schema** for analytics. New datasets are onboarded by adding a row to a config table, so the same Bronze and Silver notebooks serve every dataset.

> This is the **batch** half of a two-project portfolio. A companion **streaming** project covers the same domain with Auto Loader and Structured Streaming.

---

## Architecture

```mermaid
flowchart LR
    SRC["📄 Source files<br/>orders.csv<br/>order_items.csv<br/>products.csv"]
    LAND["📂 Landing (Volume)<br/>source/&lt;dataset&gt;/<br/>ingest_date=YYYY-MM-DD/"]
    CFG[("⚙️ config_table<br/>path · format · options<br/>schema · keys")]

    subgraph BRONZE["🥉 BRONZE · raw"]
        B["&lt;dataset&gt;_bronze<br/>• all columns as raw strings<br/>• file lineage metadata<br/>• overwrite + replaceWhere<br/>&nbsp;&nbsp;by _ingest_date"]
    end

    subgraph SILVER["🥈 SILVER · cleaned & conformed"]
        S["&lt;dataset&gt;_silver<br/>• typed columns<br/>• hash_key / hash_value<br/>• SCD Type 2 history"]
        BAD["&lt;dataset&gt;_bad_record<br/>• quarantined rows<br/>• array of failure reasons"]
    end

    subgraph GOLD["🥇 GOLD · business-ready"]
        F["fact_sales"]
        DP["dim_product"]
        DD["dim_date"]
    end

    USE["📊 BI / SQL analytics"]

    SRC --> LAND --> B
    CFG -. drives .-> B
    CFG -. drives .-> S
    B -->|"DQ passed"| S
    B -->|"DQ failed"| BAD
    S -->|"DQ gate<br/>warn / fail"| F & DP & DD
    F & DP & DD --> USE

    classDef bronze fill:#f3e0cc,stroke:#a0522d,color:#000
    classDef silver fill:#eceff1,stroke:#78909c,color:#000
    classDef gold fill:#fff4c2,stroke:#c9a400,color:#000
    classDef quarantine fill:#fde2e2,stroke:#c0392b,color:#000
    class B bronze
    class S silver
    class BAD quarantine
    class F,DP,DD gold
```

| Layer | Purpose | Tables |
|---|---|---|
| 🥉 **Bronze** | Keep the data exactly as the source sent it, plus where and when it came from | `orders_bronze`, `order_items_bronze`, `products_bronze` |
| 🥈 **Silver** | Validate, cast types, quarantine bad rows, track history (SCD2) | `<dataset>_silver`, `<dataset>_bad_record` |
| 🥇 **Gold** | Star schema modeled for analytics questions | `fact_sales`, `dim_product`, `dim_date` |

---

## Repository structure

```
.
├── _ddl.py                      # Step 1–2: schema, volumes, file landing helpers
├── register_fw.py               # Step 3: config_table DDL + RegisterConfig (onboard datasets)
├── init_pipeline_batch.py       # Step 4: builds the dataset list for the Job's for-each tasks
├── fw.py                        # Framework: BronzeLayer, SilverLayer, SCD2 helpers
├── bronze/
│   └── bronze_fw_clsmethod.py   # Step 5: Bronze task (params: pipeline_name, process_date)
├── silver/
│   └── silver_fw_clsmethod.py   # Step 6–7: Silver task (param: pipeline_name)
├── gold/
│   └── gold.py                  # Step 8–9: star schema + DQ gate
├── run_process.py               # Manual runner for debugging (dbutils.notebook.run)
└── file_to_volume/              # Sample source data
```

---

## Step-by-step

### Step 1 — Create the schema and volumes

**Notebook:** `_ddl.py`

Creates the Unity Catalog objects the pipeline needs:

- Schema `workspace.ecommerce_batch`
- Volume `file_folder` — a staging area for incoming files
- Volume `source` — the landing area the Bronze layer reads from

### Step 2 — Land the source files in date folders

**Notebook:** `_ddl.py`

Two helpers move a file through the landing area:

1. `copy_file_to_volume(file_name)` copies a file from the repo's `file_to_volume/` folder into the `file_folder` volume.
2. `copy_file_to_ingest_folder(file_name)` copies it into a **date-partitioned** folder:

```
/Volumes/workspace/ecommerce_batch/source/
├── orders/ingest_date=2026-12-06/orders.csv
├── order_items/ingest_date=2026-12-06/order_items.csv
└── products/ingest_date=2026-12-06/products.csv
```

Each day's delivery lives in its own folder. This is what lets the Bronze layer load one day at a time and re-run a day safely (Step 5).

### Step 3 — Register each dataset in the config table

**Notebook:** `register_fw.py`

Each dataset is one row in `workspace.ecommerce_batch.config_table`:

| Column | Example | Used for |
|---|---|---|
| `pipeline_name` | `orders` | Dataset identifier passed to every task |
| `base_path` | `/Volumes/workspace/ecommerce_batch/source/orders` | Dataset folder; date partitions live underneath |
| `file_format` | `csv` | Reader format |
| `header`, `delimiter` | `true`, `,` | CSV reader options (defaults are applied when empty) |
| `table_name` | `workspace.ecommerce_batch.orders` | Prefix for the `_bronze`, `_silver` and `_bad_record` tables |
| `schema_detail` | `{"id": "int", "total": "decimal(18,2)"}` | Target types, used for validation and casting in Silver |
| `keys` | `["id"]` | Business key for null-key checks, duplicate checks and SCD2 |
| `write_mode` | `overwrite` | Bronze write mode (combined with `replaceWhere`) |

`RegisterConfig.from_file(...)` builds the row from a file name and `merge_to_table()` **upserts** it (`MERGE` on `pipeline_name`). Re-registering a dataset updates its config instead of duplicating it.

**Onboarding a new dataset is a data change, not a code change.**

### Step 4 — Build the list of datasets to process

**Notebook:** `init_pipeline_batch.py`

The first task of the Databricks Job. It reads every registered dataset from `config_table` and publishes two task values:

- `pipeline_lists` — the datasets for the for-each tasks to iterate over
- `path_exists` — consumed by the `check_if_exists` condition task

### Step 5 — Bronze: idempotent, date-partitioned ingestion

**Notebook:** `bronze/bronze_fw_clsmethod.py` → `BronzeLayer` in `fw.py`

1. `BronzeLayer.from_config_table(pipeline_name, process_date)` loads the dataset's config.
2. `read_from_path()` reads that date's folder:
   - All columns stay **raw strings**. Nothing is cast or dropped at ingestion.
   - CSV defaults are applied when options are empty (`header=true`, `delimiter=,`). Header and delimiter are rejected for Parquet and JSON.
   - Lineage columns are added: `_load_dt`, `_load_dttm`, `_ingest_date`, `_file_name`, `_file_path`, `_file_size`, `_file_mod`.
3. `load_to_bronze_table()` writes with **`overwrite` + `replaceWhere "_ingest_date = '<process_date>'"`**.

**Why `replaceWhere`:** re-running a day replaces only that day's partition. Re-runs never create duplicates and never touch other days. An earlier version used `append` (duplicates on every re-run) and then a `MERGE` upsert (rows with a null key were re-inserted on every run because `NULL = NULL` never matches).

### Step 6 — Silver: data quality and quarantine

**Notebook:** `silver/silver_fw_clsmethod.py` → `SilverLayer` in `fw.py`

1. `read_and_add_sk()` reads Bronze and gives every row a surrogate `_sk`.
2. Four checks run, each one tagging the row with a reason:

| Check | Rule | Reason tag |
|---|---|---|
| Invalid type | Value must match a regex for its declared type (`int`, `double`, `boolean`, `timestamp`, `decimal(18,2)`) | `_is_<col>_invalid` |
| Null key | Business key columns must not be null | `_is_<key>_null` |
| Row duplicate | Fully identical rows: keep the first, flag the rest | `_row_duplicate` |
| Key duplicate | Same business key with different values | `_key_duplicate` |

3. `get_all_bad_record()` combines the results. A row that fails several checks keeps **all** of its reasons in one array.
4. `load_bad_record()` appends the failing rows to `<dataset>_bad_record`. Nothing is dropped silently.

### Step 7 — Silver: casting and SCD Type 2

1. `get_final_result()` casts the clean rows to the types in `schema_detail`. Timestamps are parsed against several source formats (`d/M/yyyy H:mm`, `MMM d, yyyy H:mm`, ISO 8601, `yyyy-MM-dd`) with `try_to_timestamp` + `coalesce`.
2. Every row gets `hash_key = xxhash64(keys)` and `hash_value = xxhash64(all columns)`.
3. `load_to_silver_layer()` writes:
   - **First run:** the whole result as the initial load.
   - **Later runs:** each incoming row is classified, then applied in a single Delta `MERGE`.

| Incoming row | Action |
|---|---|
| New `hash_key` | Insert with `end_date = 9000-12-31` |
| Same key, different `hash_value` | Close the current version (`end_date = current_date()`) and insert the new one |
| Same key, same `hash_value` | No change |

The single `MERGE` uses the **merge-key trick**: changed rows appear twice in the source, once with `merge_key = hash_key` (matches and closes the old version) and once with `merge_key = NULL` (never matches, so it is inserted as the new version).

### Step 8 — Gold: build the star schema

**Notebook:** `gold/gold.py`

**Grain of `fact_sales`: one row per order item.**

| Table | Built from | Notes |
|---|---|---|
| `fact_sales` | `order_items_silver` + `orders_silver` | Current SCD2 rows only (`end_date = 9000-12-31`), so changed orders are not double-counted. `order_id` stays in the fact as a degenerate dimension. |
| `dim_product` | `products_silver` | Current product attributes, plus inferred and unknown members (below) |
| `dim_date` | Generated | One row per day between the first and last order; `date_key = yyyyMMdd` |

Measures and labels in `fact_sales`:

- `sales_amount = quantity × unit_price`
- `sales_status`: `valid`, `missing_order`, `invalid_quantity`, `invalid_unit_price`, `missing_data`. Analysts filter explicitly instead of losing rows.
- `sales_category`: `low` / `medium` / `high` by sales amount

Handling products that are missing from the product master:

- **Inferred member:** an order item that references a product id not in `dim_product` gets an `"Unknown product #<id>"` row with `is_inferred = true`. Revenue stays attributable to the product id instead of disappearing in a join.
- **Unknown member (`-1`):** catches order items with no product id at all.

### Step 9 — Gold: data quality gate

Before writing, the share of order items that point at inferred products is checked against two thresholds:

| Inferred-product ratio | Result |
|---|---|
| ≤ 1% | Pass |
| > 1% | Warning is logged; the job continues |
| > 15% | Fail threshold: the source has degraded |

A known, accepted data gap should not break the job, but a sudden degradation should be visible.

### Step 10 — Orchestrate with a Databricks Job

```
init_pipeline_batch → check_if_exists → bronze (for-each) → silver (for-each) → gold
```

- The for-each tasks iterate over `pipeline_lists` and pass `pipeline_name` to the **same** parameterized notebook. One notebook serves every dataset.
- The Bronze task also receives `process_date` (for example `{{job.start_time.iso_date}}`).
- For debugging without the Job, `run_process.py` runs Bronze and Silver for each dataset with `dbutils.notebook.run`.

### Step 11 — Verify

**Idempotency:** run Bronze twice for the same `process_date`. The row count for that `_ingest_date` must not change.

```sql
SELECT _ingest_date, COUNT(*) AS rows
FROM workspace.ecommerce_batch.orders_bronze
GROUP BY _ingest_date;
```

**Quarantine:** see why rows were rejected.

```sql
SELECT reason, COUNT(*) AS rows
FROM workspace.ecommerce_batch.products_bad_record
GROUP BY reason;
```

**Gold:** monthly revenue by product.

```sql
SELECT d.year, d.month, p.product_name, ROUND(SUM(f.sales_amount), 2) AS revenue
FROM workspace.ecommerce_batch.fact_sales  f
JOIN workspace.ecommerce_batch.dim_date    d ON f.order_date_key = d.date_key
JOIN workspace.ecommerce_batch.dim_product p ON f.product_id     = p.product_id
WHERE f.sales_status = 'valid' AND NOT p.is_inferred
GROUP BY ALL
ORDER BY d.year, d.month, revenue DESC;
```

---

## Data quality finding: a debugging story

The first version of the gold DQ check **failed**: 9.1% of order items (9,153 of 100,780) pointed at products missing from `dim_product`.

Instead of raising the threshold, I traced the data **layer by layer**:

| Layer | Rows | Max id |
|---|---|---|
| `products.csv` | 405 | 405 |
| Bronze | 405 | (string column) |
| Silver | 380 | 405 |

| Cause | Order-item rows | Distinct products |
|---|---|---|
| 25 products have a **null `id` in the source file**, so Silver correctly quarantined them | 8,659 (8.6%) | 25 |
| Product ids **not present in the source file at all** | 494 (0.5%) | 376 |

**What I learned**

- The pipeline was behaving correctly. The problem was **source data quality**: a product row without a key cannot be joined, but its order items still carry the product id.
- Rejecting one *master-data* row removed sales from thousands of *transaction* rows. Master data needs different DQ handling from transactional data.
- The fix was **inferred members** (revenue stays attributable per product) plus the **warn / fail** thresholds. In production, the issue would also be escalated to the source owner.

---

## Design decisions

| Decision | Why |
|---|---|
| Config table instead of one notebook per dataset | Onboarding is a data change; one tested code path for all datasets |
| Bronze keeps raw strings | Never lose data at ingestion; type problems are detected and explained in Silver instead of failing the load |
| `overwrite` + `replaceWhere` by `_ingest_date` in Bronze | Re-runs and backfills are idempotent without a `MERGE` on keys that are not clean yet |
| Quarantine with reasons instead of dropping | Bad data stays auditable and fixable; one row can carry several reasons |
| Hash-based SCD2 | One comparison (`hash_value`) detects any column change; history is queryable by date range |
| Inferred members instead of one `-1` bucket | Hundreds of missing product ids would otherwise collapse into a single unknown row |
| Warn / fail thresholds | A known gap stays visible without blocking the job; a sudden degradation stops it |
| Full overwrite in Gold | Tables are small enough to rebuild quickly, and a rebuild is always correct |

---

## Roadmap

- [ ] Build the Bronze read path and `_ingest_date` from `process_date` instead of today's date, so backfills of past dates work end to end
- [ ] Read all files in a date folder instead of `<pipeline_name>.<format>`
- [ ] Incremental Silver reads by `_ingest_date` (Bronze uses `overwrite`, so Silver currently reads the full Bronze snapshot and relies on SCD2 to skip unchanged rows)
- [ ] Validate `schema_detail` types at registration time (fail fast on unsupported types)
- [ ] Grain-uniqueness and row-count reconciliation checks in the Gold DQ gate
- [ ] Liquid clustering on Silver (`id`, `end_date`) and `fact_sales` (`order_date`, `product_id`)
- [ ] Unity Catalog grants per role (analysts read Gold only; engineers write Bronze/Silver)
- [ ] Persist DQ metrics per run to a `dq_results` table
- [ ] Unit tests for the framework classes

---

## Tech stack

Databricks · Delta Lake · PySpark · Spark SQL · Unity Catalog (Volumes) · Databricks Jobs (for-each, condition tasks, task values)
