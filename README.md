# Zomato AI Data Pipeline

An end-to-end ELT pipeline on the modern data stack, with an AI layer on top.

**CSV → S3 → Snowflake → dbt → Airflow → OpenAI → Streamlit**

Raw food-delivery data lands in S3, gets loaded into Snowflake, cleaned and modelled with dbt, orchestrated as a daily Airflow DAG, and then enriched by an LLM. Three Streamlit apps sit at the end so you can ask questions of the data in plain English.

---

## What gets built

| Layer | Where | What's in it |
|---|---|---|
| Source | 7 CSVs | users, restaurants, food, menu, orders, order_items, reviews |
| Lake | S3 `raw/<table>/` | Files as uploaded |
| Raw | `ZOMATO.RAW` | `COPY INTO` straight from S3, nothing cleaned |
| Staging | `ZOMATO.STAGING` | Cast, renamed, junk rows filtered. Views |
| Marts | `ZOMATO.MARTS` | Facts, dimensions, aggregates. Tables |
| AI | `ZOMATO.AI` | Sentiment, topic and key issue per review |
| Orchestration | Airflow 3 on Docker | One daily DAG runs all of it |

---

## Tech stack

AWS S3 · Snowflake · dbt · Apache Airflow 3 · Docker · OpenAI (`gpt-4o-mini`, `text-embedding-3-small`) · Streamlit · Python

---

## Repository structure

```
.
├── snowflake/                    # setup scripts, run in order
│   ├── 01_setup.sql                  warehouse, database, schemas, role
│   ├── 02_storage_integration.sql    S3 ↔ Snowflake trust
│   ├── 03_stage_and_formats.sql      external stage + CSV format
│   ├── 04_raw_tables.sql             RAW table DDL
│   └── 05_copy_into.sql              load from S3
├── zomato/                       # dbt project
│   ├── models/staging/
│   ├── models/marts/
│   ├── macros/
│   ├── snapshots/
│   └── tests/
├── airflow/                      # Dockerized Airflow 3
│   ├── dags/zomato_batch.py
│   ├── docker-compose.yml
│   └── Dockerfile
└── ai/
    ├── enrich_reviews.py             LLM review classification
    ├── rag_chat.py                   semantic search over reviews
    └── text_to_sql.py                natural language → SQL
```

---

## How the pipeline works

### 1. Data lands in S3

Seven CSVs go into `s3://<bucket>/raw/<table>/`. One folder per table, so each `COPY INTO` has a clean prefix to point at.

### 2. S3 → Snowflake, no keys stored

Snowflake talks to S3 through a **storage integration**, not access keys. Snowflake generates an IAM user ARN and an external ID; those go into the AWS IAM role's trust policy. No credentials live in any file.

### 3. Load into RAW

`COPY INTO` pulls the CSVs in as-is. The file format handles the messy parts — `SKIP_HEADER=1`, and `FIELD_OPTIONALLY_ENCLOSED_BY='"'` so commas inside review text don't split a row into extra columns.

Dimensions load with `ON_ERROR='CONTINUE'` because the source data is genuinely messy. Facts load with `ON_ERROR='ABORT_STATEMENT'` so order counts stay exact.

### 4. Transform with dbt

**Staging** cleans the mess. Ratings arrive as `--`, costs as `₹ 200`, review counts as `50+ ratings`, and city buried inside a full address. Staging parses all of it with `try_to_number` / `try_to_decimal`, so a single bad row becomes `NULL` instead of killing the model.

**Marts** build the star schema:

- `FCT_ORDERS`, `FCT_ORDER_ITEMS` — incremental
- `DIM_CUSTOMER`, `DIM_RESTAURANT`
- `MART_DAILY_CITY_REVENUE`, `MART_RESTAURANT_PERFORMANCE`, `MART_DELIVERY_SLA`

Grain is the thing to watch: one row in `FCT_ORDERS` is one order, one row in `FCT_ORDER_ITEMS` is one dish within an order. Join and sum carelessly and revenue doubles. dbt tests guard it.

`SNAPSHOTS` keeps SCD2 history, so a question like "what was this restaurant's rating in March?" still has an answer after the rating changes.

### 5. Orchestrate with Airflow

One DAG, `zomato_batch`, runs daily:

```
reload_raw → dbt_build_core → enrich_reviews → dbt_build_ai
```

The dbt build is deliberately split. `dbt_build_core` runs `--exclude tag:ai`; `dbt_build_ai` runs `--select tag:ai`. The AI models can only build once `enrich_reviews` has written its output, and Airflow enforces that. If `reload_raw` fails, nothing downstream runs on stale data.

### 6. AI layer

**`enrich_reviews.py`** — sends reviews to `gpt-4o-mini` and writes back `sentiment_label`, `sentiment_score`, `topic` and `key_issue` to `ZOMATO.AI.REVIEW_ENRICHED`. The source query skips review IDs already in the output table, so reruns cost nothing and never duplicate rows.

**`rag_chat.py`** — ask what customers are complaining about. Reviews are embedded with `text-embedding-3-small` and cached to Parquet; the question is matched by cosine similarity and the top 5 reviews become the answer's context. The app shows which reviews it used.

**`text_to_sql.py`** — ask a question, the model writes the SQL, Snowflake runs it. The marts schema is pinned in the system prompt so the model can't invent tables, and a guardrail rejects anything that isn't a plain `SELECT` before it reaches the warehouse.

---

## Running it

### Prerequisites

AWS account · Snowflake account · Docker Desktop · Python 3.10+ · OpenAI API key with credits

### Snowflake + S3

Upload the CSVs to `s3://<bucket>/raw/<table>/`, then run `snowflake/01` through `05` in Snowsight, in order.

Script 02 needs a round trip to AWS: run it, take the ARN and external ID it returns, paste them into the IAM role's trust policy, then continue. Don't re-run `CREATE OR REPLACE` on the integration afterwards — it regenerates the external ID and breaks the trust.

Keep the bucket in the same region as your Snowflake account.

### dbt

```bash
python -m venv venv
venv\Scripts\activate
pip install dbt-snowflake

cd zomato
# fill in profiles.yml with your Snowflake credentials
dbt debug
dbt build
```

For the lineage graph:

```bash
dbt docs generate
dbt docs serve --port 8081
```

Port 8081 because Airflow holds 8080.

### Airflow

```bash
cd airflow
# create a .env file with your Snowflake and OpenAI credentials
docker compose build    # first run only
docker compose up -d
```

UI at `localhost:8080`, login `admin` / `admin`. Trigger `zomato_batch` from there.

### Streamlit apps

```bash
pip install streamlit numpy pandas openai snowflake-connector-python python-dotenv

streamlit run ai/rag_chat.py
streamlit run ai/text_to_sql.py
```

---

## Design decisions

**ELT over ETL.** Raw CSVs land in the warehouse untouched and get cleaned inside Snowflake. Storage is cheap, and keeping RAW intact means a bad transformation can be replayed from source instead of re-ingested.

**Views for staging, tables for marts.** Staging is light cleaning, so views stay free and always fresh. Marts carry the heavy joins that dashboards hit repeatedly, so those materialize.

**`generate_schema_name` override.** dbt's default concatenates target and custom schema names, producing `STAGING_MARTS`. A macro in `macros/` strips that so models land where they say they do.

**Idempotent AI enrichment.** The LLM call is the expensive step, so the job is built to be safely re-runnable — it only picks up reviews it hasn't already processed.

---

## Known limitations

- `SAMPLE_N` in `enrich_reviews.py` caps the batch size to keep API spend low. Raising it costs proportionally more.
- RAG embeddings are cached to a local Parquet file. Fine for one user; a shared deployment would want a real vector store.
- The text-to-SQL guardrail matches forbidden keywords as substrings, so a column named `ORDER_CREATED_AT` would be rejected. Conservative on purpose — a false positive is cheaper than a dropped table.

---

## Project goal

I had learned SQL, Python, PySpark and the core AWS services separately, but never seen how they fit together in one pipeline. This project was about that — which tool belongs at which step, and why.

What I picked up along the way:

- Why orchestration matters. Running steps by hand works until one fails and the next one builds on bad data.
- Why the raw layer is worth keeping. When my transformation logic was wrong, rebuilding took one command.
- How much of the work is just handling messy data. Most of the staging layer exists for that.
- That an AI feature is mostly a data problem. The pipeline feeding the model took longer than the model call itself.
