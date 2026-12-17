# Data Contracts in Practice

A hands-on proof of concept showing how **data contracts** stop bad data from reaching the tables people report on, using [Data Contract CLI](https://github.com/datacontract/datacontract-cli) and the [Open Data Contract Standard (ODCS v3)](https://bitol-io.github.io/open-data-contract-standard/latest/home) in a Bronze → Silver data pipeline.

Everything runs locally in Docker: **MinIO** (S3 storage), **Lakekeeper** (Apache Iceberg REST catalog), **Apache Spark** and **Data Contract CLI**.

## Why

Most wrong numbers in reports start with a small, silent change upstream: a renamed column, a new status value, or an amount that switches from dollars to cents. The pipeline runs green, and the problem is found in a dashboard.

A data contract writes down what a table must look like (columns, types, allowed values, ranges, owner) and checks every incoming batch against it. Batches that break the contract never reach Silver. They go to a quarantine table with the exact reasons.

## How it works

```text
 CSV / JSON / Parquet
        │
        ▼
 ┌──────────────────────┐   all columns STRING, schema drift absorbed,
 │ Bronze  (raw)        │   batch registered as PENDING in batch_log
 └──────────┬───────────┘
            │  promote_silver.py: cast to contract types,
            │  test the batch with Data Contract CLI
     ┌──────┴───────┐
   PASS            FAIL
     │               │
     ▼               ▼
 ┌──────────┐   ┌──────────────────────────┐
 │ Silver   │   │ Quarantine (DLQ)         │  raw rows + the failed checks;
 │ (typed)  │   │ <table>_dlq              │  batch marked QUARANTINED
 └──────────┘   └──────────────────────────┘
```

Key design points:

- **Bronze never rejects data.** Everything lands as `STRING` with a `_batch_id`, so you keep a full audit trail even for broken files.
- **The contract is the gate.** `promote_silver.py` reads `contracts/<table>.yaml`, so adding a table means adding a contract, not writing new code.
- **Only the new batch is tested,** not the whole history, so validation stays fast as tables grow.
- **Failures are explainable.** Each quarantined batch carries the list of failed checks, and `batch_log` shows the status of every load.

## Repository layout

```text
.
├── docker-compose.yml        MinIO, Postgres, Lakekeeper, Spark (+ datacontract-cli)
├── contracts/
│   ├── orders.yaml           ODCS v3 contract: types, required, unique, enum, ranges, SQL rule
│   └── customers.yaml        ODCS v3 contract: minimum age, boolean flag
├── data/                     sample files, one per scenario
├── pipeline/
│   ├── common.py             Spark session + shared helpers (settings from env vars)
│   ├── ingest_bronze.py      land a file in Bronze, register the batch
│   ├── promote_silver.py     validate PENDING batches, promote or quarantine
│   ├── inspect_tables.py     show Bronze, Silver, DLQ, batch log, snapshots
│   └── reset_tables.py       drop demo tables to start again
├── scripts/
│   ├── setup.sh              one-time stack setup (Lakekeeper migrate, bootstrap, warehouse)
│   └── run.sh                run a pipeline script inside the Spark container
└── docs/
    └── migrating-dcs-to-odcs.md
```

## Quick start

Requirements: Docker with Docker Compose, `bash` and `curl`. On Windows, run the commands from WSL 2 with Docker Desktop's WSL integration turned on.

```bash
git clone https://github.com/Javeed-Pasha/data-contracts-in-practice.git
cd data-contracts-in-practice
./scripts/setup.sh
```

The first start takes a few minutes while the Spark container downloads the Iceberg jars and installs `datacontract-cli`.

- Lakekeeper UI: <http://localhost:8181/ui/>
- MinIO console: <http://localhost:9001> (local demo login `admin` / `password123`)

## Scenarios

Each sample file shows one kind of problem. Load a file into Bronze, then promote:

```bash
./scripts/run.sh ingest_bronze.py --table orders --path /opt/data/<file>.csv
./scripts/run.sh promote_silver.py --table orders
```

| File | What changed upstream | Result |
| --- | --- | --- |
| `orders_v1.csv` | Nothing, clean data | **PROMOTED** to Silver |
| `orders_v2_schema_break.csv` | `customer_email` column dropped, `amount` = `INVALID`, extra column added | **QUARANTINED**: required column missing, amount not a number |
| `orders_v3_quality_break.csv` | Invalid email, negative amount, unknown status `SHIPPED` | **QUARANTINED**: email rule, minimum, enum |
| `orders_v4_unit_change.csv` | Amounts sent in **cents** (`12999`) instead of dollars (`129.99`) | **QUARANTINED**: amount above the 10,000 maximum |
| `customers_v1.csv` | Nothing, clean data | **PROMOTED** |
| `customers_v2_quality_break.csv` | Age below 18, `is_active` = `NOT_A_BOOL` | **QUARANTINED**: minimum age, boolean missing after cast |

Typical failure output:

```text
--- Validating batch 3f1c… (/opt/data/orders_v4_unit_change.csv) ---
[CONTRACT FAILED] Routing batch to lakekeeper.quarantine.orders_dlq
  - [FAILED] Check that field amount has a maximum of 10000: Actual invalid_count(amount) was 1, expected = 0
```

Inspect everything for a table:

```bash
./scripts/run.sh inspect_tables.py --table orders
```

Start over:

```bash
./scripts/run.sh reset_tables.py
```

## Reading the contract

An excerpt of `contracts/orders.yaml`:

```yaml
- name: amount
  logicalType: number
  description: Order amount in US dollars. A value above 10,000 usually means the source sent cents.
  logicalTypeOptions:
    minimum: 0
    maximum: 10000
  required: true
- name: status
  logicalType: string
  required: true
  enum:
  - value: PENDING
  - value: COMPLETED
  - value: CANCELLED
```

Validate a contract file on its own (no data needed), for example in CI:

```bash
docker exec spark datacontract lint /opt/contracts/orders.yaml
```

## Notes and limitations

- **Demo credentials only.** `admin` / `password123` and the Lakekeeper encryption key are throwaway values for a laptop. In a real project, pass them from a secret store; the pipeline reads them from environment variables (`pipeline/common.py`).
- **`format: email` is documentation only** in Data Contract CLI today, so the contract adds an explicit SQL rule to enforce it.
- The Spark `dataframe` server is declared as `type: custom` with `customType: dataframe`, the form Data Contract CLI produces when exporting to ODCS v3.
- Image tags (`lakekeeper:latest-main`, `pgsty/minio:latest`) move over time. Pin them if you need repeatable builds. The official `minio/minio` images were archived on Docker Hub, which is why the `pgsty` mirrors are used.
- Tested with Data Contract CLI 1.2.x, Spark 3.5.3 and Iceberg 1.7.1.

## Taking the idea further

- Run the same contracts after the Silver write against your query engine (for example Trino) to catch duplicates across batches and stale data.
- Run `datacontract lint` and `datacontract breaking old.yaml new.yaml` in CI so contract changes that would break consumers are blocked in review.
- Orchestrate `ingest_bronze.py` → `promote_silver.py` as two Airflow tasks, and alert the owning team when a batch is quarantined.

## License

[MIT](LICENSE)
