# Mini GBIF Ingestion & Indexing Pipeline (step-by-step)

Goal: show ability to ramp up **Airflow + Spark (Java) + Elasticsearch + K8S + Postgres**, using a small but real end-to-end pipeline.

---

## 0) Local infra (K8S-first)
**What**
- Run these in a local cluster (kind/k3s):
  - MinIO (S3-compatible object storage)
  - Postgres
  - Elasticsearch
  - Airflow (webserver + scheduler)
- Add namespaces, secrets, configmaps.

**Why**
- Matches how the GBIF stack runs (services + jobs, not “run this script on a laptop”).
- Forces clean config via env vars/secrets.

**Output**
- `infra/k8s/*.yaml` or a small Helm chart.

---

## 1) Raw data landing (object storage = source of truth)
**What**
- Take a small biodiversity-style dataset:
  - Prefer: a Darwin Core CSV (or a DwC-A extracted `occurrence.txt`)
- Upload raw file to MinIO at a stable key, e.g.:
  - `s3://raw/datasetKey=<id>/ingestDate=YYYY-MM-DD/occurrence.csv`
- Compute and store a checksum (sha256) for reproducibility.

**Why**
- File-based ingestion is the reality for publishing platforms.
- Immutable raw inputs make reprocessing and debugging possible.

**Output**
- Raw file in MinIO + checksum recorded (in Postgres or as a sidecar file in MinIO).

---

## 2) Airflow DAG: define the workflow graph
**What**
Create a DAG with clear tasks:

1. `detect_or_fetch_input`
2. `spark_transform_java`
3. `publish_parquet`
4. `load_postgres`
5. `index_elasticsearch`
6. `record_run_metadata`

**Why**
- Airflow coordinates work, adds retries, and gives you run history.
- Each step is isolated, idempotent, and testable.

**Output**
- `airflow/dags/mini_gbif_ingest.py`

---

## 3) Spark transform in Java (the main “weakness patch”)
**What**
Spark job (Java) reads the raw CSV from MinIO and produces:

### 3.1 Schema enforcement
- Parse types:
  - dates → `dateIdentified`, `eventDate`
  - numbers → `decimalLatitude`, `decimalLongitude`
- Handle nulls and bad formats.

### 3.2 Normalization
- Trim whitespace, normalize casing where appropriate.
- Standardize `countryCode` to ISO-2 if possible.
- Ensure `basisOfRecord` is in an allowed set.

### 3.3 Validation + quarantine
- Validate:
  - lat ∈ [-90, 90], lon ∈ [-180, 180]
  - required fields present (pick a small set)
- Split into:
  - `valid` dataset
  - `invalid` dataset with `errorReason`

### 3.4 Derived fields
- Add fields useful for partitioning/search:
  - `eventYear`
  - `latBucket`, `lonBucket` (e.g. 1-degree bins)
  - `taxonKeyHash` (stable hash of canonical name)

**Why**
- This mirrors real ingestion: enforce types, normalize, validate, keep rejects, add derived fields.

**Output**
- Java Spark app in `spark-java/` (Maven) producing:
  - `s3://processed/datasetKey=<id>/version=<run_id>/valid/*.parquet`
  - `s3://processed/datasetKey=<id>/version=<run_id>/invalid/*.parquet`
  - `s3://processed/.../stats.json`

---

## 4) Store canonical processed data as Parquet (lake-style)
**What**
- Write Parquet partitioned by a couple of keys, e.g.:
  - `datasetKey`, `eventYear`
- Keep each pipeline run in a new version path (`version=<run_id>`).

**Why**
- Parquet is cheap, immutable, and great for reprocessing.
- It becomes the canonical processed representation that can rebuild downstream systems.

**Output**
- Versioned Parquet datasets in MinIO.

---

## 5) Load subset into Postgres (serving + operational queries)
**What**
- Create small tables:
  - `occurrence_valid` (subset of fields; enough to prove SQL)
  - `ingest_run` (run metadata: counts, durations, checksums, status)
- Load from Parquet (Spark write via JDBC, or a separate Python loader).
- Add indexes on:
  - `datasetKey`
  - `eventYear`
  - maybe `(countryCode, eventYear)`

**Why**
- Postgres is for operational and relational needs (metadata, joins, reporting).
- Also shows strong SQL and schema taste.

**Output**
- Postgres schema + migration SQL.
- Loaded records + run metadata.

---

## 6) Index into Elasticsearch (search-serving layer)
**What**
- Define an index mapping for fields like:
  - `scientificName` (text)
  - `countryCode` (keyword)
  - `basisOfRecord` (keyword)
  - `location` as `geo_point` from lat/lon
  - `eventYear` (integer)
- Bulk index documents from Parquet or Postgres.
- Support a couple of queries:
  - full-text search
  - facet/filter by country/basisOfRecord
  - geo bounding box search

**Why**
- ES is how you serve fast search and facets at scale.
- Shows you understand “derived index” vs “source of truth”.

**Output**
- Index template + a bulk indexing step in the DAG.

---

## 7) (Optional) Tiny API service (GBIF-API-flavored proof)
**What**
Implement 2–3 endpoints (FastAPI is fine):
- `GET /occurrence/search?q=&countryCode=&year=&bbox=...` (backed by ES)
- `GET /occurrence/{id}` (backed by Postgres)
- `GET /datasets/{datasetKey}/runs` (backed by Postgres)

**Why**
- Matches “extend backend services / GBIF API services”.
- Proves you can ship a service on top of the platform.

**Output**
- `api/` container + k8s deployment.

---

## 8) Observability + ops (small but real)
**What**
- Emit structured logs for each step.
- Record timing and row counts in `ingest_run`.
- Airflow retries + clear failure reasons.
- (Stretch) scrape basic metrics or at least log them consistently.

**Why**
- “Operational excellence” is explicitly in the job spec.
- Run metadata is what lets you debug and trust the pipeline.

**Output**
- Run table populated + clean Airflow task logs.

---

## 9) CI/CD (minimal, but signals seniority)
**What**
- GitHub Actions:
  - build Spark Java jar
  - run unit tests
  - lint Python
  - build Docker images (optional)

**Why**
- They want strong engineering practice signals: CI, tests, reviews, docs.

**Output**
- `.github/workflows/ci.yml`

---

## 10) README: explain design choices like a platform engineer
Include:
- architecture diagram (ASCII is fine)
- why object storage + Parquet + derived stores
- how to run locally
- how to backfill/reprocess
- what you’d do next at real scale (Trino/Iceberg, better validation, etc.)

