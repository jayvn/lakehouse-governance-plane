# lakehouse-governance-plane

[![CI](https://github.com/jayvn/lakehouse-governance-plane/actions/workflows/ci.yml/badge.svg)](https://github.com/jayvn/lakehouse-governance-plane/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-3776ab.svg)
![Apache Iceberg v2](https://img.shields.io/badge/Apache%20Iceberg-v2-0ea5e9.svg)
![OpenLineage v2](https://img.shields.io/badge/OpenLineage-v2-8b5cf6.svg)
![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-W3C%20Traces-f59e0b.svg)
![License: MIT](https://img.shields.io/badge/license-MIT-10b981.svg)

A cloud-native, fail-closed **streaming data governance, Apache Iceberg v2 lakehouse, Snowflake governance DDL, OpenLineage/OpenTelemetry observability, and MLOps drift control plane** built for regulated Swiss & EU workloads (CH-nFADP / EU-GDPR / FINMA-aligned).

Every micro-batch is executed as a topological DAG with **crash-safe offset + dedup commit** (offsets commit only after the Iceberg snapshot succeeds), **purpose-bound PII de-identification + k-anonymity/l-diversity**, **fail-closed zero-leak verification**, **column-level OpenLineage v2 provenance**, **W3C OpenTelemetry spans**, **PSI/KS drift & automated retrain triggers**, plus production **Kubernetes Helm** and **AWS Zurich (`eu-central-2`) Terraform** IaC.

![Architecture Diagram](docs/architecture.svg)

---

## Core Engineering Capabilities

| Subsystem | Implementation | Guarantees |
| --- | --- | --- |
| **Streaming & Crash Recovery** | Multi-partition WAL (`PartitionedEventLog`) + `KafkaTransportConfig` (Kafka / Redpanda / AWS MSK contract) | Deterministic tenant partitioning, SQLite idempotent dedup, event-time watermarks & late-event routing, schema DLQ, **crash-safe deferred commit** (offsets, dedup IDs & watermarks commit atomically *only after* Iceberg commit). |
| **Declarative Policy-as-Code** | YAML policy (`policies/governance.yaml`) with SHA-256 policy pinning (`GovernanceEngine`) | Purpose-bound field transforms (`ml_training`, `agentic_rag`, `analytics_bi`, `regulatory_audit`), consent/expiry enforcement, deterministic HMAC-SHA256 pseudonymization, Swiss AHV / ISO-13616 MOD-97 IBAN / email / phone / MRN / cloud API secret redaction, `k>=5` k-anonymity & `l>=2` l-diversity suppression. |
| **Agentic RAG & Zero-Leak Gate** | Prompt/SQL injection filter + post-transform `verify_zero_leak()` gate | Blocks adversarial prompt-injection and stacked SQL payloads before RAG indexing; aborts the DAG **fail-closed** (zero Iceberg commit, zero offset advance, OpenLineage `FAIL` emitted) on any PII/policy breach. |
| **Apache Iceberg v2 + DuckDB** | Real `pyiceberg` v2 Parquet/Zstd tables + SQLite catalog + in-memory DuckDB queries | Atomic snapshot appends with policy/run metadata, snapshot time-travel queries, and **`sqlglot` AST read-only SQL guard** rejecting DML/DDL/COPY and stacked multi-statement queries. |
| **Snowflake Governance Compiler** | `compile_snowflake_governance_ddl()` parsed & syntax-verified via `sqlglot` (`snowflake` dialect) | Compiles declarative policy into 7 Snowflake DDLs: `CREATE SCHEMA`, `CREATE TAG`, `MASKING POLICY`, `ROW ACCESS POLICY` (enforcing `k_group_size`), `CREATE ICEBERG TABLE` (External Volume federation), and column/row policy attachments. |
| **Lineage & Observability** | OpenLineage v2 JSONL (`LineageTracker`) + OpenTelemetry SDK (`TelemetryRuntime`) | `START` / `COMPLETE` / `FAIL` run events with column-level transformation provenance (`trace_column_provenance`), plus W3C trace/parent-span propagation exported to structured JSONL. |
| **MLOps Drift & Retrain Triggers** | Population Stability Index (PSI) + two-sample Kolmogorov–Smirnov (KS) + anomaly burst monitor | Compares incoming governed micro-batches against the previous Iceberg snapshot; stays `OK` on IID data and emits structured `mlops/retrain_triggers.jsonl` events on `CRITICAL` distribution shifts. |
| **Cloud-Native Deployment & IaC** | Multi-stage non-root Docker (`uid=10001`), Helm v2 chart (`Deployment`, `ConfigMap`, `ServiceAccount`, `HPA`, `NetworkPolicy`), AWS Terraform (`eu-central-2`) | KMS-encrypted S3 Iceberg warehouse, AWS Glue catalog database, EKS IRSA least-privilege IAM role, and read-only Snowflake External Volume IAM role—all validated in GitHub Actions CI. |

---

## Measured Benchmarks & Strict Gate Verification

All metrics below are **reproducibly measured** on a single Linux VM (`uv run gov-plane bench --strict --svg docs/benchmark.svg`) running the full pipeline end-to-end (WAL poll -> Pydantic validation -> consent/PII/k-anon -> zero-leak audit -> real PyIceberg v2 Parquet commit -> OpenLineage + OpenTelemetry -> PSI/KS drift):

![Measured Benchmark Results](docs/benchmark.svg)

### Multi-Scale End-to-End Throughput & Latency

| Batch Size | Raw Consumed | Governed Committed | Total Wall Time | Throughput | WAL Poll | Govern / De-ID | Zero-Leak Audit | Iceberg v2 Commit | PSI/KS Drift | Zero-Leak Violations |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **500** | 505 | 471 | 355.52 ms | **1,420.5 ev/s** | 61.72 ms | 34.86 ms | 24.91 ms | 199.54 ms | 26.14 ms | **0** |
| **2,000** | 2,005 | 1,896 | 467.33 ms | **4,290.3 ev/s** | 92.52 ms | 90.54 ms | 85.77 ms | 174.10 ms | 17.97 ms | **0** |
| **5,000** | 5,005 | 4,746 | 1,154.42 ms | **4,335.5 ev/s** | 376.53 ms | 349.52 ms | 230.26 ms | 152.66 ms | 30.84 ms | **0** |

### Governance, Time-Travel, RAG Guard & MLOps Drift Gates (`--strict`)

| Verification Gate | Measured Result | Status |
| --- | --- | --- |
| **Total Zero-Leak Violations** (all scales + multi-snapshot + RAG) | `0` | PASS |
| **Consent / Purpose Quarantine** (2,000-event batch) | `100` quarantined | PASS |
| **k-Anonymity (`k>=5`) / l-Diversity (`l>=2`) Suppression** | `2` suppressed | PASS |
| **Idempotent Dedup & Schema DLQ** | `3` duplicates skipped, `2` malformed routed to DLQ | PASS |
| **Agentic RAG Prompt/SQL Injection Guard** | `48` adversarial payloads blocked | PASS |
| **Apache Iceberg v2 Time-Travel (DuckDB)** | Snapshot v1 = `756` rows, Snapshot v2 = `1,512` rows | PASS |
| **MLOps Drift (IID Baseline vs IID Batch)** | Status = `OK`, `retrain_triggered = false` | PASS |
| **MLOps Drift (Shifted + Anomaly Burst)** | Status = `CRITICAL`, `retrain_triggered = true` (`risk_score` PSI = `10.70`, KS = `0.944`, anomaly rate = `25.66%`) | PASS |
| **Snowflake Governance DDL Validation (`sqlglot`)** | `7 / 7` statements parsed & valid | PASS |
| **Automated Test Suite (`pytest`)** | `21 / 21` tests passing + `ruff` clean | PASS |

---

## Quickstart

### 1. Local Setup & CLI Workflow (`uv`)

```bash
uv sync --extra dev

# 1. Produce synthetic Swiss/EU multi-domain telemetry + edge cases into the partitioned WAL
uv run gov-plane init --count 600

# 2. Execute the fail-closed governed DAG into Apache Iceberg v2 + OpenLineage + OpenTelemetry
uv run gov-plane run --purpose ml_training --max-records 1000

# 3. Query the governed Apache Iceberg snapshot via sqlglot-guarded read-only DuckDB SQL
uv run gov-plane query "SELECT domain, COUNT(*) AS rows, SUM(pii_redactions) AS redactions FROM governed_events GROUP BY domain"

# 4. Trace OpenLineage v2 column-level provenance for pseudonymized identifiers
uv run gov-plane lineage --column subject_token

# 5. Compile & syntax-validate Snowflake Iceberg + Tag/Masking/Row-Access DDL
uv run gov-plane snowflake-ddl

# 6. Run tests, lint, and strict reproducible benchmarks
uv run ruff check src tests
uv run pytest -v
uv run gov-plane bench --strict --svg docs/benchmark.svg
```

### 2. Container & Local Redpanda Stack

```bash
docker build -t lakehouse-governance-plane:local .
docker run --rm lakehouse-governance-plane:local snowflake-ddl

# Optional: spin up local Redpanda (Kafka-compatible broker) + governance worker
docker compose up --build
```

### 3. Kubernetes (Helm) & AWS (`eu-central-2` Terraform)

```bash
# Lint and render the production Kubernetes manifests (Deployment, ConfigMap, SA, HPA, NetworkPolicy)
helm lint deploy/helm/lakehouse-governance-plane --strict
helm template gov-plane deploy/helm/lakehouse-governance-plane

# Format-check and validate the AWS Zurich (eu-central-2) Iceberg + KMS + Glue + IRSA + Snowflake External Volume module
cd deploy/terraform/aws
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
```

---

## Repository Structure

```text
lakehouse-governance-plane/
├── .github/workflows/ci.yml              # 3 CI jobs: Python+Benchmark, Helm+Terraform IaC, Docker build
├── Dockerfile                            # Multi-stage non-root (uid 10001) container with healthcheck
├── docker-compose.yml                    # Local Redpanda Kafka-compatible broker + governance worker
├── policies/governance.yaml              # Declarative CH-nFADP / EU-GDPR / FINMA policy-as-code
├── docs/
│   ├── architecture.svg                  # End-to-end control-plane architecture diagram
│   └── benchmark.svg                     # Measured throughput & stage-latency breakdown SVG
├── deploy/
│   ├── helm/lakehouse-governance-plane/  # K8s Deployment, ConfigMap, ServiceAccount, HPA, NetworkPolicy
│   └── terraform/aws/                    # AWS eu-central-2 S3+KMS+Glue+EKS IRSA+Snowflake External Volume
├── src/governance_plane/
│   ├── models.py                         # Strict Pydantic v2 telemetry, policy, governed & report schemas
│   ├── stream.py                         # Multi-partition WAL, KafkaTransportConfig, crash-safe offsets/dedup/DLQ
│   ├── policy.py                         # Consent, PII redaction, HMAC pseudonymization, k-anon/l-div, zero-leak gate
│   ├── lakehouse.py                      # PyIceberg v2 + DuckDB time-travel + sqlglot SQL guard + Snowflake DDL compiler
│   ├── lineage.py                        # OpenLineage v2 run & column-level transformation provenance
│   ├── observability.py                  # OpenTelemetry SDK W3C span instrumentation & JSONL exporter
│   ├── drift.py                          # MLOps PSI + two-sample KS drift & anomaly burst detector
│   ├── orchestrator.py                   # Topological DAG runner wiring all stages fail-closed
│   ├── synthetic.py                      # Deterministic 100% synthetic Swiss/EU multi-domain data generator
│   ├── benchmark.py                      # Reproducible multi-scale benchmark + SVG chart generator
│   └── cli.py                            # `gov-plane` CLI entrypoint
└── tests/                                # 21 unit, integration, crash-recovery, SQL-guard & CLI tests
```

---

## Synthetic Data & Confidentiality Notice

All datasets, identifiers (synthetic `756.*` AHV numbers, test IBANs, `.invalid` emails, synthetic tenants), and benchmark figures in this repository are **100% synthetically generated** via `src/governance_plane/synthetic.py`. No real customer data, personal secrets, or proprietary employer code/IP is included anywhere in this project.
