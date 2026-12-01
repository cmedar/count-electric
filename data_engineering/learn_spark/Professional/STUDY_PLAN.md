# Study Plan — Databricks Certified Data Engineer Professional

Source: official exam guide, exam live **9 Oct 2026** (checked 2026-12-01).
Format: **60 scored questions** (plus possible unscored ones), **120 minutes**. The exam page says passing scores aren't published.
**My readiness bar (my own choice, not from Databricks):** cold, mixed, timed mocks at **≥ 80%** on two runs in a row.

Re-check the guide **two weeks before the exam date** (Databricks asks candidates to do this).

## Exam weighting

| # | Section | Weight | Main day(s) |
|---|---|---|---|
| 1 | Developing Code for Data Processing (Python & SQL) | **23%** | 20–21, 22–26 |
| 5 | Cost & Performance Optimization | **15%** | 29–30 |
| 2 | Data Ingestion & Acquisition | 12% | 23, 27, 34 |
| 3 | Data Manipulation | 12% | 22, 36 |
| 4 | Monitoring and Alerting | 10% | 31 |
| 8 | Debugging and Deploying | 10% | 24–25, 32 |
| 6 | Data Security and Compliance | 8% | 33 |
| 7 | Data Governance | 5% | 34 |
| 9 | Data Modeling | 5% | 37 |

## Naming (the exam uses current names)

| Exam name | Formerly / also known as |
|---|---|
| Lakeflow Pipelines / Spark Declarative Pipelines | Delta Live Tables (DLT) |
| AUTO CDC APIs | APPLY CHANGES INTO |
| Lakeflow Jobs | Workflows / Jobs |
| Declarative Automation Bundles | Databricks Asset Bundles (DABs) |
| Git folders | Repos |
| OpenSharing (D2D, Databricks-to-Open) | Delta Sharing (verify with the tutor) |

## Plan

Days 20–21 stay as they are: stateful streaming is explicitly on the exam (Section 1).
The original Week 4 notebooks (`Week4/day_22…30.ipynb`) were written for a **different exam**: Spark developer domains, 45 questions / 90 min / 70%. They are reused only as noted below; their mocks don't match this exam's format.

### Week 4 — Build: pipelines, jobs, deployment (Sections 1, 2, 3, 8)
| Day | Topic | Sections | Reuse |
|---|---|---|---|
| 22 | Lakeflow Pipelines I: streaming tables vs materialized views, Auto Loader in pipelines, expectations (quarantine / drop / fail) | 1, 3 | — |
| 23 | Lakeflow Pipelines II: AUTO CDC, SCD Type 1/2 (`stored_as_scd_type`), CDC into Delta/Iceberg; Structured Streaming vs Declarative Pipelines | 1, 2 | old D25 (CDF) |
| 24 | Lakeflow Jobs: tasks, parameters, If/Else, For Each, retries, repair runs and parameter overrides; compute choice (serverless environments, performance mode) | 1, 8 | — |
| 25 | Declarative Automation Bundles + Git folders CI/CD; library and dependency troubleshooting (PyPI, wheels, serverless) | 1, 8 | — |
| 26 | Testing (`assertDataFrameEqual`, `assertSchemaEqual`, `DataFrame.transform`, pytest); UDFs incl. Unity Catalog functions | 1 | Week 2 D12 |
| 27 | Ingestion: Kafka / Kinesis / Pub/Sub, formats incl. Iceberg and Binary, Lakeflow Connect (SQL Server/MySQL/Postgres CDC), Lakehouse Federation | 2 | — |
| 28 | **Weekly mixed quiz** + error-log review | all so far | — |

### Week 5 — Run: performance, monitoring, security (Sections 4, 5, 6, 7, 8)
| Day | Topic | Sections | Reuse |
|---|---|---|---|
| 29 | Table layout: managed tables, Predictive Optimization, Liquid Clustering vs partitioning/ZORDER, `CLUSTER BY AUTO`, deletion vectors, compaction | 5, 9 | old D25 (OPTIMIZE/VACUUM) |
| 30 | Query profile: data skipping, join strategies, shuffles; Delta cache; CDF for incremental processing | 5 | old D22–23, Week 3 D16 |
| 31 | Monitoring: system tables (billing, compute, access, lakeflow), pipeline event logs, Lakehouse alerts, REST API / CLI / SDK, Jobs UI | 4 | — |
| 32 | Debugging: Spark UI, cluster logs, system tables, query profiles → diagnose and remediate failed runs | 8 | Week 3 D16–17 |
| 33 | Security: least-privilege ACLs, ABAC with governed tags, row filters / column masks, anonymization & pseudonymization, PII pipelines, GDPR purge (DELETE + VACUUM, retention) | 6 | old D26 |
| 34 | Governance + sharing: tags & comments, permission inheritance, OpenSharing, Clean Rooms | 7, 2 | old D26 |
| 35 | **Weekly mixed quiz** + error-log review | all so far | — |

### Week 6 — Model, integrate, test under exam conditions
| Day | Topic | Sections | Reuse |
|---|---|---|---|
| 36 | VARIANT (`parse_json`, `variant_get`), `ai_query` / AI functions, advanced SQL transforms | 3 | — |
| 37 | Data modeling: dimensional models, materialized views, Unity Catalog Metric Views, Delta/Iceberg layouts by grain and access pattern | 9 | — |
| 38 | Capstone: bundle-deployed Lakeflow pipeline with Auto Loader, AUTO CDC, expectations, a job with control flow, and an alert | 1, 2, 4, 8 | old D27 (adapt) |
| 39 | **Mock 1:** 60 questions / 120 min, cold and mixed → error log | all | — |
| 40 | Close gaps from Mock 1 (error-log `due` items, weakest sections) | — | — |
| 41 | **Mock 2:** 60 / 120 → error log | all | — |
| 42 | Retired-errors list + Must-know sheets; decide go / no-go (≥ 80% on Mocks 1 and 2) | — | — |

If the exam date allows more time, add a week between Days 38 and 39 for a third mock and gap repair, rather than adding new topics.
