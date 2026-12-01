# Week 3 — Batch Pipelines, Performance & Structured Streaming

Core concepts for the Databricks Certified Data Engineer Associate exam.

| Day | Notebook | Topics |
|-----|----------|--------|
| 15 | `day_15.ipynb` | Medallion Architecture (Bronze/Silver/Gold), idempotent writes (`overwrite` + `partitionBy`), schema enforcement, deduplication with `row_number()` |
| 16 | `day_16.ipynb` | Spark UI tabs (Jobs/Stages/Tasks/SQL/Storage), `explain()` modes, physical plan nodes (`Exchange`, `BroadcastHashJoin`, `SortMergeJoin`), data skew, spill, AQE |
| 17 | `day_17.ipynb` | Executor memory layout (reserved/unified/user), `spark.memory.fraction` (0.6), Unified Memory Model, accumulators, Kryo serializer, memory tuning |
| 18 | `day_18.ipynb` | Pandas API on Spark (`import pyspark.pandas as ps`), conversions (`to_spark()`, `to_pandas()`), `ops_on_diff_frames`, key limitations vs native pandas |
| 19 | `day_19.ipynb` | Unbounded table model, output modes (`append`/`complete`/`update`), triggers (`processingTime`, `availableNow`), `checkpointLocation`, file/console sinks |
| 20 | `day_20.ipynb` | Event time vs processing time, tumbling/sliding `window()`, `withWatermark`, watermark formula, `dropDuplicates` in streaming, output mode × aggregation matrix |
| 21 | `day_21.ipynb` | `foreachBatch`, stream-static join (static re-read each micro-batch), multi-query orchestration, `spark.streams.active` |

## Interactive Resources

| Resource | Link |
|----------|------|
| Quiz — cert deck (21 questions, 16/21 (76%) to pass) | [week3_quiz.html](https://cmedar.github.io/count-electric/data_engineering/learn_spark/Week3/week3_quiz.html) |
| Quiz — daily deck (117 questions, Days 15–21) | [week3_quiz.html](https://cmedar.github.io/count-electric/data_engineering/learn_spark/Week3/week3_quiz.html) (switch deck in the UI) |
| Recap cheatsheet | [week3_recap.html](https://cmedar.github.io/count-electric/data_engineering/learn_spark/Week3/week3_recap.html) |
