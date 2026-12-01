STATE
day: 20 (part 2) | exam date: TBD | backup exam: TBD (Data Engineer Associate
  or Spark Associate Developer)
exam guide: DE Professional, live 9 Oct 2026. 60 scored questions, 120 min,
  pass mark not stated in the guide. Streaming objective: "watermarks, output
  modes, foreachBatch, and checkpoints for fault-tolerant, exactly-once state
  recovery".
plan: Professional/STUDY_PLAN.md (Days 22–42, built from the 9 Oct 2026 guide;
  supersedes the old Week4 Days 22–30). Readiness bar: ≥80% on two cold,
  mixed, timed 60q/120min mocks (pass mark not published).
covered: [1–7 foundations, 8–14 core transformations, 15 medallion batch
  pipeline, 16 Spark UI, 17 memory/accumulators/broadcast, 18 Pandas API
  on Spark, 19 Structured Streaming intro + vocabulary add-on,
  20 part 1: event time vs processing time, state store, unbounded state
  growth, watermark formula and data-driven movement, window closing,
  late rows, delay-threshold trade-off]
carry_over: [window code: window() for tumbling vs sliding windows;
  output modes with watermarks (why append + aggregation needs a watermark,
  AnalysisException); short lab; explain-back]
due_errors (ask in new wording; sure-but-wrong first: E007, E009, E003):
  | E007 | 20 | watermark is data-driven | window 2 written at 10:50 on the
    clock, zero counts if empty | written only when a row with event time
    after 10:50 arrives; empty windows produce no rows | water rises only
    with new rows | concept | sure | ⬜⬜⬜ | day 21 |
  | E009 | 20 | window vs closing point | window becomes 10:00–10:20 |
    window stays 10:00–10:10; 10:20 is the event time needed to close it |
    wall-and-water diagram | confusion | sure | ⬜⬜⬜ | day 21 |
  | E003 | 19 | at-least-once vs exactly-once | at-least-once = reading side,
    exactly-once = writing side | both describe how often a record lands in
    the sink; replay → at-least-once; + idempotent sink → exactly-once |
    side-by-side table | confusion | sure | ⬜⬜⬜ | day 21 |
  | E010 | 20 | what moves the watermark | any row inside an open window
    moves it | only a row with a newer event time | 10:41 vs 10:52 trace |
    concept | — | ⬜⬜⬜ | day 21 |
  | E008 | 20 | late rows | go to quarantine | may be silently dropped;
    quarantine = Lakeflow expectations | Filter, not reject file |
    confusion | unsure | ⬜⬜⬜ | day 21 |
  | E002 | 19 | Update vs SCD type | Update ≈ SCD0 | Update ≈ SCD1;
    Append ≈ SCD0; Complete = full refresh | SCD mapping table | confusion |
    guess | ⬜⬜⬜ | day 21 |
  | E006 | 13 | rank vs dense_rank | rank gives 1, 2 on a tie | both 1, 1;
    next rank 3, dense_rank 2; row_number 1, 2 | Oracle analytic functions |
    confusion | unsure | ⬜⬜⬜ | day 21 |
  | E005 | 17 | accumulator over-count | duplicate data | task re-runs;
    updates in transformations are at-least-once | task 7 runs twice trace |
    concept | guess | ⬜⬜⬜ | day 21 |
weak_areas: [watermark mechanics (data-driven, closing point); Day 13
  ranking functions; Day 17 accumulators]
corrections_carried_forward: [
  Auto Loader evolution uses cloudFiles.schemaEvolutionMode, not mergeSchema
  (mergeSchema is a Delta target-table option);
  no checkpoint ≠ always "from the beginning", it depends on the source's
  starting position;
  Delta streaming sink supports append and complete; update-style writes
  into Delta use foreachBatch + MERGE;
  Spark's file sink is exactly-once (_spark_metadata);
  size()/cardinality() of NULL = -1 with legacy sizeOfNull (default), NULL
  under ANSI;
  map_concat duplicate keys need LAST_WIN; inline needs named struct
  fields; array_position returns 0 when not found; cache()/persist() are
  lazy; VACUUM 0 hours needs the safety override (default 7 days); UDFs are
  opaque to Catalyst; DLT is now Lakeflow Pipelines / Spark Declarative Pipelines (exam name); coalesce
  can't increase partitions; K8s pod limit = executor.memory +
  memoryOverhead; off-heap is not overhead; saveAsTable = managed,
  save(path) = no metastore, CREATE TABLE LOCATION = external;
  schemaLocation is not checkpointLocation;
  watermark = latest event time − threshold, moves only with newer event
  times; rows behind the watermark MAY be dropped (not guaranteed);
  no zero-count rows for empty windows; numRowsDroppedByWatermark in
  lastProgress.stateOperators]
key_takeaway: "The flow of data is the flow of time."
running_example: orders CSV → Auto Loader → orders_silver
  (order_id, county, amount, event_time)
next_day: 20 part 2 — window code, output modes with watermarks, lab,
  explain-back; then Day 21
review_notes (repo check, 2026-12-01; verify with the tutor, don't drill as fact yet):
  - size()/cardinality() of NULL: Spark 4 / current Databricks runtimes have
    ANSI mode on by default → NULL; -1 is the legacy non-ANSI behaviour.
  - K8s pod memory = executor.memory + memoryOverhead + off-heap size
    (+ pyspark memory if set), not just memory + overhead.
  - saveAsTable with an explicit path option creates an EXTERNAL table.
  - E002 (output mode ≈ SCD type) is an analogy, not exam vocabulary; on
    the Professional exam SCD 1/2 means AUTO CDC stored_as_scd_type.
  - Windows close when the watermark reaches the window end (event time
    of end + threshold or later), not strictly after it.

