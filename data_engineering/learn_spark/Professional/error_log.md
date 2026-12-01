# Error Log — Databricks Data Engineer Professional

_Last merged: Day 20 (part 1). E001–E006 come from earlier days, logged retroactively._

Master log. The tutor only sees `due_errors` from the state block; new and updated rows are merged here at the end of each day.

- **type:** concept / confusion / trap / misread
- **conf:** sure / unsure / guess (wrong + sure = top priority)
- **streak:** ✅ per correct spaced recall; review gap 1 → 3 → 7 → 21 days; a miss resets to tomorrow
- **retired:** 3 correct spaced recalls, still correct when reworded → move to the Retired table

## Active

| id | day | concept | I thought | actually | anchor | type | conf | streak | next |
|---|---|---|---|---|---|---|---|---|---|
| E001 | 19  | replay range                  | on recovery the engine writes a new plan                     | it reuses the range already in the offsets log                                                             | "plan before work" trace        | concept   | —      | ✅⬜⬜ | day 23 |
| E002 | 19  | Update vs SCD type            | Update ≈ SCD0                                                | Update ≈ SCD1 (overwrite changed keys); Append ≈ SCD0; Complete = full refresh, not an SCD                 | SCD mapping table               | confusion | guess  | ⬜⬜⬜ | day 21 |
| E003 | 19  | at-least-once vs exactly-once | at-least-once = reading side, exactly-once = writing side    | both describe how often a record lands in the sink; replay → at-least-once; + idempotent sink → exactly-once | side-by-side table            | confusion | sure   | ⬜⬜⬜ | day 21 |
| E004 | 19  | Auto Loader evolution         | addNewColumns never stops the stream                         | addNewColumns stops, then continues after restart; rescue never stops (_rescued_data)                      | evolution-modes table           | trap      | —      | ✅⬜⬜ | day 23 |
| E005 | 17  | accumulator over-count        | over-count = duplicate rows in the data                      | tasks re-ran (retry, speculative copy, recompute of uncached DF); updates in transformations are at-least-once | "task 7 runs twice" trace    | concept   | guess  | ⬜⬜⬜ | day 21 |
| E006 | 13  | rank vs dense_rank            | rank gives 1, 2 on a tie                                     | both give 1, 1; next is rank 3 (gap), dense_rank 2; row_number gives 1, 2                                  | Oracle analytic functions       | confusion | unsure | ⬜⬜⬜ | day 21 |
| E007 | 20  | watermark is data-driven      | window 2 written at 10:50 on the clock, zero counts if empty | written only when a row with event time after 10:50 arrives; empty windows produce no rows                 | water rises only with new rows  | concept   | sure   | ⬜⬜⬜ | day 21 |
| E008 | 20  | late rows                     | late rows go to quarantine                                   | may be silently dropped from the aggregation; quarantine = Lakeflow expectations                           | Filter, not reject file         | confusion | unsure | ⬜⬜⬜ | day 21 |
| E009 | 20  | window vs closing point       | window becomes 10:00–10:20 (window + threshold)              | window stays 10:00–10:10; 10:20 is the event time needed to close it                                       | wall-and-water diagram          | confusion | sure   | ⬜⬜⬜ | day 21 |
| E010 | 20  | what moves the watermark      | any row inside an open window moves it                       | only a row with a newer event time than any seen                                                           | 10:41 vs 10:52 trace            | concept   | —      | ⬜⬜⬜ | day 21 |

## Retired

| id | day | concept | actually | retired on |
|---|---|---|---|---|
