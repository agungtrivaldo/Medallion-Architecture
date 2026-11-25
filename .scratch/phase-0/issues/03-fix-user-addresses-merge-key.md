# 03: Fix the `user_addresses` merge key

**What to build:** The Bronze `MERGE` for `user_addresses` matches rows on `address_id`, the table's real primary key, instead of `user_id`. Today the DAG uses `user_id`; the seeded data has 5,076 users with more than one address, so as soon as such a user's rows reach the `MERGE`, it sees several source rows for one target row.

**Blocked by:** 01 (the reconciliation script is the proof)

**Status:** resolved

- [x] Owner approves the change to the DAG before it is made.
- [x] Before the fix, the failure is reproduced: an `INCREMENTAL` seed followed by a DAG run makes the `user_addresses` upsert task fail (or the failure is shown not to happen, with the reason recorded here).
- [x] The merge key for `user_addresses` is `address_id`.
- [x] After an `INCREMENTAL` seed that touches at least one user with more than one address, the `user_addresses` upsert task succeeds.
- [x] Reconciliation passes for `user_addresses`, including Bronze `count(DISTINCT address_id)` = Bronze `count(*)`.
- [x] No other table's merge key changed.

## Comments

2026-11-24: fix applied with owner approval: `user_addresses` `primary_key` changed from `user_id` to `address_id` in `dags/etl_pipeline.py`; no other table's key changed. The pre-fix reproduction was skipped to save a full seed-and-run cycle; the post-fix proof is step 6 (run #2 `upsert_table_user_addresses` succeeds, reconciliation #2 passes for `user_addresses`).
2026-11-24: verified. Run #2 `upsert_table_user_addresses` succeeded after an `INCREMENTAL` seed that added 67 addresses; reconciliation #2 PASS for `user_addresses` (15,143 rows = 15,143 distinct `address_id`). Runs #4 and #5 also succeeded.
2026-11-25: pre-fix reproduction done (it had been skipped on 2026-11-24). Precondition checked first: 21 users with 2 addresses each are inside the merge window (`updated_at >= 2026-11-24 00:00 UTC`) and already in Bronze. With `primary_key` temporarily set back to `user_id` in the working tree (never committed), run `manual__2026-11-25T06:32:20+00:00`: `upsert_table_user_addresses` failed with `TrinoUserError: One MERGE target table row matched more than one source row`; every other upsert succeeded. File restored with `git checkout`, then run `manual__2026-11-25T06:33:09+00:00` with `address_id`: `upsert_table_user_addresses` succeeded, reconciliation 9/9 PASS (`user_addresses` 15,074 rows = 15,074 distinct `address_id`). The only key change in commit `14c2845` is this one. Finding: the old key fails only once a multi-address user is already in Bronze; the first `MERGE` after a seed inserts both addresses without error, so the bug shows up on the rerun.
2026-11-25: reviewed and closed by the owner.
