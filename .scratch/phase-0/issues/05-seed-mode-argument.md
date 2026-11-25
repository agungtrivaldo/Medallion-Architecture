# 05: Seed mode as a required command-line argument

**What to build:** `scripts/initial_data.py` takes its mode from a required `--mode init|incremental` argument (stdlib `argparse`) instead of the hand-edited `RUN_MODE` constant. A run without `--mode` exits with an error and touches no table. Design decided in ticket 02.

**Blocked by:** 02

**Status:** resolved

- [x] `python scripts/initial_data.py` with no argument exits non-zero with a usage message, and the source tables are unchanged.
- [x] An unknown mode (e.g. `--mode foo`) exits non-zero and changes nothing.
- [x] `--mode init` behaves as `RUN_MODE = "INIT"` did: 9 tables recreated, same row counts as the 2026-11-22 seed findings for the fixed-size tables (`brands` 8, `categories` 5, `products` 8, `users` 10,000).
- [x] `--mode incremental` behaves as `RUN_MODE = "INCREMENTAL"` did: no table dropped, 50 new users, up to 200 new `ORD-INCR-` orders, up to 100 `pending` orders updated.
- [x] No hand-edited mode constant: `RUN_MODE` is derived from `--mode` (`parser.parse_args().mode.upper()`), and the sizes and date range that depend on the mode follow from it. (Reworded 2026-11-25 by owner decision; originally "The `RUN_MODE` constant is gone", which meant the hand edit, not the variable name.)
- [x] No new dependency.

## Comments

2026-11-24: implemented. `--mode` is required (`argparse`, `choices=["init", "incremental"]`); argument parsing runs before any database connection. Verified: no argument and `--mode foo` both exit 2 with a usage message. The internal `RUN_MODE` variable remains, now derived from `--mode` instead of hand-edited. `--mode incremental` is exercised by step 6a; `--mode init` by ticket 04.
2026-11-25: verified. No argument and `--mode foo` both exit 2 with a usage message; source row counts of all 9 tables and `max(orders.updated_at)` are identical before and after. `--mode init` (ticket 04): 9 tables recreated, `brands` 8, `categories` 5, `products` 8, `users` 10,000. `--mode incremental` (ticket 04): no table dropped, 50 new users, 200 `ORD-INCR-` orders, 100 `pending` orders updated. `argparse` is in the standard library. The `RUN_MODE` item was reworded to its original intent (owner decision, 2026-11-25).
2026-11-25: reviewed and closed by the owner.
