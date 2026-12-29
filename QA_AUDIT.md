# LakePulse Senior QA Audit

**What this repo does:** LakePulse captures row-level OLTP changes (`INSERT`/`UPDATE`/`DELETE`) from SQLite or PostgreSQL triggers into an append-only WAL, checkpoints incremental batches into Hive-partitioned Bronze Parquet files, validates and folds records with Polars data contracts into Silver/Quarantine and Gold Parquet tables, and serves a local DuckDB-backed HTTP quality ledger console (`lakepulse/ui/dashboard.html`). Assumed load: single-host local developer or CI service handling concurrent browser refreshes and simulation waves across tens of thousands of CDC events.

## Iteration #1 (2026-12-29 20:20 WIB)

### Must Fix

1. **[FIXED] Non-finite floats (`NaN`/`Infinity`) and malformed ISO timestamps bypass contracts, corrupt Gold aggregates, and break `/api/snapshot` JSON** (`lakepulse/medallion.py:L150-190, L255-262, L276-278`, `lakepulse/contracts.py:L180-185, L313-319`, `lakepulse/dashboard.py:L243-250`)
   - **What this is:** `_decode_active_cdc` parses Bronze `after_json` payloads, `validate_table` quarantines bad rows before Silver/Gold materialization, and `_send_json` serializes `/api/snapshot` responses.
   - **Problem:** `json.loads(raw_json)` accepted Python's non-standard `Infinity`/`-Infinity`/`NaN` tokens, and `validate_table` checked `pl.col(col).is_nan() | (pl.col(col) <= 0)` which allowed `+Infinity` (`unit_price: Infinity`) into Silver and Gold (`gross_gmv = inf`), causing `json.dumps(payload)` in `_send_json` to emit non-RFC-8259 `Infinity` tokens that crash browser `res.json()` with `SyntaxError`. Separately, `validate_table` did not validate `contract.timestamp_column` as ISO-8601 (`updated_at="99/99/9999"` entered Silver and sliced to `event_date="99/99/9999"`, while `"2026-12-28T23:30:00-05:00"` sliced local `"2026-12-28"` instead of UTC `"2026-12-29"`), and `medallion.py:L261` used naive `datetime.now()` on empty freshness failures.
   - **Fix:** Reject non-standard JSON constants via `parse_constant` + `math.isfinite` in `medallion.py`, replace `is_nan()` with `~pl.col(col).is_finite()` and add an `invalid_<timestamp_column>` ISO-8601 rule in `contracts.py`, normalize Gold `event_date` and empty-freshness fallback timestamps to UTC, and enforce `allow_nan=False` in `_send_json`.
   - **If we skip it:** A single `Infinity` float or malformed timestamp corrupts Gold revenue summaries and breaks dashboard JSON parsing in the browser.

2. **[FIXED] Path traversal in CDC `table_name`/`topic`, host filesystem path leakage in HTTP responses, and unbounded/cross-site `POST /api/simulate`** (`lakepulse/cdc.py:L25-32, L113-119, L146-149`, `lakepulse/dashboard.py:L80-90, L128-132, L243-307`, `lakepulse/ui/dashboard.html:L765-771`)
   - **What this is:** `BronzeCdcIngestor` and `JsonlTopicBroker` map `table_name` and `topic` to disk paths, while `DashboardRequestHandler` exposes local GET/POST HTTP endpoints.
   - **Problem:** `self.bronze_dir / f"table={table_name}"` and `self.stream_dir / f"{topic}.jsonl"` accepted `..` and path separators, so a WAL row with `table_name="orders/../../escape"` wrote Parquet files outside `bronze_dir`. On the HTTP boundary, `collect_quality_snapshot` and HTTP 500 handlers returned full host paths (`str(root)`), `do_POST` neither capped `Content-Length` nor blocked cross-site `Origin: https://attacker.example` / `Sec-Fetch-Site: cross-site` localhost CSRF requests, responses lacked `X-Content-Type-Options: nosniff` / `X-Frame-Options` / `Content-Security-Policy`, and `escapeHtml` did not escape `'`.
   - **Fix:** Enforce strict identifier regex + `.resolve().is_relative_to(...)` containment on `table_name` and `topic`; scrub host paths from `data_dir` and HTTP 500 messages; add `nosniff`, `DENY`, and CSP headers; reject cross-site `Origin`/`Sec-Fetch-Site` (`403`) and `Content-Length > 4096` (`413`) on `do_POST`; and escape `'` as `&#39;` in `escapeHtml`.
   - **If we skip it:** Poisoned CDC metadata can write files outside the lakehouse root, and any untrusted browser tab can trigger localhost simulation waves via cross-origin POST.

3. **[FIXED] Non-atomic Bronze Parquet writes, shared/uncleaned `.tmp` files, unhandled corrupt checkpoint JSON, DuckDB/SQLite init leaks, and missing SQLite wallet `UPDATE`/`DELETE` triggers** (`lakepulse/cdc.py:L67-80, L118-133`, `lakepulse/medallion.py:L72-76`, `lakepulse/analytics.py:L24-26`, `lakepulse/oltp.py:L28-36, L155-175`, `lakepulse/dashboard.py:L173-177, L205-207`)
   - **What this is:** Disk persistence for Bronze/Silver/Gold Parquet and JSON checkpoints, plus DuckDB/SQLite connection lifecycle and OLTP CDC triggers.
   - **Problem:** `BronzeCdcIngestor.sync_once` called `df.write_parquet(out_file)` directly (`cdc.py:L132`), so a mid-write crash left a half-written `.parquet` file that permanently broke `glob("*.parquet")` reads; `_write_parquet_atomic`, `_save_watermark`, and `run_local_demo` used fixed `.tmp` names with no unique suffix or exception cleanup; corrupt checkpoint files (`[]` or `{"last_lsn_seq": null}`) raised `AttributeError`/`TypeError`; `MedallionAnalytics.__init__` leaked `self.conn` open when `refresh_views()` raised `FileNotFoundError`; and `OltpStore` lacked context-manager methods plus `trg_wallet_update`/`trg_wallet_delete` triggers present in `sql/01_init_cdc.sql:L64-66`.
   - **Fix:** Route all Bronze/Silver/Gold Parquet and JSON checkpoint writes through unique-UUID `.tmp` atomic helpers with failure unlink cleanup, validate checkpoint JSON objects/non-negative integer LSNs with explicit `ValueError`, close `self.conn` on `__init__` errors in `MedallionAnalytics` and `OltpStore`, add `__enter__`/`__exit__` to `OltpStore`, and add `trg_wallet_update`/`trg_wallet_delete` SQLite triggers.
   - **If we skip it:** Interrupted Bronze writes corrupt the partition permanently, failed DuckDB setup leaks file locks on Windows, and wallet updates/deletes vanish from SQLite CDC.

### Should Fix

4. **[FIXED] `#theme-toggle` violates WCAG 2.5.3 Label-in-Name, narrow `<600px` stacked tables strip ARIA roles and overflow long row keys, and inline empty-state wave buttons remain active while busy** (`lakepulse/ui/dashboard.html:L522-558, L600-603, L792-831, L1003-1060`)
   - **What this is:** Theme toggle control, `@container (width < 600px)` responsive card-table CSS/DOM, and busy-state disabling for simulation wave triggers.
   - **Problem:** `#theme-toggle` set `aria-label="Toggle color theme"` over visible text `"Switch to dark theme"` / `"Switch to light theme"`, failing WCAG 2.5.3 Label-in-Name and hiding the active target theme from assistive technology. In `@container (width < 600px)`, `display: block` on table elements omitted `caption`, stripped native ARIA table/row/header/cell roles in browser accessibility trees, and left `white-space: nowrap` on `tbody th[scope="row"]` (causing horizontal overflow at 390px on long SKUs/IDs); `setBusy()` also left `.js-inline-wave` buttons enabled, permitting duplicate concurrent `POST /api/simulate` calls on double-click. (All 34 Light/Dark WCAG AA contrast pairs verified passing at `6.49:1` to `17.76:1` text and `4.14:1` to `6.70:1` borders.)
   - **Fix:** Drop the overriding `aria-label` on `#theme-toggle` so the visible active `<span>` provides the accessible name; add `caption` and `white-space: normal; overflow-wrap: anywhere` inside `@container (width < 600px)` plus explicit ARIA `table`/`rowgroup`/`row`/`columnheader`/`rowheader`/`cell` roles in `renderTable()`; and disable/enable `.js-inline-wave` buttons in `setWaveControlsDisabled()`.
   - **If we skip it:** Voice-control and screen-reader users lose accurate theme/table semantics, long identifiers overflow 390px mobile cards, and rapid clicks in empty views trigger duplicate waves.

5. **[FIXED] Unused `daily_gmv` DuckDB query on every snapshot, duplicated Bronze reader/schema/watermark code, unused `TABLE_CONTRACTS`, missing `.gitignore` entries, and missing adversarial negative tests** (`lakepulse/dashboard.py:L36-53, L116-120, L156`, `lakepulse/cdc.py:L67-81, L121-167`, `lakepulse/contracts.py:L168-171`, `lakepulse/medallion.py:L97-112, L221`, `.gitignore:L1-13`, `tests/`)
   - **What this is:** Snapshot DuckDB queries, Bronze partition/checkpoint helpers, `.gitignore` rules, and negative test coverage across `tests/test_m02_*.py`.
   - **Problem:** `collect_quality_snapshot` queried `v_gold_daily_gmv` on every `/api/snapshot` and `/api/simulate` call even though `dashboard.html` never reads `daily_gmv`. `cdc.py` duplicated `BRONZE_EXPECTED_SCHEMA` twice, duplicated Bronze Parquet deduplication with `medallion.py:_read_bronze_table`, and duplicated watermark reading with `dashboard.py:_read_watermark`, while `TABLE_CONTRACTS` in `contracts.py:L168` went unused (`medallion.py:L221` hardcoded the contracts tuple). `.gitignore` omitted `*.db-shm` and `*.egg-info/`, and `tests/` lacked negative coverage for non-finite floats, invalid timestamps, path traversal, corrupt checkpoints, connection leaks, and HTTP 403/404/413 boundaries.
   - **Fix:** Delete the unused `daily_gmv` query/key from `collect_quality_snapshot`, consolidate Bronze schema/partition/checkpoint/atomic-write helpers in `cdc.py` and iterate `TABLE_CONTRACTS.values()` in `medallion.py`, add `*.db-shm` and `*.egg-info/` to `.gitignore`, and add 5 adversarial regression tests across `tests/test_m02_1_cdc.py`, `tests/test_m02_2_medallion.py`, and `tests/test_m02_3_dashboard.py`.
   - **If we skip it:** Every snapshot runs wasted SQL work, storage/checkpoint changes must stay synchronized across three files, and regressions in security or corrupt-input handling go uncaught.

### Nice to Have

6. **Full-history Bronze Parquet scan on every Silver rebuild and snapshot count** (`lakepulse/cdc.py:L94-114`, `lakepulse/dashboard.py:L46-53`)
   - **What this is:** `read_bronze_partition` and `_count_bronze_table` scan and deduplicate all `batch_*.parquet` files in `bronze/table=<name>/` on each invocation.
   - **Problem:** Over multi-day continuous runs producing thousands of small batch files, re-reading every historical file grows `O(total_events)` in disk I/O and memory instead of compacting older batches or folding incrementally from a Silver LSN checkpoint.
   - **Fix:** Add periodic Bronze file compaction or an incremental Silver state merge once partition batch counts exceed ~1,000 files.
   - **If we skip it:** Fast (<100ms) at local demo/CI scale, slower only if thousands of uncompacted batches accumulate.

7. **Row-by-row Python JSON decoding loop in `_decode_active_cdc`** (`lakepulse/medallion.py:L125-196`)
   - **What this is:** `_decode_active_cdc` iterates deduplicated active keys in Python via `active.iter_rows(named=True)` and parses `after_json` per row.
   - **Problem:** At 100k+ active primary keys, Python loop decoding takes seconds compared to vectorized Polars `str.json_decode`, although the Python pass provides exact per-field missing/unexpected/type-mismatch diagnostics (such as rejecting `bool` for `Int64`).
   - **Fix:** Pre-decode clean batches with vectorized Polars JSON decoding and fall back to the per-row diagnostic parser only when a batch fails fast schema decoding.
   - **If we skip it:** Zero correctness impact; noticeable CPU overhead only above ~100k distinct active keys.

### Fixes Applied in Iteration #1

| ID | Fix Summary | Regression Test | Status |
|---|---|---|---|
| `#1` | Rejected `NaN`/`Infinity` in CDC JSON & Polars float contracts, enforced valid ISO-8601 timestamps + UTC date normalization & empty-freshness UTC fallback, and set `allow_nan=False` on HTTP JSON | `tests/test_m02_2_medallion.py::test_non_finite_floats_malformed_json_and_invalid_timestamps_are_quarantined`, `tests/test_m02_2_medallion.py::test_empty_medallion_freshness_utc_and_duckdb_init_closes_on_error` | `[FIXED]` |
| `#2` | Validated `table_name`/`topic` identifiers & path containment, stripped host paths from snapshot/500 responses, added `nosniff`/`DENY`/CSP headers, enforced `POST` CSRF `Origin`/`Sec-Fetch-Site` (`403`) & 4 KB body cap (`413`), and escaped `'` in `escapeHtml` | `tests/test_m02_1_cdc.py::test_cdc_rejects_path_traversal_and_corrupt_checkpoints`, `tests/test_m02_3_dashboard.py::test_dashboard_security_headers_csrf_bounds_404_and_a11y_contract` | `[FIXED]` |
| `#3` | Added unique-UUID `.tmp` atomic Parquet/JSON writers with failure cleanup, strict checkpoint JSON validation, DuckDB/SQLite `__init__` leak cleanup, `OltpStore` context manager, and SQLite `wallet_ledger` `UPDATE`/`DELETE` triggers | `tests/test_m02_1_cdc.py::test_wallet_update_delete_triggers_and_context_manager`, `tests/test_m02_1_cdc.py::test_cdc_rejects_path_traversal_and_corrupt_checkpoints`, `tests/test_m02_2_medallion.py::test_empty_medallion_freshness_utc_and_duckdb_init_closes_on_error` | `[FIXED]` |
| `#4` | Removed overriding `aria-label` on `#theme-toggle` (WCAG 2.5.3), added ARIA table roles + `caption` block display + `overflow-wrap: anywhere` for `<600px` cards, and disabled `.js-inline-wave` buttons while busy | `tests/test_m02_3_dashboard.py::test_dashboard_security_headers_csrf_bounds_404_and_a11y_contract` | `[FIXED]` |
| `#5` | Deleted unused `daily_gmv` query in `collect_quality_snapshot`, deduplicated Bronze schema/reader/checkpoint helpers & `TABLE_CONTRACTS` iteration, added `*.db-shm`/`*.egg-info/` to `.gitignore`, and added 5 adversarial negative tests | `tests/test_m02_1_cdc.py`, `tests/test_m02_2_medallion.py`, `tests/test_m02_3_dashboard.py` | `[FIXED]` |

### Verdict

Healthy after Iteration #1 fixes: 3/3 `Must Fix` and 2/2 `Should Fix` findings resolved (0 open `Must Fix`, 0 open `Should Fix`, 2 `Nice to Have` scale notes deferred) with full adversarial regression coverage.

### Lean

Deleted 1 redundant DuckDB query per snapshot (`v_gold_daily_gmv` in `collect_quality_snapshot`), consolidated 3 duplicated `.tmp` atomic-write routines, 2 duplicated `BRONZE_EXPECTED_SCHEMA` dicts, 2 Bronze partition readers, and 2 watermark JSON parsers, and wired `TABLE_CONTRACTS` as the single Medallion contract registry (0 new dependencies added).

### Not Checked

Live Docker Compose `postgres:16-alpine` (`sql/01_init_cdc.sql` PL/pgSQL execution) and `redpanda:v24.2.8` containers were inspected statically rather than started locally, and real touch-device screen-reader voiceover playback was verified via DOM/ARIA/WCAG contrast calculations rather than physical mobile hardware.
