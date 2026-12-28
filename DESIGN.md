# LakePulse Design Direction (`DESIGN.md`)

## Identity & Purpose
- **Product:** LakePulse (Real-Time CDC & Medallion Lakehouse Status and Data Quality Ledger)
- **Audience:** Data and platform engineers verifying change-data-capture freshness, contract quarantine rates, and wallet-to-order ledger reconciliation.
- **Core Job:** Spot contract violations or ledger discrepancies quickly, trace their exact Medallion layer (`OLTP -> Bronze -> Silver/Quarantine -> Gold`), and trigger or refresh a pipeline wave.

## Dials & Design Read
- **Dial:** `ENERGY 1 / RHYTHM 2 / MOTION 1`
- **Reading this as:** Operational data quality ledger for engineers, in a crisp archival telemetry style, dial `ENERGY 1 / RHYTHM 2 / MOTION 1`.
- **Rhythm:** Asymmetric top lineage strip (1:2 split between current watermark/layer health and pipeline controls) followed by full-width DuckDB/Polars analytical tables that reflow into stacked cards on narrow containers.
- **Motion:** Subtle hover and focus-visible transitions only (`120ms ease`). Zero endless pulses, floating loops, or decorative spinners.

## Color System (3 Core + 1 Accent, WCAG AA Verified)
Both Light and Dark schemes are supported via `<meta name="color-scheme" content="light dark">` and CSS `light-dark()`. All foreground/background pairs exceed `4.5:1` for normal text and `3:1` for borders and UI boundaries.

| Token | Light | Dark | Role |
|---|---|---|---|
| `--bg` | `#F7F6F2` | `#0F1419` | Page canvas (warm stone / deep slate) |
| `--surface` | `#FFFFFF` | `#171E26` | Card and table surface |
| `--surface-alt` | `#EEEDE8` | `#1F2833` | Sticky headers and subtle zebra/callout fill |
| `--border` | `#5E5C54` | `#7D8896` | Control borders and high-contrast dividers (`>= 4.6:1`) |
| `--divider` | `#D4D1C7` | `#2E3A47` | Hairline table row separators |
| `--fg` | `#16181D` | `#F2F4F7` | Primary ink (`16.4:1+` on canvas) |
| `--fg-muted` | `#4E525D` | `#B4BDC8` | Secondary labels and metadata (`7.2:1+` on canvas) |
| `--accent` | `#0B5568` | `#4CC3D9` | Primary CTA, active tab/filter, focus highlight |
| `--accent-fg` | `#FFFFFF` | `#0F1419` | Text inside `--accent` filled buttons (`8.3:1+`) |
| `--ok` | `#145A32` | `#5CD68D` | Contract PASS / Reconciliation MATCHED text |
| `--warn` | `#8F2D14` | `#FF8A75` | Quarantine / Discrepancy alert text |

## Typography & Motif
- **UI Sans:** `system-ui, -apple-system, "Segoe UI", Roboto, sans-serif` for clean legibility across OS platforms without external font network dependencies.
- **Technical Mono:** `ui-monospace, SFMono-Regular, Menlo, Consolas, monospace` with `font-variant-numeric: tabular-nums` exclusively for LSN watermarks, table row counts, monetary totals, SKUs, and rule codes.
- **Identity Motif:** Left-aligned 4-stage Medallion pipeline bar (`OLTP WAL -> Bronze -> Silver -> Gold`) paired with tabular contract pass/quarantine ratios.

## Layout, States & Accessibility Rules
- **Breakpoints & Containers:** Fluid 3-stage layout (`< 600px` single-column stacked cards, `600px..960px` two-column summary grid, `> 960px` full operational grid). Data tables use `@container (width < 600px)` to stack rows with CSS `::before` column labels.
- **Touch & Keyboard:** All buttons, theme toggles, and filter controls enforce `min-block-size: 44px`, `gap >= 8px`, native `<button>`/`<input>`/`<select>` semantics, skip link, and a `3px` `:focus-visible` outline.
- **UI States:** Explicit **Empty** (actionable "Run Sample CDC Wave" prompt), **Loading** (progress indicator with status text), and **Error** (actionable retry banner) states.
- **Editorial Discipline:** Zero em dashes (U+2014), zero decorative emojis, and zero invented statistics. Every metric traces directly to LakePulse Parquet/SQLite/DuckDB state.
