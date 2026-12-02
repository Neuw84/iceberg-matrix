# Iceberg Compatibility Matrix — Project Guide

## Project Overview

A React single-page application that displays an interactive compatibility matrix for Apache Iceberg features across cloud platforms and open-source engines. A top-level Engines / Ingestion / Catalogs toggle (in that order) switches between three datasets: the engines matrix (default, one column per engine with V2/V3 version chips, transition cells where versions differ, an AWS S3-mode toggle, and a Compare differences table) an ingestion matrix (tools that write Iceberg data from a source but are not built for reading it: Kafka Connect, Data Firehose, OLake Go, Pixeltable, Fivetran Managed Data Lake and Arc, scored on a reduced write-oriented feature set), and a catalogs openness-rubric matrix (11 Iceberg catalogs scored against 6 openness criteria). Built with Vite, TypeScript, React 19.2, and Tailwind CSS. Deployed to GitHub Pages via GitHub Actions.

## Project Structure

```
├── .github/workflows/       # CI (PR validation) and Deploy (GitHub Pages) pipelines
├── .kiro/specs/              # Kiro spec documents (requirements, design, tasks)
├── public/
│   ├── logos/                # SVG logos for each platform/engine
│   └── iceberg-logo.png
├── src/
│   ├── components/           # React UI components
│   │   ├── CompatibilityMatrix.tsx   # Main matrix grid
│   │   ├── ComparisonSummary.tsx     # Compare mode: version differences-only table
│   │   ├── DetailPopover.tsx         # Popover with support details
│   │   ├── FeatureRow.tsx            # Single feature row in the matrix
│   │   ├── FilterPanel.tsx           # Sidebar filters (version, platform, category, etc.)
│   │   ├── SupportCell.tsx           # Individual cell showing support level
│   │   └── ViewToggle.tsx            # Top-level Engines/Ingestion/Catalogs view switcher
│   ├── data/                 # JSON data files
│   │   ├── features.json             # Engine feature definitions and categories
│   │   ├── load-data.ts              # Merges nested per-engine files; default dataset is bundled, S3 Tables / Snowflake external variants load on demand
│   │   ├── view-data.ts              # One entry point per view: peek/load/preload a dataset (Catalogs, Ingestion and variants are lazy)
│   │   ├── engine-variants/          # Lazy engine variants: aws-s3tables.ts, snowflake-external.ts
│   │   ├── load-catalogs.ts          # Merges per-catalog files into the catalogs CompatibilityData
│   │   ├── catalogs.test.ts          # Structural tests for the catalogs dataset (extension point: EXPECTED_CATALOG_IDS)
│   │   ├── load-ingestion.ts         # Merges per-tool files into the ingestion CompatibilityData
│   │   ├── ingestion.test.ts         # Structural tests for the ingestion dataset (extension point: EXPECTED_INGESTION_IDS)
│   │   ├── ingestion/                # Ingestion-tool dataset (write-oriented, reduced feature set)
│   │   │   ├── features.json         # 17 write-oriented features, versions v2/v3
│   │   │   └── <tool-id>/<tool-id>.json   # One folder+file per tool (arc, aws-firehose, fivetran-managed-data-lake, kafka-connect, olake-go, pixeltable)
│   │   ├── catalogs/                 # Catalogs openness-rubric dataset
│   │   │   ├── features.json         # 3 spec-support features + 6 rubric criteria
│   │   │   └── <catalog-id>/<catalog-id>.json   # One folder+file per catalog (11 today)
│   │   └── platforms/                # Nested per-vendor / per-engine platform + support data
│   │       ├── aws/                  # split first by S3 mode, then by engine
│   │       │   ├── s3buckets/        # AWS in S3-buckets mode (exported as `data`)
│   │       │   │   ├── athena/athena.json
│   │       │   │   ├── athena-duckdb/athena-duckdb.json   # Athena powered by DuckDB (Preview), docs-based
│   │       │   │   ├── emr/emr.json
│   │       │   │   ├── glue/glue.json
│   │       │   │   ├── managed-flink/managed-flink.json
│   │       │   │   └── redshift-s3/redshift-s3.json
│   │       │   └── s3tables/         # AWS in S3-Tables mode (lazy chunk, loaded on demand)
│   │       │       ├── athena/athena.json
│   │       │       ├── athena-duckdb/athena-duckdb.json
│   │       │       ├── emr/emr.json
│   │       │       ├── glue/glue.json
│   │       │       ├── managed-flink/managed-flink.json
│   │       │       └── redshift-s3/redshift-s3.json
│   │       ├── gcp/                  # dataproc/, plus BigQuery split by table type:
│   │       │   ├── managed/bigquery/bigquery.json     # Apache Iceberg managed tables (BigQuery dataset)
│   │       │   └── lakehouse/bigquery/bigquery.json   # Lakehouse runtime catalog tables (Iceberg REST)
│   │       ├── azure/                # fabric/ (synapse removed: Microsoft directs Synapse Spark to Fabric)
│   │       ├── databricks/           # databricks/
│   │       ├── snowflake/            # split by Iceberg storage mode:
│   │       │   ├── managed/snowflake/snowflake.json   # Snowflake-provided storage
│   │       │   └── external/snowflake/snowflake.json  # external volume (customer S3)
│   │       └── oss/                  # duckdb/, clickhouse/, daft/, spark/,
│   │                                 # spark-gluten/, spark-comet/, flink/,
│   │                                 # trino/, impala/, pyiceberg/, polars/, doris/, databend/
│   ├── utils/                # Pure utility functions
│   │   ├── comparison.ts             # Comparison logic between platforms
│   │   ├── filters.ts                # Filter + search logic (search matches engines first, else feature rows)
│   │   └── support.ts                # Support level helpers
│   ├── types.ts              # TypeScript type definitions
│   ├── App.tsx               # Root app component
│   ├── App.test.tsx          # App-level tests
│   ├── main.tsx              # Entry point
│   ├── index.css             # Tailwind directives + global styles
│   └── test-setup.ts         # Vitest setup (jest-dom matchers)
├── tests/                    # Engine feature-test suites (measure the matrix cells for real)
│   ├── spark_fixture.py              # Shared helper: Spark/Java-API/DuckDB fixtures in the REST catalog
│   ├── iceberg_feature_tests.py      # Spark (OSS + AWS EMR/Glue modes)
│   ├── duckdb_feature_tests.py, pyiceberg_feature_tests.py, daft_feature_tests.py, polars_feature_tests.py,
│   ├── clickhouse_feature_tests.py, flink_feature_tests.py, trino_feature_tests.py   # other OSS engines
│   ├── databricks_/snowflake_/redshift_feature_tests.py     # cloud engines (need creds)
│   └── docker/                       # Polaris + RustFS stack (docker-compose.polaris.yml,
│                                     # start/stop-polaris.sh, env.sh) and Flink cluster
├── index.html                # Vite HTML entry
├── vite.config.ts            # Vite + Vitest config
├── tailwind.config.js        # Tailwind configuration
├── tsconfig.json             # TypeScript project references
├── eslint.config.js          # ESLint flat config
└── package.json
```

## Tech Stack

- React 19.2 + TypeScript 5.9
- Vite 8 (build + dev server)
- Tailwind CSS 3
- Vitest 4 + Testing Library + fast-check (property-based tests)
- ESLint 9 (flat config)
- GitHub Actions (CI on PRs, deploy on push to main)

## Available Scripts

| Command          | Description                              |
|------------------|------------------------------------------|
| `npm run dev`    | Start Vite dev server                    |
| `npm run build`  | Type-check + production build            |
| `npm run lint`   | Run ESLint                               |
| `npm test`       | Run Vitest (single run)                  |
| `npm run preview`| Preview production build locally         |

## Data Model

Support data follows the key pattern `{platformId}:{featureId}:{version}` (e.g. `aws-athena:read-support:v2`).

Each entry has:
- `level`: `"full"` | `"partial"` | `"none"` | `"unknown"`
- `notes`: Human-readable explanation
- `caveats`: Array of strings with limitations
- `links`: official references if available

Engine platforms are grouped by: AWS, GCP, Azure, Databricks, Snowflake, Alibaba Cloud, 3rd Party. Catalogs are grouped by: Proprietary, Open Source.

Engine features are categorized into: row-level-operations, schema-management, partitioning, table-management, read-write, catalog-support, v3-data-types. Deletion Vectors and Lineage Tracking (V3-only) live under row-level-operations. Catalog features all use the single category: openness-rubric.

Versions: engine support entries use `v2`/`v3`. The catalogs dataset has no version dimension, so all its entries use the single synthetic version `current` (e.g. `snowflake-horizon:managed-offering:current`). The UI hides version chrome when the version is `current` (no V2/V3 version chips, no per-row version badge, no version line in the popover).

## Data Architecture

Platform data lives under `src/data/platforms/` in a nested per-vendor / per-engine hierarchy. There are exactly six vendor folders: `aws`, `gcp`, `azure`, `databricks`, `snowflake`, and `oss` (all lowercase).

### Per-engine layout

Each vendor folder holds one subfolder per engine, and each engine subfolder contains a single JSON file named after the engine (e.g. `gcp/bigquery/bigquery.json`). An engine file mirrors the vendor-file shape but holds exactly one engine's data:

```jsonc
{
  "platforms": [ /* exactly one Platform object */ ],
  "support":    { /* only this engine's "{id}:{featureId}:{version}" entries */ }
}
```

### Engine subfolder naming (vendor-prefix omission)

The engine subfolder name is derived from the platform `id` by dropping the leading vendor prefix and its trailing hyphen:

- `google-bigquery` → `bigquery`, `aws-redshift-s3` → `redshift-s3`, `aws-managed-flink` → `managed-flink`.
- An id without a vendor prefix keeps its name: `duckdb` → `duckdb`, `snowflake` → `snowflake`, `kafka-connect` → `kafka-connect`.

Two engines within the same vendor must never derive to the same subfolder name.

### AWS dual-mode layout

AWS is split first by S3 mode and then by engine. `aws/s3buckets/` and `aws/s3tables/` each contain the same per-engine subfolders — `athena`, `athena-duckdb`, `emr`, `glue`, `managed-flink`, `redshift-s3`. The two modes hold separate compatibility data for S3 buckets vs S3 Tables.

`athena-duckdb` (platform id `aws-athena-duckdb`, "Athena SQL (duck)") is the Athena engine powered by DuckDB, in preview since December 2026, rendered as its own column next to `athena` (Athena engine version 3, Trino-based). Its cells come from the Athena DuckDB user guide (`docs.aws.amazon.com/athena/latest/ug/use-duckdb.html` and the `duckdb-*` pages), not from a feature suite. Where the Athena docs are silent, the rating falls back to the measured DuckDB OSS data (`oss/duckdb/duckdb.json`), with an "Inferred from the DuckDB Iceberg extension" caveat and at most `partial`. Main differences from DuckDB OSS: no MERGE INTO, no partition evolution (`SET PARTITIONED BY`), no compaction or other maintenance function, no ATTACH (only the Glue Data Catalog and S3 Tables through `s3tablescatalog`), and V3 known issues (a query result cannot contain a VARIANT, nested non-null defaults, unknown-type reads). Athena engine version 3 cannot read V3 tables, so V3 table-creation and read cells carry that caveat.

### How the loader merges the data

`src/data/load-data.ts` uses explicit static imports of each engine's JSON file (no `import.meta.glob`) and concatenates them in a fixed order:

- AWS engines first, in the order `athena`, `athena-duckdb`, `emr`, `glue`, `managed-flink`, `redshift-s3`.
- Then the non-AWS vendors in the order `gcp`, `azure`, `databricks`, `snowflake`, `oss`.

The **default** dataset (`data`: S3 buckets + Snowflake managed) is built eagerly and ships in the first-load bundle, so the page renders with no loading step. The other three (AWS mode × Snowflake mode) combinations need the S3 Tables files and/or the Snowflake external file, which live in `src/data/engine-variants/` and are fetched on demand through `loadEngineData(awsS3Mode, snowflakeMode)` (cached, so each dataset keeps a stable object identity for React memoization). `peekEngineData` returns an already-loaded dataset synchronously. `features` and `versions` come unchanged from `features.json`. The fixed import order makes the merged platform order and support map deterministic, independent of filesystem enumeration. `src/data/load-data.test.ts` loads all four through `loadEngineData`, so it validates the real lazy path.

### Lazy loading (keep the first load small)

Only the default engines dataset is in the first-load bundle. **Catalogs**, **Ingestion**, the **S3 Tables** engine variant, the **Snowflake external** variant and the **BigQuery Lakehouse** variant are separate chunks fetched on first use (measured: first-load data 152 kB to 107 kB gzip; see issue #88 for the next step).

- `src/data/view-data.ts` is the single entry point: `peekViewData` (already loaded?), `loadViewData`, `preloadView`, and `lastViewData` (the previous dataset of a view). `src/hooks/useViewData.ts` wraps it for `App.tsx`. While a variant loads, the previous table of that view stays on screen (dimmed, `aria-busy`); a first-time view shows "Loading…", and a failed fetch shows a Retry button. Hovering or focusing a tab calls `preloadView`, so the chunk is usually ready by the click.
- `vite.config.ts` `manualChunks` gives each lazy dataset its own chunk (`data-catalogs`, `data-ingestion`, `data-aws-s3tables`, `data-snowflake-external`, `data-bigquery-lakehouse`). **Their rules must stay above the catch-all `matrix-data` rule**: a file under `src/data/` that falls through to `matrix-data` is downloaded on first load.
- **Do not statically import** `load-catalogs`, `load-ingestion`, `engine-variants/*` or the `s3tables` / `snowflake/external` / `gcp/lakehouse` JSON files from app code: a single static import silently moves that data back into the first-load bundle. Tests may import them.
- Tests that open Catalogs or Ingestion use the `openView` helper in `App.test.tsx`, which waits for the "Loading…" state to clear. Going back to Engines is synchronous.
- Logos: the header logo is `fetchPriority="high"`; column-header logos are `loading="lazy"` with explicit `width`/`height`.

### Snowflake dual-storage layout

Snowflake mirrors the AWS dual-mode pattern, split by Iceberg storage option rather than by engine: `snowflake/managed/snowflake/snowflake.json` (Snowflake-provided storage, `EXTERNAL_VOLUME = SNOWFLAKE_MANAGED`) and `snowflake/external/snowflake/snowflake.json` (customer cloud storage through an external volume). Both files carry the same platform id `snowflake`, so filters and the matrix column survive the toggle; the mode is expressed by which file the merge includes in the Snowflake slot (between `databricks` and the OSS block). The UI switch is a pill in the Snowflake group header (Snowflake / External), state owned by `App.tsx` as `snowflakeMode` (default `"snowflake"`), gated exactly like the AWS toggle (engines view only, hidden when Snowflake platforms are filtered out).

### BigQuery dual-table-type layout

BigQuery follows the Snowflake pattern, split by Iceberg table type: `gcp/managed/bigquery/bigquery.json` (Apache Iceberg managed tables: created in a BigQuery dataset `WITH CONNECTION`, only BigQuery writes them, always format-version 2, metadata exported for other engines) and `gcp/lakehouse/bigquery/bigquery.json` (tables in the Lakehouse runtime catalog, shared over Iceberg REST with Spark/Trino/Flink). Both files carry the platform id `google-bigquery`; the merge puts the selected file at the head of the GCP block, before `dataproc`. The managed file is bundled, the Lakehouse file is the lazy `engine-variants/bigquery-lakehouse.ts` chunk. The UI switch is a Managed / Lakehouse pill in the GCP group header, state owned by `App.tsx` as `bigqueryMode` (default `"managed"`, URL `bq=lakehouse`), engines view only, and keyed on the BigQuery column (not the group, which also holds Managed Spark). Catalog cells (federation, REST, Google Lakehouse) describe the engine rather than the table type and are identical in both files. Both files were measured by `tests/bigquery_feature_tests.py` (see Engine Feature Tests).

### Ingestion dataset

The Ingestion view covers tools whose job is to **write** Iceberg data from a source (a Kafka topic, a Kinesis stream) and which are not built for reading it. Today: Apache Iceberg **Kafka Connect** sink, Amazon **Data Firehose**, **OLake Go**, Fivetran **Managed Data Lake**, **Pixeltable** (batch export of AI-derived tables and query results through PyIceberg) and **Arc** (a time-series database that registers its own Parquet files into Iceberg tables by reference). They are deliberately not in the engines dataset (a regression guard in `load-data.test.ts` keeps them out).

- Data lives in `src/data/ingestion/`, independent from the engines data. `features.json` is a **reduced, write-oriented feature set** (17 features, versions `v2`/`v3`): append, upsert/delete (CDC), merge-on-read, equality/position deletes, deletion vectors, auto table creation, auto schema evolution, type promotion, table maintenance, branching, hidden partitioning, catalog integration (Glue, REST), and V3 variant / shredded variant. Read-oriented features (read support, time travel, statistics, bloom filters, query-time catalogs) are intentionally absent; `ingestion.test.ts` fails if one is added. Ids are reused from the engines set where the meaning matches, but descriptions are rewritten for a write-only tool, and a new `ingestion-write` category ("Write Path") holds append, upsert and merge-on-read.
- Each tool lives in `ingestion/<tool-id>/<tool-id>.json` with one platform object and a support entry for every feature × version. Groups: `AWS` (Firehose), `3rd Party` (Kafka Connect, Fivetran Managed Data Lake).
- `src/data/load-ingestion.ts` mirrors the other loaders: explicit static imports in a fixed order, exporting `dataIngestion`. `src/data/ingestion.test.ts` validates structure, full coverage, link shape, group contiguity, and that the merged dataset matches the files on disk. Its `EXPECTED_INGESTION_IDS` array is the extension point.
- **Rate on writes, not reads**, like the engines view's delete/DV/lineage rows. Both ratings were checked against primary sources, not the previous placeholder files:
  - **Kafka Connect** ships *inside Apache Iceberg* (no separate version line; the legacy Tabular connector stopped at 0.6.19). Current release **Iceberg 1.12.0** (2026-09-30) added variant shredding for Kafka Connect (apache/iceberg#17520), and the sink converts values to the `VARIANT` type, so writing V3 tables is supported. It is **append-only**: its task writers (`UnpartitionedWriter`, `PartitionedAppendWriter`) only append, there is no CDC/upsert setting, and the experimental `DebeziumTransform` / `DmsTransform` only add `_cdc.*` metadata columns. So upserts, equality/position deletes, deletion vectors and merge-on-read are `none`.
  - **Data Firehose** supports **V2 tables only** (AWS prerequisites page; Iceberg library 1.5.2), Parquet, and merge-on-read. It applies per-record insert/update/delete keyed on `UniqueKeys` or `identifier-field-ids` (an update is a delete file plus an insert), needs pre-existing tables created through Iceberg's `GlueCatalog` API, and does no schema evolution. **Every V3 cell is `none`** (guarded by a test). Its deletes are equality deletes (keyed on `UniqueKeys` / `identifier-field-ids`); AWS's docs only say "delete file", so the delete type is stated from the maintainer, not from the docs.
  - **Fivetran Managed Data Lake** (Fivetran, id `fivetran-managed-data-lake`) writes **V2 tables only**, always copy-on-write (no delete files, no deletion vectors), unpartitioned, to the main branch only, through Fivetran Catalog (the primary Iceberg catalog; Iceberg metadata can additionally be published to AWS Glue and BigLake metastore, and OneLake's Delta metadata integration is not part of this Iceberg claim). `rest-catalog` is `none`: customer-provided REST catalog endpoints are not supported as ingestion targets, although the service itself writes through Fivetran Catalog's REST API. A sync can contain several atomic Iceberg commits, so no whole-sync atomicity is claimed. It applies upserts/deletes by primary key, handles schema evolution, changes a column type by replacing the column and rewriting files (rated `full` with a caveat), and runs table maintenance itself. Every V3 cell is `none`. Links cite only public Fivetran docs; internal sources must never appear in notes, caveats or link labels, and no public page is presented as proving the V2-only restriction.
- The AWS S3-mode and Snowflake storage toggles are engines-only. Firehose delivers to both S3 and S3 Tables, noted in the cell text rather than split into two datasets.

> Note: the original flat per-vendor files (`aws.json`, `aws-tables.json`, `gcp.json`, etc.) have been removed. The nested structure is the only source of truth that `load-data.ts` reads from.

### Catalogs dataset

The catalogs view has its own dataset under `src/data/catalogs/`, independent from the engines data:

- `catalogs/features.json` defines 9 features under the single version `current`: 3 spec-compliance features with category `spec-support` (`rest-spec-support` — Iceberg REST Catalog spec coverage, `v2-spec-support`, `v3-spec-support` — table-format version support) followed by the 6 openness-rubric criteria with category `openness-rubric` (`managed-offering`, `serves-own-irc`, `rw-foreign-irc`, `federation-broker`, `multi-engine-multi-cloud`, `governance-cred-vending`).
- Each catalog lives in `catalogs/<catalog-id>/<catalog-id>.json` with exactly one platform object and that catalog's 9 support entries keyed `<catalog-id>:<feature-id>:current`. Every cell carries a `links` entry pointing at its public source.
- Catalog ids today — Proprietary: `snowflake-horizon`, `aws-glue-data-catalog`, `databricks-unity`, `google-lakehouse-runtime-catalog`, `microsoft-onelake`, `fivetran-catalog`. Open Source: `apache-polaris`, `apache-gravitino`, `lakekeeper`, `project-nessie`, `unity-catalog-oss`.
- `src/data/load-catalogs.ts` mirrors `load-data.ts`: explicit static imports concatenated in a fixed order (Proprietary block first, then Open Source; within each group, source-scorecard score descending) and exports `dataCatalogs: CompatibilityData`. Groups must stay contiguous — the matrix group-header row spans consecutive columns.
- Ratings and notes are based on [Iceberg: The State of Catalogs](https://gitlab.com/hunt.dan/iceberg-state-of-catalogs), except **Fivetran Catalog** (`fivetran-catalog`, last in the Proprietary block), which is not in that scorecard and was assessed independently against the same rubric; the linked references are public documentation, but not every conclusion is attributed to those pages. Its `v3-spec-support` is `unknown` (customer-created V3 tables are unverified; Fivetran Managed Data Lake's own V2-only writing is a separate fact); the source rubric's `no_engine` scores map to level `none` with an explanatory caveat.
- `src/data/catalogs.test.ts` structurally validates the dataset (naming convention, full feature coverage, valid levels, `{label, url}` links) and that the merged `dataCatalogs` matches the files on disk. Its `EXPECTED_CATALOG_IDS` array is the extension point.

### View wiring

`App.tsx` holds a `viewMode` state (`"engines" | "ingestion" | "catalogs"`, default engines) switched by `ViewToggle` in the header (the only control in the header now). Each view keeps its own independent `FilterState` (engines and ingestion start at `selectedVersions: ["v2","v3"]`, catalogs at `["current"]`), so filters survive toggling and never leak across views. The catalogs view reuses `CompatibilityMatrix`, `FilterPanel` (with `entityLabel="Catalogs"`), and `DetailPopover`, but renders no AWS S3-mode toggle. The Iceberg version is a **multi-select chip group inside `FilterPanel`** ("VERSION", styled like the Platform/Category/Support chips), not a header switcher. By default **both V2 and V3 are selected** (`initialEngineFilters.selectedVersions: ["v2","v3"]`). The last selected version cannot be deselected, so the grid never loses its version dimension, and the chips are hidden in the catalogs view (whose single synthetic `current` version has no v2/v3 choice). The ingestion view reuses the same matrix, filter panel (entity label "Tools"), version chips, Compare button and detail popover as engines, since it has the same v2/v3 dimension; only the dataset, the reduced feature list and the intro text differ. The AWS S3-mode and Snowflake storage toggles are gated on `isEnginesView`, so they never show in the other views. Because the ingestion view has fewer columns, the matrix caps column width (`ENGINE_COL_MAX_WIDTH` in `matrixLayout.ts`) so it does not stretch each across half the screen; the 21-column engines view and 11-column catalogs view are unaffected.

**Search.** The box under SEARCH finds the active view's entities (engines, ingestion tools or catalogs) as well as features, and its placeholder, label and hint follow the view. If the text matches any entity (name, variant label, vendor or id, case-insensitive) only those columns are kept and every feature row stays; otherwise it filters feature rows by name. Entities win a tie on purpose: `snowflake` is both an engine and part of the `Snowflake Horizon Catalog` row, and intersecting them would leave one cell. A hint ("Showing N engines matching ...") states what matched. The logic is `platformMatchesQuery` / `featureMatchesQuery` in `src/utils/filters.ts`.

**One column per engine (not per version).** The grid renders a single column per platform; the version dimension lives *inside* each cell. `FeatureRow` restricts a cell's versions to `selectedVersions ∩ applicableVersions(feature, allVersions)` (via `src/utils/versions.ts`), then hands that version→entry list to `SupportCell`. `SupportCell` renders a **solid** cell when every version agrees (the common case) and a **transition cell** only when they differ: one segment per version laid out left to right (`V2 ✓ Full → V3 ✗ None`), each tinted with its own status and labelled with its version, with an arrow badge on every boundary and a purple frame. Segments share the cell width equally and use short labels (`Part.`, `Unk.`; full words stay in the aria-label/tooltip) so a transition cell is exactly as wide as a solid one. **All engine columns have the same fixed width**: the table uses `table-layout: fixed` with widths from `src/components/matrixLayout.ts` (`NAME_COL_WIDTH` 176, `ENGINE_COL_WIDTH` 110, the minimum that fits a two-segment cell), so a difference never widens its column. Because of the `applicableVersions` intersection, a V3-only feature (Deletion Vectors, Lineage Tracking, Variant Type) shows a single solid V3 cell even with both versions selected, never a bogus "V2 None / V3 Full" split. The frame, arrow and per-segment labels mean a difference is identifiable without relying on colour, and the row extends to 3+ segments when V4 lands.

Comparison is a **separate opt-in**, decoupled from version selection: a `compareMode` boolean on `FilterState` (default `false`) toggled by a **Compare** button next to the version chips. When on, `ComparisonSummary` renders a **differences-only table** (columns `Feature | Engine | <each selected version> | Change`) listing every (feature, engine) whose support level is not identical across the versions the feature applies to; agreeing pairs and single-version (e.g. V3-only) features are omitted. The rows come from `computeDifferences` in `src/utils/comparison.ts`, which intersects each feature with `applicableVersions`, marks non-applicable version columns `null` (rendered "—"), and classifies the move as Gained / Lost / Changed — a transition touching `unknown` is neutral "Changed", not an over-claimed gain/loss. It renders only when `compareMode && selectedVersions.length > 1`; the Compare button is disabled+greyed below two versions, and `compareMode` is cleared automatically when the selection drops to one. So "both versions selected" shows the single-column grid (with split cells) and no table until Compare is pressed.

Each feature row also shows a version badge next to its name ("Positional Deletes V2/V3", "Deletion Vectors V3") computed by `src/utils/versions.ts` from the feature's `introducedIn` plus the optional `availableVersions`/`removedIn` bounds — so a future v4 (e.g. equality deletes being V2/V3-only) is a data-only change.

## Best Practices

### Adding a New Platform or Engine

1. Create the engine subfolder under its vendor folder using the prefix-less name (e.g. platform `google-bigquery` → `src/data/platforms/gcp/bigquery/`). For AWS, create it under both `aws/s3buckets/<engine>/` and `aws/s3tables/<engine>/`.
2. Add the engine's JSON file named after the subfolder (e.g. `bigquery/bigquery.json`) containing a single platform object under `"platforms"` and a support entry for every feature × version combination under `"support"`.
3. Wire the new engine into `src/data/load-data.ts`: add an explicit static `import` for the engine JSON file and append it to the correct ordered array (`awsBucketsEngines` for the AWS S3 buckets variant; `preSnowflakeEngines`, `alibabaEngines` or `postSnowflakeEngines` for the other vendors) at the right position in the merge order (AWS first, then gcp, azure, databricks, snowflake, alibaba, oss). **Exceptions:** an AWS S3 Tables file goes in `src/data/engine-variants/aws-s3tables.ts`, and a Snowflake external-volume file in `src/data/engine-variants/snowflake-external.ts`; these are lazy chunks, so never import them from `load-data.ts`.
4. If the platform needs a logo, add an SVG to `public/logos/`.
5. Run `npm run build` and `npm test` to verify nothing breaks.

### Adding a New Feature

1. Add the feature definition to `src/data/features.json`.
2. Add support entries for the new feature across all existing platforms in each engine's JSON file under `src/data/platforms/`.
3. Remember about adding caveats or links where relevant ( official docs).

### Adding a New Catalog

1. Create `src/data/catalogs/<catalog-id>/<catalog-id>.json` with one platform object (`group` either `"Proprietary"` or `"Open Source"`; `category` `"cloud"` for proprietary, `"open-source"` for OSS) and one support entry per rubric feature, keyed `<catalog-id>:<feature-id>:current`. Give every cell a `Source` link.
2. Add the catalog id to `EXPECTED_CATALOG_IDS` in `src/data/catalogs.test.ts`.
3. Wire it into `src/data/load-catalogs.ts`: add a static `import` and slot it into `catalogFiles` inside its group's block (groups must stay contiguous; order within a group is score descending).
4. Optionally register a logo in the `PLATFORM_LOGOS` maps in `CompatibilityMatrix.tsx` and `FilterPanel.tsx` if a suitable file exists in `public/logos/`.
5. Run `npm test` — the structural suite catches missing coverage, bad keys, or a file that exists on disk but is missing from the loader.

### Adding a New Ingestion Tool

1. Create `src/data/ingestion/<tool-id>/<tool-id>.json` with one platform object (`group` `"AWS"` or `"3rd Party"`) and a support entry for every feature in `ingestion/features.json` × both versions. Rate **write** capability and cite a primary source (docs or source code) for each cell; use `"unknown"` for anything undocumented.
2. Add the tool id to `EXPECTED_INGESTION_IDS` in `src/data/ingestion.test.ts`.
3. Wire it into `src/data/load-ingestion.ts` (groups must stay contiguous: AWS first, then 3rd Party).
4. Optionally register a logo in the `PLATFORM_LOGOS` maps in `CompatibilityMatrix.tsx` and `FilterPanel.tsx`.
5. Run `npm test`. To add a feature, add it to `ingestion/features.json` and a v2 and v3 entry to every tool file; keep it write-oriented.

### Adding a New Rubric Criterion

1. Add the feature to `src/data/catalogs/features.json` (category `"openness-rubric"`, `introducedIn`/`versions` `"current"`).
2. Add a support entry for it to every catalog file. The tests enforce full feature × catalog coverage.

### Code Conventions

- Components are functional React with hooks, no class components.
- All data types live in `src/types.ts`.
- Utility functions are pure (no side effects) and live in `src/utils/`.
- Tailwind for styling — no CSS modules or styled-components.
- Tests use Vitest + Testing Library. Property-based tests use fast-check.

### CI/CD

- PRs trigger lint → test → build validation.
- Pushes to `main` trigger test → build → deploy to GitHub Pages.
- The deploy workflow sets a `BASE_URL` env var, but it has no effect: `vite.config.ts` hard-codes `base: '/'`, which is what the custom domain needs. The site is served from the apex, not a repo subpath.
- Node 24 has to be kept in two independent places, which is easy to get wrong:
  1. `node-version: 24` on `actions/setup-node` — the Node that runs *our* build and tests.
  2. The action versions themselves — each action declares its own `runs.using`, and older majors are pinned to the deprecated `node20`. Setting `node-version` does nothing for these.
  Both are on Node 24 today. When bumping, check the runtime rather than assuming a version number implies it: `curl -s https://raw.githubusercontent.com/<owner>/<repo>/<tag>/action.yml | grep 'using:'`. Do not fall back to `ACTIONS_ALLOW_USE_UNSECURE_NODE_VERSION`.

### Data Integrity

- Data is split into nested per-vendor / per-engine files under `src/data/platforms/` and merged at import time by `src/data/load-data.ts`. The nested structure is the single source of truth that `load-data.ts` reads from; there is no aggregated JSON file to keep in sync. The default dataset is bundled; the S3 Tables and Snowflake external variants load on demand (see Lazy loading).
- Each engine file holds exactly one platform object plus only that platform's support entries. The loader concatenates the engine files in a fixed order, so the merged platform order and support map are deterministic regardless of filesystem enumeration.
- Firehose and Kafka Connect live in the separate ingestion dataset (`src/data/ingestion/`, merged by `src/data/load-ingestion.ts`) and are not part of the engines data. The ingestion feature list is its own file; keep it write-oriented and separate from `src/data/features.json`.
- Feature definitions live in `src/data/features.json` (single source of truth for engine features and versions). The catalogs view has its own `src/data/catalogs/features.json`; keep them separate — external tooling counts every feature in the engines file for coverage.
- The catalogs dataset follows the same rules via `src/data/load-catalogs.ts`: one file per catalog, fixed merge order, groups contiguous. `src/data/catalogs.test.ts` enforces its structure.
- Every platform must have entries for all features × all versions. Missing entries will show as blank cells in the matrix.
- Use `"unknown"` level when a platform hasn't announced support for a feature yet, rather than omitting the entry.

### Engine Feature Tests (`tests/`)

- Every OSS suite runs against one shared Iceberg REST catalog: Apache Polaris 1.7 + RustFS from `tests/docker/docker-compose.polaris.yml` (`./tests/docker/start-polaris.sh` / `stop-polaris.sh`; `source tests/docker/env.sh` for the env vars). Catalog `demo`, REST base `http://127.0.0.1:8181/api/catalog`, OAuth2 client credentials `root:s3cr3t` with scope `PRINCIPAL_ROLE:ALL`, RustFS `rustfs:rustfs12345` on `:9000`. Polaris (unlike the old Lakekeeper stack) accepts V3 GEOMETRY schemas; `DROP_WITH_PURGE_ENABLED` is on because Flink's DROP TABLE purges.
- `tests/spark_fixture.py` is the shared producer: a cached local PySpark session on that catalog (`create_fixture` for merge-on-read / copy-on-write tables, `write_equality_delete` / `create_equality_delete_fixture` using the Iceberg Java API through the Spark JVM, `create_column_default_fixture`, storage-level inspectors) plus DuckDB-backed producers (`create_geometry_fixture`, `create_timestamp_ns_fixture`) for the V3 columns Spark's connector cannot write. Suites measure the half they can exercise (e.g. an engine without DML measures whether it *reads* an equality delete) instead of hardcoding `skip`/`fail`; a test may only report `skip` when the dependency is genuinely absent (no Spark, no AWS creds).
- Run suites one at a time; Spark + Flink Docker concurrently OOM-kills the Flink containers (exit 137) and produces an invalid run. Compile with Python 3.11 (`uv run --python 3.11 python -m py_compile tests/<suite>.py`) — 3.11 rejects backslashes in f-string expressions.
- Each suite exits non-zero on `discrepancies > 0 || errors > 0`. A discrepancy is a measured result that disagrees with the matrix JSON; treat it as a proposed matrix edit to confirm with the user, never as a test bug to silence.
- Workflows `iceberg-`, `duckdb-`, `pyiceberg-`, `daft-`, `polars-`, `flink-`, `clickhouse-`, `trino-tests.yml` start Polaris, install Java 17 + PySpark + the Iceberg 1.11 jars where the fixture is needed, and post the report as a PR comment.
- DuckDB (`duckdb_feature_tests.py`, compared with `src/data/platforms/oss/duckdb/duckdb.json`) is pinned to `duckdb==2.0.0` in `duckdb-tests.yml` (DuckDB 2.0 needs Python >= 3.11). It selects data files with `iceberg_metadata().manifest_content = 'DATA'` (the per-file `content` column renamed `EXISTING` to `DATA` in 2.0), attaches the catalog with the 2.0 `URI` option, and runs every version-agnostic test once on V2 and once on V3 tables (`_catalog_connection` returns the `_VersionedConnection` wrapper, which adds `'format-version'` to `CREATE TABLE ib.*`; DuckDB's grammar wants `WITH (...)` *after* `PARTITIONED BY`). The `pyiceberg-`, `trino-` and `daft-tests.yml` workflows pin `duckdb==2.0.0` too; they only build fixtures (via `create_duckdb_fixture` in `tests/spark_fixture.py`, which uses the 2.0 `URI` ATTACH option).
- Polars (`polars_feature_tests.py`, compared with `src/data/platforms/oss/polars/polars.json`, Polars 2.2.0) is driven through the Polars API only: the DataFrame functions (`pl.scan_iceberg`, `DataFrame.write_iceberg`, `LazyFrame.sink_iceberg`, `pl.delete_iceberg`) and, since 2.2, Iceberg SQL on a catalog attached with `SQLContext.register_catalog` (`_sql` / `_sql_try`: CREATE TABLE ... WITH, INSERT, UPDATE, DELETE, MERGE INTO, ALTER TABLE columns / SET PARTITIONED BY / branches and tags, FOR VERSION|TIMESTAMP AS OF, CALL rewrite_data_files). SQL DML is copy-on-write (a SQL DELETE on a merge-on-read table writes no delete file), there is no snapshot expiry or orphan removal, and no write targets a branch; PyIceberg is used to build the `catalog=` Polars needs, to create fixtures Polars cannot (partition specs, int32 columns) and to inspect the files Polars wrote. Polars delegates to PyIceberg: `write_iceberg` and `delete_iceberg` go through PyIceberg's append/delete (copy-on-write only), the scan falls back to PyIceberg when the native `polars-iceberg` reader cannot handle a table (equality deletes then fail), and `sink_iceberg` writes Parquet natively and commits through PyIceberg. Like the DuckDB suite, it runs every version-agnostic test once on V2 and once on V3 tables (`main` loops over `FORMAT_VERSIONS`, env `POLARS_FORMAT_VERSIONS`; `CURRENT_VERSION` picks the table version; the V3-only tests carry `@_v3_only`, run once and report v3) and `_check_format` asserts each measured table's `format-version` from the catalog metadata, so a "V3 pass" cannot silently measure V2 tables. Polars SQL can create an empty V3 table (`WITH ('format-version'='3')`) and apply metadata-only changes to one (ALTER columns and types, tags, branches), but cannot write data to one: every data write is refused, by PyIceberg ("Cannot write manifest for table version: 3") or by Polars itself ("... an Iceberg v3 table is not supported yet"); `V3_WRITE_FRAGMENTS` lists both. V3 tables therefore come from Spark (data), PyIceberg (empty tables with a partition spec or properties) or DuckDB (GEOMETRY, timestamp_ns), and the V3 verdict records the reads and the refusal of each write path, so the V3 write cells (insert, delete, deletion vectors, lineage, ...) are `none`. A SQL/SQLite catalog cannot hold V3 tables at all (PyIceberg raises `NotImplementedError`). Verdict mapping is exact (`compute_match`): `pass` with no `partial_reason` must be `full`, `pass` with a `partial_reason` (a gap the test itself found, or a V3 cell Polars can only read) must be `partial`, `fail` must be `none`; skip/error are not compared. `sink_iceberg` takes no S3 settings from the catalog: the suite passes `storage_options` and sets an empty `AWS_SESSION_TOKEN` at import, so an ambient AWS profile cannot add a session token RustFS rejects ("invalid token2"). Polars 2.2 drops empty `storage_options` values, so the old empty `s3.session-token` option alone no longer guards against it. The suite needs `polars[iceberg]` and `pyiceberg[sql-sqlite,pyarrow,pyiceberg-core]==0.12.0` (Polars requires PyIceberg >= 0.12.0, so it cannot share `tests/requirements.txt`, which pins 0.11.1); `polars-tests.yml` pins `polars[iceberg]==2.2.0`. `read-support` is `partial` on V2 as well as V3: the test attaches a real equality delete (Iceberg Java API) to a table and asserts that every reader fails to load it ("PyIceberg does not yet support equality deletes"), so a V2 `full` there would contradict the equality-deletes row. AWS Glue and Unity (V2) have a placeholder test that only reports `skip`, and Snowflake Horizon and Google Lakehouse (V2) have no test; all four are `partial` with an "Inferred" caveat that says so, and their V3 cells are `unknown`.
- BigQuery (`bigquery_feature_tests.py`) drives BigQuery through `google-cloud-bigquery` in either table type (`MATRIX_STORAGE_MODE=managed|lakehouse`), compared with `src/data/platforms/gcp/<mode>/bigquery/bigquery.json`. One-time resources: `GCP_PROJECT=<id> GCP_REGION=us-central1 infra/gcp/setup.sh` (private bucket, dataset, Cloud resource connection, Lakehouse catalog in credential-vending mode); then `source tests/gcp/env.sh` and `uv run --python 3.11 $GCP_UV_WITH python tests/bigquery_feature_tests.py`. Uses application-default credentials. In lakehouse mode `tests/spark_fixture.py` runs with `ICEBERG_CATALOG_FLAVOR=gcp-lakehouse` (same `local` catalog, Google auth, GCSFileIO, vended credentials) to make the fixtures BigQuery cannot: v3 tables, delete files, bucket partitions. BigQuery DDL only creates v2, but it writes v3 tables another engine created with `gcp.biglake.bigquery-dml.enabled=true` (only the owning engine can set it), so v3 write cells are measured on such tables. Evidence about what a write produced comes from the manifests (fastavro), because BigQuery's snapshot summaries carry only the operation. Its client job retry is disabled (it resubmits a failed job for 10 minutes); transient errors get a bounded retry. A full run takes about 30 minutes per mode. `tests/gcp/teardown.py` removes what an interrupted run left (never run it while a run is active).
- Managed Service for Apache Spark (`google-dataproc`, compared with `src/data/platforms/gcp/dataproc/dataproc.json`) runs the unmodified Spark suite on a serverless batch: `tests/gcp/run_managed_spark.py` uploads a bundle and submits `tests/gcp/managed_spark_entrypoint.py`, which downloads it (runtime 4.0 does not stage `--archives`), points the suite at the Lakehouse runtime catalog as a `type=rest` platform catalog, and uploads the report. Runtime 4.0 (Spark 4.2.0, Iceberg 1.12.0, Lightning Engine on by default); the batch runs as `icebergmatrix-spark` because end-user credentials need an interactive consent. The Lakehouse catalog answers a CreateTable it will not accept (V3 VARIANT, GEOMETRY) with HTTP 400; `_catalog_refused` in the Spark suite reports that as a measured fail rather than an error. The image lacks Iceberg's data module, so the Java-API equality-delete read diagnostic skips there.
- IOMETE (`iomete`, compared with `src/data/platforms/iomete/iomete/iomete.json`, IOMETE's latest Spark line) runs the Spark suite as an IOMETE Spark job: `tests/iomete/run_on_iomete.py` creates the job through IOMETE's jobs API with the suite, `spark_fixture.py`, `features.json` and the engine file mounted as configMaps, and `tests/iomete/iomete_entrypoint.py` points the suite at the platform's `spark_catalog` (IOMETE's Iceberg REST catalog) and prints the JSON report into the driver log, which the runner decodes into `test-reports/iomete/`. IOMETE's data security authorizes by catalog name and users hold grants on the platform's catalogs, so the entrypoint renames the suite's SQL references from `local` to `spark_catalog` (`MATRIX_CATALOG`) in a copy; nothing else in the suite changes. Needs an IOMETE API token and a domain the token's user can run jobs in. Optional probe: `shred` (variant shredding footer check, per table property).
- `.github/workflows/gcp-platform-tests.yml` runs either GCP engine on dispatch only, in the `gcp-live` environment (required reviewer, `main` only), authenticating through Workload Identity Federation (no key). Setup: `infra/gcp/README.md`.
- Trino (`trino_feature_tests.py`) runs in Docker (`tests/docker/start-trino.sh`, `docker-compose.trino.yml`, `trinodb/trino` image) with an `iceberg` catalog set to `iceberg.catalog.type=rest` against the shared Polaris; it is driven over HTTP with the `trino` Python client. Its connector speaks REST natively, so most cells are exercised in Trino SQL and only the V3 columns / equality deletes it cannot write come from the Spark/DuckDB fixtures. Compared against `src/data/platforms/oss/trino/trino.json` (Trino 483); the loader tolerates that file being absent, in which case every cell reads as `unknown`.

## Visual conventions

- Support levels use blue (full), amber (partial), neutral gray (none) and a dashed outline (unknown), never green/red: the levels must stay distinguishable with colour blindness, and a gray "None" keeps the grid from reading as a wall of red. The same mapping is used by `SupportCell`, the support filter chips, the detail dialog badges and the comparison table.
- Each engine column header carries one thin coverage bar per selected version (`CoverageBars` in `CompatibilityMatrix.tsx`), counted over every feature of the dataset, not the filtered rows.
- The header gradient uses literal hex colours on purpose: palette classes are mirrored in dark mode (see `tailwind.config.js`), and the header should stay dark in both themes.
- Hovering a cell tints its row (CSS) and its column (one CSS rule rewritten by `CompatibilityMatrix`, so the grid does not re-render). The coverage bars and the detail dialog animate in; all motion is disabled under `prefers-reduced-motion`.
- Logos: `src/components/platformLogos.ts` is the single platform id → logo map, shared by the matrix headers and the filter chips. AWS services use the glyph of their official AWS Architecture icon, in the service colour and without the square background. In dark mode a logo becomes a white silhouette (`logoThemeClass`), so a logo with its own opaque background must be listed in `OPAQUE_LOGOS` or it turns into a blank block.
