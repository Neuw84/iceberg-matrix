import { Fragment, useState, useMemo, useCallback, useRef, lazy, Suspense } from "react";
import type { KeyboardEvent } from "react";
import type {
  AwsS3Mode,
  BigQueryTableMode,
  SnowflakeStorageMode,
  CompatibilityData,
  Feature,
  FeatureCategory,
  FilterState,
  Platform,
  PlatformGroup,
  Version,
} from "../types";
import { applyFilters } from "../utils/filters";
import { getSupportEntry } from "../utils/support";
import { FeatureRow } from "./FeatureRow";
import type { VersionEntry } from "./DetailPopover";
import { ENGINE_COL_MAX_WIDTH, ENGINE_COL_WIDTH, NAME_COL_WIDTH } from "./matrixLayout";
import { GRID_KEYS, nextGridButton } from "./gridNavigation";
import { CATEGORY_COLORS, CATEGORY_LABELS, CATEGORY_ORDER } from "./categories";

// DetailPopover is only mounted when a cell is clicked; code-split it.
const DetailPopover = lazy(() =>
  import("./DetailPopover").then((m) => ({ default: m.DetailPopover })),
);

/** Map platform IDs to logo filenames in /logos/ — only correct matches */
const PLATFORM_LOGOS: Record<string, string> = {
  "aws-athena": "/logos/aws-athena.svg",
  "aws-athena-duckdb": "/logos/aws-athena.svg",
  "aws-emr": "/logos/spark.svg",
  "aws-glue": "/logos/aws-glue.svg",
  "aws-managed-flink": "/logos/flink.svg",
  "aws-redshift-s3": "/logos/aws-redshift.svg",
  "aws-aurora": "/logos/aurora.svg",
  databricks: "/logos/databricks.svg",
  snowflake: "/logos/snowflake.svg",
  duckdb: "/logos/duckdb.svg",
  clickhouse: "/logos/clickhouse.svg",
  "spark": "/logos/spark.svg",
  "spark-gluten": "/logos/spark.svg",
  "spark-comet": "/logos/spark.svg",
  iomete: "/logos/iomete.svg",
  "flink": "/logos/flink.svg",
  pyiceberg: "/logos/pyiceberg.svg",
  daft: "/logos/daft.svg",
  polars: "/logos/polars.svg",
  doris: "/logos/doris.svg",
  starrocks: "/logos/starrocks.svg",
  phoenixai: "/logos/phoenixai.svg",
  databend: "/logos/databend.svg",
  starburst: "/logos/starburst.svg",
  trino: "/logos/trino.svg",
  impala: "/logos/impala.png",
  "oracle-26ai": "/logos/oracle.svg",
  "kafka-connect": "/logos/kafka-connect.svg",
  "olake-go": "/logos/olake.svg",
  pixeltable: "/logos/pixeltable.png",
  arc: "/logos/arc.svg",
  "fivetran-managed-data-lake": "/logos/fivetran.svg",
  "fivetran-catalog": "/logos/fivetran.svg",
  "google-bigquery": "/logos/bigquery.svg",
  "google-dataproc": "/logos/dataproc.svg",
  "azure-fabric": "/logos/fabric.png",
  "alibaba-realtime-flink": "/logos/flink.svg",
  "alibaba-emr-spark": "/logos/spark.svg",
  "alibaba-maxcompute": "/logos/alibaba-cloud.svg",
  "alibaba-hologres": "/logos/alibaba-cloud.svg",
  dremio: "/logos/dremio.svg",
  // Catalogs view. Only vendors with a logo already in /logos are mapped; the
  // rest (Polaris, Gravitino, Lakekeeper, Nessie, Unity OSS) render name-only.
  "snowflake-horizon": "/logos/snowflake.svg",
  "dremio-open-catalog": "/logos/dremio.svg",
  "aws-glue-data-catalog": "/logos/aws-glue.svg",
  "databricks-unity": "/logos/databricks.svg",
  "google-lakehouse-runtime-catalog": "/logos/bigquery.svg",
  "microsoft-onelake": "/logos/fabric.png",
};

interface PopoverState {
  platform: Platform;
  feature: Feature;
  entries: VersionEntry[];
}

interface DisplayColumn {
  key: string;
  group: PlatformGroup;
  variants: Platform[];
  active: Platform;
}

interface CompatibilityMatrixProps {
  data: CompatibilityData;
  filters: FilterState;
  /**
   * The AWS S3 Buckets/Tables switch, an engines-view concern. When either prop
   * is omitted (the catalogs view), no toggle is rendered in the AWS group
   * header — which cannot occur in catalog data anyway.
   */
  awsS3Mode?: AwsS3Mode;
  onAwsS3ModeChange?: (mode: AwsS3Mode) => void;
  /**
   * The Snowflake storage switch (managed Snowflake storage vs external volume
   * on customer S3), gated exactly like the AWS one.
   */
  snowflakeMode?: SnowflakeStorageMode;
  onSnowflakeModeChange?: (mode: SnowflakeStorageMode) => void;
  /**
   * The BigQuery table-type switch (Iceberg managed tables vs Lakehouse runtime
   * catalog tables), shown in the GCP group header while BigQuery is shown.
   */
  bigqueryMode?: BigQueryTableMode;
  onBigqueryModeChange?: (mode: BigQueryTableMode) => void;
}

/** Share of features an engine supports, one thin bar per selected version. */
function CoverageBars({
  name,
  rows,
}: {
  name: string;
  rows: { version: Version; full: number; partial: number; rest: number }[];
}) {
  if (rows.length === 0) return null;
  const say = (r: (typeof rows)[number]) =>
    `${r.version === "current" ? "" : `${r.version.toUpperCase()} `}${r.full} full, ${r.partial} partial, ${r.rest} none or unknown`;
  const summary = `${name} coverage: ${rows.map(say).join("; ")}`;
  return (
    <span role="img" aria-label={summary} title={summary} className="flex w-full max-w-[84px] flex-col gap-0.5 py-0.5">
      {rows.map((r) => (
        <span key={r.version} className="cov-bar flex h-1 overflow-hidden rounded-full bg-gray-200">
          <span className="bg-[#3b82f6]" style={{ flexGrow: r.full }} />
          <span className="bg-amber-400" style={{ flexGrow: r.partial }} />
          <span style={{ flexGrow: r.rest }} />
        </span>
      ))}
    </span>
  );
}

export function CompatibilityMatrix({
  data,
  filters,
  awsS3Mode,
  onAwsS3ModeChange,
  snowflakeMode,
  onSnowflakeModeChange,
  bigqueryMode,
  onBigqueryModeChange,
}: CompatibilityMatrixProps) {
  const [popover, setPopover] = useState<PopoverState | null>(null);
  const [collapsedCategories, setCollapsedCategories] = useState<Set<FeatureCategory>>(new Set());
  const [activeVariants, setActiveVariants] = useState<Record<string, string>>({});
  const { platforms, features } = useMemo(
    () => applyFilters(data, filters),
    [data, filters],
  );
  const versions = filters.selectedVersions;

  // Platforms with suite-tested cells → header tooltip naming the suite and
  // when it runs (keys are `${platformId}:${featureId}:${version}`).
  const suiteByPlatform = useMemo(() => {
    const map = new Map<string, string>();
    for (const [key, entry] of Object.entries(data.support)) {
      if (!entry.testedBy) continue;
      const when = entry.testedOn === "manual" ? "run by hand on the vendor's platform" : "checked on every pull request";
      map.set(key.split(":")[0], `${entry.testedBy.split("/").pop()} (${when})`);
    }
    return map;
  }, [data]);

  // Per engine and selected version: how many of the dataset's features are
  // full / partial / neither. Counted over every feature (not the filtered
  // rows), so the bar describes the engine, not the current filter.
  const coverage = useMemo(() => {
    const map = new Map<string, { version: Version; full: number; partial: number; rest: number }[]>();
    for (const p of data.platforms) {
      map.set(
        p.id,
        versions.map((version) => {
          let full = 0;
          let partial = 0;
          for (const f of data.features) {
            const level = data.support[`${p.id}:${f.id}:${version}`]?.level;
            if (level === "full") full += 1;
            else if (level === "partial") partial += 1;
          }
          return { version, full, partial, rest: data.features.length - full - partial };
        }),
      );
    }
    return map;
  }, [data, versions]);

  // Column highlight on hover, without re-rendering the grid: one CSS rule,
  // rewritten when the pointer moves to another column.
  const hoverStyleRef = useRef<HTMLStyleElement>(null);
  const hoverColRef = useRef(-1);
  const setHoverCol = useCallback((col: number) => {
    if (col === hoverColRef.current) return;
    hoverColRef.current = col;
    if (!hoverStyleRef.current) return;
    hoverStyleRef.current.textContent =
      col < 1
        ? ""
        : `.matrix-wrapper tbody tr:not(.category-row) > td:nth-child(${col + 1}){background-color:rgb(var(--c-blue-500) / 0.1)}`;
  }, []);

  const grouped = useMemo(
    () =>
      CATEGORY_ORDER.map((cat) => ({
        category: cat,
        label: CATEGORY_LABELS[cat],
        features: features.filter((f) => f.category === cat),
      })).filter((g) => g.features.length > 0),
    [features],
  );

  // Collapse platforms that share a `variantGroup` into a single display column
  // (e.g. OSS Spark: Vanilla / Gluten-Velox / Comet). Non-variant platforms map
  // to a single-variant display column. Order is preserved by first occurrence.
  const displayColumns = useMemo<DisplayColumn[]>(() => {
    const cols: DisplayColumn[] = [];
    const groupIndex = new Map<string, number>();
    for (const p of platforms) {
      if (p.variantGroup) {
        const existing = groupIndex.get(p.variantGroup);
        if (existing != null) {
          cols[existing].variants.push(p);
          continue;
        }
        groupIndex.set(p.variantGroup, cols.length);
        cols.push({ key: p.variantGroup, group: p.group, variants: [p], active: p });
      } else {
        cols.push({ key: p.id, group: p.group, variants: [p], active: p });
      }
    }
    // Resolve the active variant for each multi-variant column from UI state.
    for (const dc of cols) {
      if (dc.variants.length > 1) {
        const activeId = activeVariants[dc.key];
        dc.active = dc.variants.find((v) => v.id === activeId) ?? dc.variants[0];
      }
    }
    return cols;
  }, [platforms, activeVariants]);

  // Effective columns actually rendered (one active platform per display column).
  const effectivePlatforms = useMemo(
    () => displayColumns.map((dc) => dc.active),
    [displayColumns],
  );
  // One column per engine now; the version dimension lives inside each cell
  // (a split cell when a platform's levels differ across the selected
  // versions), not as separate per-version columns.
  const colCount = displayColumns.length;

  // Group display columns by their platform group for the group header row.
  const platformGroups = useMemo(() => {
    const groups: { group: PlatformGroup; columns: DisplayColumn[] }[] = [];
    for (const dc of displayColumns) {
      const last = groups[groups.length - 1];
      if (last && last.group === dc.group) {
        last.columns.push(dc);
      } else {
        groups.push({ group: dc.group, columns: [dc] });
      }
    }
    return groups;
  }, [displayColumns]);

  // Check if any AWS platform is visible
  const hasAwsPlatforms = platformGroups.some((pg) => pg.group === "AWS");
  const hasSnowflakePlatforms = platformGroups.some((pg) => pg.group === "Snowflake");
  // The GCP group also holds Managed Spark, so key the BigQuery pill on the
  // BigQuery column itself, not on the group.
  const hasBigQuery = platforms.some((p) => p.id === "google-bigquery");

  // Stable callbacks so memoized FeatureRow instances don't re-render when only
  // the popover (matrix-level state) changes.
  const handleCellClick = useCallback(
    (platform: Platform, feature: Feature, entries: VersionEntry[]) => {
      setPopover({ platform, feature, entries });
    },
    [],
  );

  const handleGridKeyDown = useCallback((e: KeyboardEvent<HTMLTableElement>) => {
    if (!GRID_KEYS.includes(e.key)) return;
    const next = nextGridButton(e.currentTarget, e.target as HTMLElement, e.key);
    if (!next) return;
    e.preventDefault(); // don't also scroll the page
    next.focus();
  }, []);

  const getEntry = useCallback(
    (pid: string, fid: string, ver: Version) => getSupportEntry(data, pid, fid, ver),
    [data],
  );

  if (platforms.length === 0 || features.length === 0) {
    return (
      <p className="text-gray-400 text-center py-12">
        No compatibility data available for the current filters.
      </p>
    );
  }

  const GROUP_COLORS: Record<PlatformGroup, string> = {
    AWS: "bg-orange-100 text-orange-900 border-orange-200",
    GCP: "bg-blue-100 text-blue-900 border-blue-200",
    Azure: "bg-sky-100 text-sky-900 border-sky-200",
    Databricks: "bg-red-100 text-red-900 border-red-200",
    Snowflake: "bg-cyan-100 text-cyan-900 border-cyan-200",
    "Dremio / SAP": "bg-teal-100 text-teal-900 border-teal-200",
    "Alibaba Cloud": "bg-yellow-100 text-yellow-900 border-yellow-200",
    "3rd Party": "bg-gray-100 text-gray-700 border-gray-200",
    // Catalogs view groups.
    Proprietary: "bg-indigo-100 text-indigo-900 border-indigo-200",
    "Open Source": "bg-green-100 text-green-900 border-green-200",
  };

  const toggleCategory = (cat: FeatureCategory) => {
    setCollapsedCategories((prev) => {
      const next = new Set(prev);
      if (next.has(cat)) next.delete(cat);
      else next.add(cat);
      return next;
    });
  };

  // A matrix with few columns would otherwise stretch each one across the page.
  const maxTableWidth = NAME_COL_WIDTH + colCount * ENGINE_COL_MAX_WIDTH;

  return (
    <div
      className="relative bg-white rounded-lg border border-gray-200 shadow-sm"
      style={{ maxWidth: maxTableWidth }}
    >
      {/* Scroll hint for narrow viewports */}
      <div className="sm:hidden text-center text-[10px] text-gray-400 py-1 bg-gray-50 border-b border-gray-100">
        ← Scroll horizontally to see all platforms →
      </div>
      <style ref={hoverStyleRef} />
      <div className="overflow-x-auto matrix-wrapper">
        <table
          onKeyDown={handleGridKeyDown}
          className="border-separate border-spacing-0 text-sm"
          // Fixed layout + an identical <col> per engine gives every engine
          // column exactly the same width, regardless of cell content.
          style={{
            minWidth: NAME_COL_WIDTH + colCount * ENGINE_COL_WIDTH,
            maxWidth: maxTableWidth,
            width: '100%',
            tableLayout: 'fixed',
          }}
          role="grid"
          aria-label="Iceberg compatibility matrix"
        >
          <colgroup>
            <col style={{ width: NAME_COL_WIDTH }} />
            {displayColumns.map((dc) => (
              <col key={dc.key} style={{ minWidth: ENGINE_COL_WIDTH }} />
            ))}
          </colgroup>
          <thead>
            {/* Group header row */}
            <tr>
              <th
                className="sticky left-0 bg-white z-30 border-b border-gray-200"
                rowSpan={2}
                style={{ width: NAME_COL_WIDTH, minWidth: NAME_COL_WIDTH }}
              />
              {platformGroups.map((pg) => (
                <th
                  key={pg.group}
                  colSpan={pg.columns.length}
                  className={`px-2 py-1.5 text-center text-[10px] font-bold uppercase tracking-wider border-b border-x ${GROUP_COLORS[pg.group]}`}
                >
                  <div className="flex flex-wrap items-center justify-center gap-x-2 gap-y-1">
                    <span>{pg.group}</span>
                    {pg.group === "AWS" && hasAwsPlatforms && awsS3Mode && onAwsS3ModeChange && (
                      <button
                        type="button"
                        onClick={(e) => {
                          e.stopPropagation();
                          onAwsS3ModeChange(awsS3Mode === "s3-buckets" ? "s3-tables" : "s3-buckets");
                        }}
                        className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded-full text-[9px] font-semibold cursor-pointer transition-colors border border-orange-300 bg-white text-orange-700 hover:bg-orange-200 normal-case tracking-normal"
                        aria-label={`Switch to ${awsS3Mode === "s3-buckets" ? "S3 Tables" : "S3 Buckets"}`}
                        title={`Currently showing ${awsS3Mode === "s3-buckets" ? "S3 Buckets" : "S3 Tables"} data. Click to switch.`}
                      >
                        <span className={awsS3Mode === "s3-buckets" ? "font-bold" : "font-normal opacity-60"}>S3 Buckets</span>
                        <span className="text-orange-300">/</span>
                        <span className={awsS3Mode === "s3-tables" ? "font-bold" : "font-normal opacity-60"}>S3 Tables</span>
                      </button>
                    )}
                    {pg.group === "Snowflake" && hasSnowflakePlatforms && snowflakeMode && onSnowflakeModeChange && (
                      <button
                        type="button"
                        onClick={(e) => {
                          e.stopPropagation();
                          onSnowflakeModeChange(snowflakeMode === "snowflake" ? "external" : "snowflake");
                        }}
                        className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded-full text-[9px] font-semibold cursor-pointer transition-colors border border-cyan-300 bg-white text-cyan-700 hover:bg-cyan-200 normal-case tracking-normal"
                        aria-label={`Switch to ${snowflakeMode === "snowflake" ? "External" : "Snowflake"} storage`}
                        title={`Currently showing ${snowflakeMode === "snowflake" ? "Snowflake-managed storage" : "external volume (customer S3)"} data. Click to switch.`}
                      >
                        <span className={snowflakeMode === "snowflake" ? "font-bold" : "font-normal opacity-60"}>Snowflake</span>
                        <span className="text-cyan-300">/</span>
                        <span className={snowflakeMode === "external" ? "font-bold" : "font-normal opacity-60"}>External</span>
                      </button>
                    )}
                    {pg.group === "GCP" && hasBigQuery && bigqueryMode && onBigqueryModeChange && (
                      <button
                        type="button"
                        onClick={(e) => {
                          e.stopPropagation();
                          onBigqueryModeChange(bigqueryMode === "managed" ? "lakehouse" : "managed");
                        }}
                        className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded-full text-[9px] font-semibold cursor-pointer transition-colors border border-blue-300 bg-white text-blue-700 hover:bg-blue-200 normal-case tracking-normal"
                        aria-label={`Switch BigQuery to ${bigqueryMode === "managed" ? "Lakehouse" : "Managed"} tables`}
                        title={`BigQuery column: currently showing ${bigqueryMode === "managed" ? "Apache Iceberg managed tables (BigQuery dataset)" : "Lakehouse runtime catalog tables (Iceberg REST)"}. Click to switch.`}
                      >
                        <span className={bigqueryMode === "managed" ? "font-bold" : "font-normal opacity-60"}>Managed</span>
                        <span className="text-blue-300">/</span>
                        <span className={bigqueryMode === "lakehouse" ? "font-bold" : "font-normal opacity-60"}>Lakehouse</span>
                      </button>
                    )}
                  </div>
                </th>
              ))}
            </tr>
            {/* Platform header row — one column per engine. */}
            <tr className="border-b border-gray-300">
              {displayColumns.map((dc) => {
                const p = dc.active;
                const isVariant = dc.variants.length > 1;
                return (
                  <th
                    key={dc.key}
                    className="px-1 py-1.5 text-center border-x border-gray-100 bg-gray-50/80"
                    scope="col"
                  >
                    <div className="flex flex-col items-center gap-0.5">
                      {PLATFORM_LOGOS[p.id] && (
                        <img
                          src={PLATFORM_LOGOS[p.id]}
                          alt=""
                          width={16}
                          height={16}
                          // ~30 column logos, most of them off-screen in a wide
                          // matrix: fetch them as they scroll into view.
                          loading="lazy"
                          decoding="async"
                          className="w-4 h-4 opacity-60 dark:brightness-0 dark:invert"
                        />
                      )}
                      <span className="text-[10px] font-semibold text-gray-700 leading-tight">
                        {p.name}
                      </span>
                      <CoverageBars name={p.name} rows={coverage.get(p.id) ?? []} />
                      {suiteByPlatform.has(p.id) && (
                        <span
                          className="inline-flex items-center gap-0.5 rounded-full bg-indigo-50 px-1.5 text-[9px] font-semibold text-indigo-700"
                          title={`Features tested by ${suiteByPlatform.get(p.id)}. Click a cell to see its source.`}
                        >
                          <svg viewBox="0 0 16 16" className="h-2.5 w-2.5" fill="none" stroke="currentColor" strokeWidth={2} aria-hidden="true">
                            <path d="M6 2h4M7 2v4L3 13a1 1 0 0 0 1 1.5h8A1 1 0 0 0 13 13L9 6V2" strokeLinejoin="round" />
                          </svg>
                          Tested
                        </span>
                      )}
                      {isVariant && (
                        <div
                          className="inline-flex max-w-full flex-wrap items-center justify-center gap-0.5 mt-0.5 px-1 py-0.5 rounded-xl border border-gray-300 bg-white"
                          role="group"
                          aria-label={`${p.name} engine variant`}
                        >
                          {dc.variants.map((vp) => {
                            const isActive = vp.id === dc.active.id;
                            return (
                              <Fragment key={vp.id}>
                                <button
                                  type="button"
                                  onClick={(e) => {
                                    e.stopPropagation();
                                    setActiveVariants((prev) => ({
                                      ...prev,
                                      [dc.key]: vp.id,
                                    }));
                                  }}
                                  className={`px-1.5 rounded-full text-[9px] leading-tight cursor-pointer transition-colors normal-case tracking-normal ${
                                    isActive
                                      ? "font-bold text-gray-800 bg-gray-200"
                                      : "font-normal text-gray-400 hover:text-gray-600"
                                  }`}
                                  aria-pressed={isActive}
                                  title={`Show ${vp.variantLabel ?? vp.name} data`}
                                >
                                  {vp.variantLabel ?? vp.name}
                                </button>
                              </Fragment>
                            );
                          })}
                        </div>
                      )}
                    </div>
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody
            onMouseOver={(e) => {
              const td = (e.target as HTMLElement).closest<HTMLTableCellElement>('td[role="gridcell"]');
              setHoverCol(td ? td.cellIndex : -1);
            }}
            onMouseLeave={() => setHoverCol(-1)}
          >
            {grouped.map((group) => {
              const isCollapsed = collapsedCategories.has(group.category);
              return (
                <Fragment key={group.category}>
                  <tr
                    className="category-row cursor-pointer select-none"
                    onClick={() => toggleCategory(group.category)}
                  >
                    <td
                      className={`sticky left-0 z-20 px-3 py-1.5 text-[10px] font-bold text-gray-600 uppercase tracking-wider border-l-4 ${CATEGORY_COLORS[group.category]}`}
                      style={{ minWidth: NAME_COL_WIDTH }}
                    >
                      <span className="inline-flex items-center gap-1.5 whitespace-nowrap">
                        <svg
                          className={`w-3 h-3 transition-transform duration-200 ${isCollapsed ? "" : "rotate-90"}`}
                          fill="none"
                          viewBox="0 0 24 24"
                          stroke="currentColor"
                          strokeWidth={2.5}
                        >
                          <path strokeLinecap="round" strokeLinejoin="round" d="M9 5l7 7-7 7" />
                        </svg>
                        {group.label}
                        <span className="text-[9px] font-normal text-gray-400 normal-case tracking-normal">
                          ({group.features.length})
                        </span>
                      </span>
                    </td>
                    <td
                      colSpan={colCount}
                      className={`border-l-0 ${CATEGORY_COLORS[group.category]}`}
                    />
                  </tr>
                  {!isCollapsed &&
                    group.features.map((feature) => (
                      <FeatureRow
                        key={feature.id}
                        feature={feature}
                        platforms={effectivePlatforms}
                        versions={versions}
                        allVersions={data.versions}
                        getSupportEntry={getEntry}
                        onCellClick={handleCellClick}
                      />
                    ))}
                </Fragment>
              );
            })}
          </tbody>
        </table>
      </div>

      {popover && (
        <div className="fixed inset-0 z-40 flex items-center justify-center bg-black/20">
          <Suspense fallback={null}>
            <DetailPopover
              entries={popover.entries}
              feature={popover.feature}
              platform={popover.platform}
              onClose={() => setPopover(null)}
            />
          </Suspense>
        </div>
      )}
    </div>
  );
}
