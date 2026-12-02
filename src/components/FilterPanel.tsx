import { useEffect, useRef, useState } from "react";
import type {
  CompatibilityData,
  FeatureCategory,
  FilterState,
  PlatformGroup,
  SupportLevel,
  Version,
} from "../types";
import { platformMatchesQuery } from "../utils/filters";

const CATEGORY_LABELS: Record<FeatureCategory, string> = {
  // Ingestion view; listed first so its chip leads, like its table section.
  "ingestion-write": "Write Path",
  "row-level-operations": "Row-Level Ops",
  partitioning: "Partitioning",
  "table-management": "Table Mgmt",
  "read-write": "Read / Write",
  "catalog-support": "Catalogs",
  "v3-data-types": "V3 Types",
  "spec-support": "Spec Support",
  "openness-rubric": "Openness Rubric",
};

const SUPPORT_LEVELS: SupportLevel[] = ["full", "partial", "none", "unknown"];

const SUPPORT_COLORS: Record<SupportLevel, { active: string; inactive: string }> = {
  full: { active: "bg-blue-600 text-white border-blue-600", inactive: "bg-white text-blue-700 border-blue-300 hover:bg-blue-50" },
  partial: { active: "bg-amber-500 text-white border-amber-500", inactive: "bg-white text-amber-700 border-amber-300 hover:bg-amber-50" },
  none: { active: "bg-gray-600 text-white border-gray-600", inactive: "bg-white text-gray-700 border-gray-400 hover:bg-gray-50" },
  unknown: { active: "bg-gray-500 text-white border-gray-500", inactive: "bg-white text-gray-500 border-dashed border-gray-300 hover:bg-gray-50" },
};

const GROUP_ORDER: PlatformGroup[] = [
  "AWS",
  "GCP",
  "Azure",
  "Snowflake",
  "Databricks",
  "Dremio / SAP",
  "Alibaba Cloud",
  "3rd Party",
];

const GROUP_LABELS: Record<PlatformGroup, string> = {
  AWS: "AWS",
  GCP: "GCP",
  Azure: "Azure",
  Snowflake: "Snowflake",
  Databricks: "Databricks",
  "Dremio / SAP": "Dremio / SAP",
  "Alibaba Cloud": "Alibaba Cloud",
  "3rd Party": "OSS/3rd Party",
  // Catalogs view groups.
  Proprietary: "Proprietary",
  "Open Source": "Open Source",
};

const GROUP_LOGOS: Partial<Record<PlatformGroup, string>> = {
  AWS: "/logos/Amazon_Web_Services_Logo.svg",
  Snowflake: "/logos/Snowflake_Logo.svg",
  Azure: "/logos/Microsoft_Azure.svg",
  GCP: "/logos/google.svg",
  Databricks: "/logos/databricks-color.svg",
  "Dremio / SAP": "/logos/dremio.svg",
  "Alibaba Cloud": "/logos/alibaba-cloud.svg",
};

const PLATFORM_LOGOS: Record<string, string> = {
  "aws-athena": "/logos/aws-athena.svg",
  "aws-athena-duckdb": "/logos/aws-athena.svg",
  "aws-emr-glue": "/logos/spark.svg",
  "aws-managed-flink": "/logos/flink.svg",
  "aws-aurora": "/logos/aurora.svg",
  databricks: "/logos/databricks.svg",
  snowflake: "/logos/snowflake.svg",
  dremio: "/logos/dremio.svg",
  "dremio-open-catalog": "/logos/dremio.svg",
  duckdb: "/logos/duckdb.svg",
  clickhouse: "/logos/clickhouse.svg",
  spark: "/logos/spark.svg",
  "spark-gluten": "/logos/spark.svg",
  "spark-comet": "/logos/spark.svg",
  iomete: "/logos/iomete.svg",
  flink: "/logos/flink.svg",
  daft: "/logos/daft.svg",
  polars: "/logos/polars.svg",
  doris: "/logos/doris.svg",
  starrocks: "/logos/starrocks.svg",
  phoenixai: "/logos/phoenixai.svg",
  databend: "/logos/databend.svg",
  trino: "/logos/trino.svg",
  impala: "/logos/impala.png",
  starburst: "/logos/starburst.svg",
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
};

interface FilterPanelProps {
  filters: FilterState;
  data: CompatibilityData;
  onFilterChange: (filters: FilterState) => void;
  /** Heading of the platform-chips section: "Platforms" for the engines view,
   *  "Catalogs" for the catalogs view. */
  entityLabel?: string;
}

export function FilterPanel({
  filters,
  data,
  onFilterChange,
  entityLabel = "Platforms",
}: FilterPanelProps) {
  // Debounce the search box so typing doesn't re-filter/re-render the whole
  // matrix on every keystroke. Local state drives the input; changes are
  // propagated to the shared filter state after a short pause.
  const [searchInput, setSearchInput] = useState(filters.searchQuery);
  // Phones show only the search box until "Filters" is tapped; wider screens
  // always show everything (sm:contents below).
  const [moreOpen, setMoreOpen] = useState(false);
  const activeCount =
    filters.selectedCategories.length +
    filters.selectedSupportLevels.length +
    (filters.selectedPlatforms.length > 0 ? 1 : 0);
  // Reset the local input when searchQuery changes externally (e.g. "Clear
  // all"), using React's recommended render-time adjustment pattern.
  const [prevQuery, setPrevQuery] = useState(filters.searchQuery);
  if (filters.searchQuery !== prevQuery) {
    setPrevQuery(filters.searchQuery);
    setSearchInput(filters.searchQuery);
  }

  const filtersRef = useRef(filters);
  const onFilterChangeRef = useRef(onFilterChange);
  useEffect(() => {
    filtersRef.current = filters;
    onFilterChangeRef.current = onFilterChange;
  });

  // Debounce propagation of the search box to shared filter state so typing
  // doesn't re-filter/re-render the whole matrix on every keystroke.
  useEffect(() => {
    if (searchInput === filtersRef.current.searchQuery) return;
    const t = setTimeout(() => {
      onFilterChangeRef.current({
        ...filtersRef.current,
        searchQuery: searchInput,
      });
    }, 200);
    return () => clearTimeout(t);
  }, [searchInput]);

  const groupMap = new Map<PlatformGroup, { id: string; name: string }[]>();
  for (const p of data.platforms) {
    const entry = {
      id: p.id,
      name: p.variantLabel ? `${p.name} ${p.variantLabel}` : p.name,
    };
    const members = groupMap.get(p.group);
    if (members) members.push(entry);
    else groupMap.set(p.group, [entry]);
  }

  // Groups come from the data: the preferred vendor order first, then any group
  // the dataset introduces beyond it, in first-occurrence order. Previously a
  // platform whose group was missing from GROUP_ORDER was silently dropped from
  // the chips, which is exactly what the catalogs groups would have hit.
  const groups: PlatformGroup[] = [
    ...GROUP_ORDER.filter((g) => groupMap.has(g)),
    ...[...groupMap.keys()].filter((g) => !GROUP_ORDER.includes(g)),
  ];

  // Category chips likewise: only categories that exist in the active dataset,
  // so the engines view doesn't offer "Openness Rubric" and the catalogs view
  // doesn't offer the seven engine categories.
  const presentCategories = new Set(data.features.map((f) => f.category));
  const categories = (Object.keys(CATEGORY_LABELS) as FeatureCategory[]).filter(
    (c) => presentCategories.has(c),
  );

  const selectedSet = new Set(filters.selectedPlatforms);

  // The search box finds the active view's entities (engines, ingestion tools or
  // catalogs) as well as features, so the wording follows the view.
  const entityNoun =
    entityLabel === "Platforms" ? "engines" : entityLabel.toLowerCase();
  // How many entities the committed search text matches (honouring any entity
  // chips already selected, like the matrix does). Drives the hint under the box.
  const searchText = filters.searchQuery.trim().toLowerCase();
  const matchedEntities =
    searchText === ""
      ? 0
      : data.platforms.filter(
          (p) =>
            (selectedSet.size === 0 || selectedSet.has(p.id)) &&
            platformMatchesQuery(p, searchText),
        ).length;

  const isGroupFullySelected = (group: PlatformGroup) => {
    const members = groupMap.get(group) ?? [];
    return members.length > 0 && members.every((m) => selectedSet.has(m.id));
  };

  const isGroupPartiallySelected = (group: PlatformGroup) => {
    const members = groupMap.get(group) ?? [];
    return members.some((m) => selectedSet.has(m.id)) && !isGroupFullySelected(group);
  };

  const toggleGroup = (group: PlatformGroup) => {
    const members = groupMap.get(group) ?? [];
    const memberIds = members.map((m) => m.id);
    if (isGroupFullySelected(group)) {
      const next = filters.selectedPlatforms.filter((id) => !memberIds.includes(id));
      onFilterChange({ ...filters, selectedPlatforms: next });
    } else {
      const current = new Set(filters.selectedPlatforms);
      for (const id of memberIds) current.add(id);
      onFilterChange({ ...filters, selectedPlatforms: [...current] });
    }
  };

  const togglePlatform = (id: string) => {
    const selected = selectedSet.has(id)
      ? filters.selectedPlatforms.filter((p) => p !== id)
      : [...filters.selectedPlatforms, id];
    onFilterChange({ ...filters, selectedPlatforms: selected });
  };

  const toggleCategory = (cat: FeatureCategory) => {
    const selected = filters.selectedCategories.includes(cat)
      ? filters.selectedCategories.filter((c) => c !== cat)
      : [...filters.selectedCategories, cat];
    onFilterChange({ ...filters, selectedCategories: selected });
  };

  // Multi-select version filter: a column per selected version in the grid.
  // The last selected version cannot be removed (the grid would have no
  // columns). Comparison is a separate opt-in (toggleCompare) and is cleared
  // automatically here whenever the selection drops below two versions, since
  // there is then nothing to compare.
  const toggleVersion = (v: Version) => {
    const isSelected = filters.selectedVersions.includes(v);
    if (isSelected && filters.selectedVersions.length <= 1) return;
    const selected = isSelected
      ? filters.selectedVersions.filter((x) => x !== v)
      : // Keep the selection in the dataset's canonical version order.
        data.versions.filter(
          (x) => x === v || filters.selectedVersions.includes(x),
        );
    onFilterChange({
      ...filters,
      selectedVersions: selected,
      compareMode: selected.length > 1 ? filters.compareMode : false,
    });
  };

  // Comparison summary toggle. Only meaningful with two or more versions
  // selected; a no-op (and rendered disabled) otherwise.
  const toggleCompare = () => {
    if (filters.selectedVersions.length <= 1) return;
    onFilterChange({ ...filters, compareMode: !filters.compareMode });
  };

  // The version filter applies only to the engines view: the catalogs rubric
  // has the single synthetic version "current", which carries no v2/v3 choice.
  const versionOptions = data.versions.filter((v) => v !== "current");
  const showVersionFilter = versionOptions.length > 1;
  const canCompare = filters.selectedVersions.length > 1;

  const toggleSupportLevel = (level: SupportLevel) => {
    const selected = filters.selectedSupportLevels.includes(level)
      ? filters.selectedSupportLevels.filter((l) => l !== level)
      : [...filters.selectedSupportLevels, level];
    onFilterChange({ ...filters, selectedSupportLevels: selected });
  };

  const clearAll = () => {
    onFilterChange({
      selectedVersions: filters.selectedVersions,
      compareMode: filters.compareMode,
      selectedPlatforms: [],
      selectedCategories: [],
      selectedSupportLevels: [],
      searchQuery: "",
    });
  };

  const allPlatformIds = data.platforms.map((p) => p.id);
  const allPlatformsSelected =
    allPlatformIds.length > 0 &&
    allPlatformIds.every((id) => selectedSet.has(id));

  const selectAllPlatforms = () => {
    onFilterChange({
      ...filters,
      selectedPlatforms: allPlatformsSelected ? [] : allPlatformIds,
    });
  };

  const hasFilters =
    filters.selectedPlatforms.length > 0 ||
    filters.selectedCategories.length > 0 ||
    filters.selectedSupportLevels.length > 0 ||
    filters.searchQuery.trim() !== "";

  const expandableGroups = groups.filter(
    (g) => (groupMap.get(g)?.length ?? 0) > 1
  );
  const activeExpandable = expandableGroups.filter(
    (g) => isGroupFullySelected(g) || isGroupPartiallySelected(g)
  );

  return (
    <div
      className="bg-white border border-gray-200 rounded-lg p-3 shadow-sm"
      role="search"
      aria-label="Filter compatibility matrix"
    >
      <div className="flex flex-wrap items-start gap-x-6 gap-y-3">
        {/* Search */}
        <div className="w-full sm:w-auto sm:min-w-[220px]">
          <label
            htmlFor="feature-search"
            className="block text-[10px] font-semibold text-gray-500 uppercase tracking-wide mb-1"
          >
            Search
          </label>
          <input
            id="feature-search"
            type="text"
            value={searchInput}
            onChange={(e) => setSearchInput(e.target.value)}
            placeholder={`Filter features or ${entityNoun}…`}
            className="w-full bg-white text-gray-900 placeholder-gray-500 border border-gray-300 rounded-md px-2.5 py-1 text-xs focus:outline-none focus:ring-2 focus:ring-blue-400 focus:border-blue-400"
            aria-label={`Search features or ${entityNoun} by name`}
          />
          {matchedEntities > 0 && (
            <p className="mt-1 text-[10px] text-blue-700" role="status">
              Showing {matchedEntities} {matchedEntities === 1 ? entityNoun.replace(/s$/, "") : entityNoun}{" "}
              matching “{filters.searchQuery.trim()}”
            </p>
          )}
          <div className="flex gap-3 mt-1.5">
            <label className="flex items-center gap-1 cursor-pointer text-[10px] text-gray-500 hover:text-gray-700">
              <input
                type="checkbox"
                checked={allPlatformsSelected}
                onChange={selectAllPlatforms}
                className="w-3 h-3 rounded border-gray-300 text-blue-600 focus:ring-blue-400 cursor-pointer"
              />
              Select all
            </label>
            <label className="flex items-center gap-1 cursor-pointer text-[10px] text-gray-500 hover:text-gray-700">
              <input
                type="checkbox"
                checked={filters.selectedPlatforms.length === 0}
                onChange={clearAll}
                className="w-3 h-3 rounded border-gray-300 text-blue-600 focus:ring-blue-400 cursor-pointer"
              />
              Clear
            </label>
          </div>
        </div>

        <button
          type="button"
          onClick={() => setMoreOpen(!moreOpen)}
          aria-expanded={moreOpen}
          className="sm:hidden w-full rounded-md border border-gray-300 px-3 py-1.5 text-left text-xs font-medium text-gray-700"
        >
          {moreOpen ? "Hide filters" : "Filters"}
          {activeCount > 0 && ` · ${activeCount} active`}
        </button>

        <div className={`${moreOpen ? "contents" : "hidden"} sm:contents`}>
        {/* Platforms / Catalogs */}
        <div>
          <p className="text-[10px] font-semibold text-gray-500 uppercase tracking-wide mb-1">{entityLabel}</p>
          <div className="flex flex-wrap gap-1">
            {groups.map((group) => {
              const full = isGroupFullySelected(group);
              const partial = isGroupPartiallySelected(group);
              return (
                <button
                  key={group}
                  type="button"
                  onClick={() => toggleGroup(group)}
                  className={`filter-chip ${
                    full
                      ? "bg-blue-600 text-white border-blue-600"
                      : partial
                        ? "bg-blue-100 text-blue-800 border-blue-300"
                        : "bg-white text-gray-600 border-gray-300 hover:bg-gray-50"
                  }`}
                  aria-pressed={full}
                  aria-label={`Filter by ${GROUP_LABELS[group]}`}
                >
                  {GROUP_LOGOS[group] && (
                    <img src={GROUP_LOGOS[group]} alt="" width={14} height={14} decoding="async" className="w-3.5 h-3.5 inline-block mr-1 -mt-px dark:brightness-0 dark:invert" />
                  )}
                  {GROUP_LABELS[group]}
                </button>
              );
            })}
          </div>
          {activeExpandable.length > 0 && (
            <div className="mt-1.5 pl-2 border-l-2 border-blue-200 space-y-1.5">
              {activeExpandable.map((group) => (
                <div key={group} className="flex flex-wrap gap-1 items-center">
                  <span className="text-[9px] font-medium text-gray-400 uppercase mr-1">
                    {GROUP_LABELS[group]}:
                  </span>
                  {(groupMap.get(group) ?? []).map((p) => (
                    <button
                      key={p.id}
                      type="button"
                      onClick={() => togglePlatform(p.id)}
                      className={`px-2 py-0.5 rounded-full text-[10px] font-medium cursor-pointer transition-colors border ${
                        selectedSet.has(p.id)
                          ? "bg-blue-600 text-white border-blue-600"
                          : "bg-white text-gray-600 border-gray-300 hover:bg-gray-50"
                      }`}
                      aria-pressed={selectedSet.has(p.id)}
                      aria-label={`Filter by ${p.name}`}
                    >
                      {PLATFORM_LOGOS[p.id] && (
                        <img src={PLATFORM_LOGOS[p.id]} alt="" width={12} height={12} decoding="async" className="w-3 h-3 inline-block mr-0.5 -mt-px dark:brightness-0 dark:invert" />
                      )}
                      {p.name}
                    </button>
                  ))}
                </div>
              ))}
            </div>
          )}
        </div>

        {/* Iceberg spec version(s). Multi-select: both selected shows a column
            per version (compare). Hidden in the catalogs view. */}
        {showVersionFilter && (
          <div>
            <p className="text-[10px] font-semibold text-gray-500 uppercase tracking-wide mb-1">Version</p>
            <div className="flex flex-wrap gap-1">
              {versionOptions.map((v) => {
                const isActive = filters.selectedVersions.includes(v);
                const isLast = isActive && filters.selectedVersions.length <= 1;
                return (
                  <button
                    key={v}
                    type="button"
                    onClick={() => toggleVersion(v)}
                    disabled={isLast}
                    className={`filter-chip ${
                      isActive
                        ? "bg-blue-600 text-white border-blue-600"
                        : "bg-white text-gray-600 border-gray-300 hover:bg-gray-50"
                    } ${isLast ? "cursor-not-allowed opacity-90" : ""}`}
                    aria-pressed={isActive}
                    aria-label={`Show Iceberg ${v.toUpperCase()} features`}
                    title={isLast ? "At least one version must stay selected" : undefined}
                  >
                    {v.toUpperCase()}
                  </button>
                );
              })}
              {/* Comparison summary toggle, separate from version selection.
                  Needs two versions to be meaningful; disabled+greyed otherwise. */}
              <button
                type="button"
                onClick={toggleCompare}
                disabled={!canCompare}
                className={`filter-chip ${
                  !canCompare
                    ? "bg-gray-100 text-gray-300 border-gray-200 cursor-not-allowed"
                    : filters.compareMode
                      ? "bg-purple-600 text-white border-purple-600"
                      : "bg-white text-gray-600 border-gray-300 hover:bg-gray-50"
                }`}
                aria-pressed={canCompare && filters.compareMode}
                aria-label={filters.compareMode ? "Hide version comparison" : "Compare versions"}
                title={
                  canCompare
                    ? undefined
                    : "Select both versions to compare"
                }
              >
                Compare
              </button>
            </div>
          </div>
        )}

        {/* Categories */}
        <div>
          <p className="text-[10px] font-semibold text-gray-500 uppercase tracking-wide mb-1">Categories</p>
          <div className="flex flex-wrap gap-1">
            {categories.map((cat) => (
              <button
                key={cat}
                type="button"
                onClick={() => toggleCategory(cat)}
                className={`filter-chip ${
                  filters.selectedCategories.includes(cat)
                    ? "bg-blue-600 text-white border-blue-600"
                    : "bg-white text-gray-600 border-gray-300 hover:bg-gray-50"
                }`}
                aria-pressed={filters.selectedCategories.includes(cat)}
                aria-label={`Filter by ${CATEGORY_LABELS[cat]}`}
              >
                {CATEGORY_LABELS[cat]}
              </button>
            ))}
          </div>
        </div>

        {/* Support Levels */}
        <div>
          <p className="text-[10px] font-semibold text-gray-500 uppercase tracking-wide mb-1">Support</p>
          <div className="flex flex-wrap gap-1">
            {SUPPORT_LEVELS.map((level) => {
              const isActive = filters.selectedSupportLevels.includes(level);
              const colors = SUPPORT_COLORS[level];
              return (
                <button
                  key={level}
                  type="button"
                  onClick={() => toggleSupportLevel(level)}
                  className={`filter-chip capitalize ${isActive ? colors.active : colors.inactive}`}
                  aria-pressed={isActive}
                  aria-label={`Filter by ${level} support`}
                >
                  {level}
                </button>
              );
            })}
          </div>
        </div>

        {/* Clear */}
        {hasFilters && (
          <div className="flex items-end">
            <button
              type="button"
              onClick={clearAll}
              className="text-[10px] text-red-500 hover:text-red-700 cursor-pointer font-medium"
            >
              ✕ Clear all
            </button>
          </div>
        )}
        </div>
      </div>
    </div>
  );
}
