/**
 * Platform id → logo in /logos/, for the engines, ingestion and catalogs views.
 * One map for the matrix headers and the filter chips, so they cannot drift.
 * AWS services use the glyph of their official AWS Architecture icon; ids
 * without an entry render name-only.
 */
export const PLATFORM_LOGOS: Record<string, string> = {
  "aws-athena": "/logos/aws-athena.svg",
  "aws-athena-duckdb": "/logos/aws-athena.svg",
  "aws-emr": "/logos/aws-emr.svg",
  "aws-glue": "/logos/aws-glue.svg",
  "aws-managed-flink": "/logos/aws-managed-flink.svg",
  "aws-redshift-s3": "/logos/aws-redshift.svg",
  "aws-aurora": "/logos/aurora.svg",
  "aws-firehose": "/logos/aws-firehose.svg",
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
  // Catalogs view. Open-source catalogs use their project's own mark.
  "apache-polaris": "/logos/polaris.svg",
  "apache-gravitino": "/logos/gravitino.svg",
  lakekeeper: "/logos/lakekeeper.svg",
  "project-nessie": "/logos/nessie.svg",
  "unity-catalog-oss": "/logos/unity-catalog.svg",
  "snowflake-horizon": "/logos/snowflake.svg",
  "dremio-open-catalog": "/logos/dremio.svg",
  "aws-glue-data-catalog": "/logos/aws-glue.svg",
  "databricks-unity": "/logos/databricks.svg",
  "google-lakehouse-runtime-catalog": "/logos/bigquery.svg",
  "microsoft-onelake": "/logos/fabric.png",
};

// Logos drawn on their own opaque background. Turning them into a white
// silhouette for dark mode would leave a blank block, so they keep their colours.
const OPAQUE_LOGOS = new Set(["/logos/daft.svg", "/logos/pixeltable.png"]);

/** Dark-mode treatment for a logo: a white silhouette, unless it has its own background. */
export function logoThemeClass(src: string): string {
  return OPAQUE_LOGOS.has(src) ? "" : "dark:brightness-0 dark:invert";
}
