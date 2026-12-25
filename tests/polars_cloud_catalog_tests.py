#!/usr/bin/env python3
"""
Polars cloud catalog tests (manual).

Measures the Polars catalog cells that need a cloud account: AWS Glue, Databricks
Unity Catalog, the Google Lakehouse runtime catalog and Snowflake Horizon Catalog.
Each test runs one V2 round trip through the catalog, every step through Polars:
SQL CREATE TABLE and INSERT, ``write_iceberg`` and ``sink_iceberg`` appends,
``scan_iceberg`` by name with ``catalog=``, SQL UPDATE / DELETE / MERGE and time
travel to the first snapshot.
PyIceberg only builds the catalog connection Polars needs, creates and drops the
namespace, and confirms the table's format version. V3 is not measured: Polars does
not write V3 tables (see tests/polars_feature_tests.py).

A test skips when its environment variables are missing, so the suite can run with
any subset of the accounts. It never prints a token: secrets are masked in every
detail line.

Usage:
    python tests/polars_cloud_catalog_tests.py

Environment variables:
    AWS Glue (Iceberg REST endpoint, SigV4, credentials from the AWS default chain):
        POLARS_GLUE_REGION, POLARS_GLUE_ACCOUNT (the catalog's account id),
        POLARS_GLUE_LOCATION (s3:// prefix for the table), POLARS_GLUE_S3_REGION (optional)
    Unity Catalog (Iceberg REST API, vended credentials):
        DATABRICKS_HOST, DATABRICKS_TOKEN, POLARS_UNITY_CATALOG (catalog to create a schema in)
    Google Lakehouse (Iceberg REST API, vended credentials):
        GCP_PROJECT, GCP_ACCESS_TOKEN (e.g. `gcloud auth print-access-token`),
        POLARS_GCP_WAREHOUSE (gs:// warehouse)
    Snowflake Horizon Catalog (Iceberg REST API, vended credentials):
        POLARS_SNOWFLAKE_ACCOUNT (account identifier, the host name before
        .snowflakecomputing.com, e.g. <org>-<account>), SNOWFLAKE_PAT (a programmatic
        access token), POLARS_SNOWFLAKE_ROLE (the role the token is limited to),
        POLARS_SNOWFLAKE_DATABASE (database to create a schema in. Its CATALOG parameter
        is 'SNOWFLAKE')
    REPO_ROOT, REPORT_DIR as in the other suites

Requirements: as tests/polars_feature_tests.py, plus s3fs for Glue (PyIceberg's FsspecFileIO).
"""

import importlib.metadata
import json
import os
import sys
import uuid
from datetime import datetime, timezone

import polars as pl
import pyiceberg
from pyiceberg.catalog import load_catalog

REPO_ROOT = os.environ.get("REPO_ROOT", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
REPORT_DIR = os.environ.get("REPORT_DIR", os.path.join(os.getcwd(), "test-reports"))
POLARS_JSON = os.path.join(REPO_ROOT, "src", "data", "platforms", "oss", "polars", "polars.json")
POLARS_VERSION = os.environ.get("POLARS_VERSION", pl.__version__)
PYICEBERG_VERSION = os.environ.get("PYICEBERG_VERSION", pyiceberg.__version__)
try:
    POLARS_ICEBERG_VERSION = importlib.metadata.version("polars-iceberg")
except importlib.metadata.PackageNotFoundError:
    POLARS_ICEBERG_VERSION = "not installed"
SECRETS = (
    "DATABRICKS_TOKEN", "GCP_ACCESS_TOKEN", "SNOWFLAKE_PAT",
    "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_ACCESS_KEY_ID",
)


def _redact(text: str) -> str:
    """`text` with every secret from the environment masked, also in escaped forms."""
    for name in SECRETS:
        value = os.environ.get(name)
        if not value or len(value) < 8:
            continue
        for form in {value, value.strip(), repr(value)[1:-1], json.dumps(value)[1:-1]}:
            if len(form) >= 8:
                text = text.replace(form, "***")
    return text


def _error(e: BaseException) -> str:
    """One masked line for an exception: masked before it is cut, so no part of a secret shows."""
    text = _redact(f"{type(e).__name__}: {e}")
    return text.splitlines()[0][:300] if text else type(e).__name__


class TestResult:
    def __init__(self, feature_id: str, feature_name: str, version: str = "v2"):
        self.feature_id = feature_id
        self.feature_name = feature_name
        self.result = "skip"  # pass | fail | skip | error
        self.details = ""
        self.version_tested = version

    def to_dict(self):
        return {
            "feature_id": self.feature_id,
            "feature_name": self.feature_name,
            "version": self.version_tested,
            "result": self.result,
            "details": _redact(self.details),
        }


def _round_trip(r: TestResult, make_catalog, location: str = None, storage_options: dict = None) -> TestResult:
    """Run the round trip on the catalog `make_catalog` builds; any error is the result."""
    ns = f"polars_matrix_{uuid.uuid4().hex[:8]}"
    cat = None
    try:
        cat = make_catalog()
        cat.create_namespace(ns)
        ctx = pl.SQLContext().register_catalog("cloud", cat, storage_options=storage_options)
        t = f"cloud.{ns}.t"

        def rows(stmt):
            return sorted(ctx.execute(stmt, eager=True).rows())

        options = "'format-version' = '2'" + (f", 'location' = '{location}/{ns}/t'" if location else "")
        ctx.execute(f"CREATE TABLE {t} (k BIGINT, v VARCHAR) WITH ({options})")
        version = cat.load_table((ns, "t")).metadata.format_version
        assert version == 2, f"format-version {version}, expected 2"
        ctx.execute(f"INSERT INTO {t} VALUES (1, 'a'), (2, 'b')")
        first = ctx.execute(f'SELECT snapshot_id FROM "cloud"."{ns}"."t$snapshots"', eager=True).item()
        pl.DataFrame({"k": [3], "v": ["c"]}).write_iceberg(cat.load_table((ns, "t")), mode="append")
        pl.LazyFrame({"k": [4], "v": ["d"]}).sink_iceberg(
            f"{ns}.t", catalog=cat, mode="append", storage_options=storage_options
        )
        got = pl.scan_iceberg(f"{ns}.t", catalog=cat, storage_options=storage_options).collect()
        assert sorted(got["k"].to_list()) == [1, 2, 3, 4], got
        ctx.execute(f"UPDATE {t} SET v = 'u' WHERE k = 1")
        ctx.execute(f"DELETE FROM {t} WHERE k = 2")
        ctx.execute(
            f"MERGE INTO {t} AS d USING (SELECT 3 AS k, 'm' AS v UNION ALL SELECT 9, 'n') AS s "
            "ON d.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v)"
        )
        assert rows(f"SELECT k, v FROM {t}") == [(1, "u"), (3, "m"), (4, "d"), (9, "n")]
        assert rows(f"SELECT k, v FROM {t} FOR VERSION AS OF {first}") == [(1, "a"), (2, "b")]
        r.result = "pass"
        r.details = ("Format-version 2 round trip, all through Polars: SQL CREATE TABLE and INSERT, "
                     "write_iceberg and sink_iceberg appends, scan_iceberg by name with catalog=, "
                     "SQL UPDATE / DELETE / MERGE, time travel to the first snapshot")
    except Exception as e:  # noqa: BLE001 - a failure is the result
        r.result = "error"
        r.details = _error(e)
    finally:
        if cat is not None:
            r.details += f". Cleanup: {_cleanup(cat, ns)}"
    return r


def _cleanup(cat, ns: str) -> str:
    """Drop the namespace and its tables; say what was removed."""
    kept_files = False
    try:
        for ident in cat.list_tables(ns):
            try:
                cat.purge_table(ident)
            except Exception:  # noqa: BLE001 - e.g. Glue refuses a purge
                cat.drop_table(ident)
                kept_files = True
        cat.drop_namespace(ns)
    except Exception as e:  # noqa: BLE001
        return f"FAILED for namespace {ns} ({type(e).__name__}), remove it by hand"
    if kept_files:
        return f"namespace {ns} dropped; the catalog refused a purge, so its data files remain"
    return f"namespace {ns} and its data files removed"


def test_aws_glue_catalog() -> TestResult:
    r = TestResult("aws-glue-catalog", "AWS Glue Catalog", "v2")
    region, account = os.environ.get("POLARS_GLUE_REGION"), os.environ.get("POLARS_GLUE_ACCOUNT")
    location = os.environ.get("POLARS_GLUE_LOCATION")
    if not (region and account and location):
        r.details = "Not exercised: set POLARS_GLUE_REGION, POLARS_GLUE_ACCOUNT and POLARS_GLUE_LOCATION"
        return r
    return _round_trip(r, lambda: load_catalog("polars_glue", **{
        "type": "rest", "uri": f"https://glue.{region}.amazonaws.com/iceberg", "warehouse": account,
        "rest.sigv4-enabled": "true", "rest.signing-name": "glue", "rest.signing-region": region,
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
        "s3.region": os.environ.get("POLARS_GLUE_S3_REGION", region),
    }), location=location.rstrip("/"))


def test_unity_catalog() -> TestResult:
    r = TestResult("unity-catalog", "Unity Catalog", "v2")
    host, token = os.environ.get("DATABRICKS_HOST", "").rstrip("/"), os.environ.get("DATABRICKS_TOKEN")
    warehouse = os.environ.get("POLARS_UNITY_CATALOG")
    if not (host and token and warehouse):
        r.details = "Not exercised: set DATABRICKS_HOST, DATABRICKS_TOKEN and POLARS_UNITY_CATALOG"
        return r
    return _round_trip(r, lambda: load_catalog("polars_unity", **{
        "type": "rest", "uri": f"{host}/api/2.1/unity-catalog/iceberg-rest", "warehouse": warehouse,
        "token": token, "snapshot-loading-mode": "all",
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
    }))


def test_google_lakehouse() -> TestResult:
    r = TestResult("google-lakehouse", "Google Lakehouse", "v2")
    project, token = os.environ.get("GCP_PROJECT"), os.environ.get("GCP_ACCESS_TOKEN")
    warehouse = os.environ.get("POLARS_GCP_WAREHOUSE")
    if not (project and token and warehouse):
        r.details = "Not exercised: set GCP_PROJECT, GCP_ACCESS_TOKEN and POLARS_GCP_WAREHOUSE"
        return r
    return _round_trip(r, lambda: load_catalog("polars_google", **{
        "type": "rest", "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
        "warehouse": warehouse, "token": token, "header.x-goog-user-project": project,
        "header.X-Iceberg-Access-Delegation": "vended-credentials", "snapshot-loading-mode": "all",
    }))


def test_snowflake_horizon() -> TestResult:
    r = TestResult("snowflake-horizon-catalog", "Snowflake Horizon Catalog", "v2")
    account, token = os.environ.get("POLARS_SNOWFLAKE_ACCOUNT"), os.environ.get("SNOWFLAKE_PAT")
    role, database = os.environ.get("POLARS_SNOWFLAKE_ROLE"), os.environ.get("POLARS_SNOWFLAKE_DATABASE")
    if not (account and token and role and database):
        r.details = ("Not exercised: set POLARS_SNOWFLAKE_ACCOUNT, SNOWFLAKE_PAT, POLARS_SNOWFLAKE_ROLE "
                     "and POLARS_SNOWFLAKE_DATABASE")
        return r
    return _round_trip(r, lambda: load_catalog("polars_snowflake", **{
        "type": "rest", "uri": f"https://{account}.snowflakecomputing.com/polaris/api/catalog",
        "warehouse": database, "credential": token, "scope": f"session:role:{role}",
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
    }))


ALL_TESTS = [
    test_aws_glue_catalog,
    test_unity_catalog,
    test_google_lakehouse,
    test_snowflake_horizon,
]


def generate_report(results: list) -> dict:
    """The report of the other suites: each result next to its polars.json level (pass -> full)."""
    with open(POLARS_JSON) as f:
        support = json.load(f)["support"]
    tests, discrepancies = [], 0
    for r in results:
        json_level = support.get(f"polars:{r.feature_id}:{r.version_tested}", {}).get("level", "unknown")
        expected = {"pass": "full", "fail": "none"}.get(r.result, "")
        match = not expected or expected == json_level
        discrepancies += not match
        tests.append({**r.to_dict(), "json_level": json_level, "expected_level": expected, "match": match})
    count = lambda k: sum(r.result == k for r in results)  # noqa: E731
    return {
        "timestamp": datetime.now(tz=timezone.utc).isoformat(),
        "engine": "Polars",
        "polars_version": POLARS_VERSION,
        "polars_iceberg_version": POLARS_ICEBERG_VERSION,
        "pyiceberg_version": PYICEBERG_VERSION,
        "tests": tests,
        "summary": {"total": len(results), "passed": count("pass"), "failed": count("fail"),
                    "skipped": count("skip"), "errors": count("error"), "discrepancies": discrepancies},
    }


def generate_markdown(report: dict) -> str:
    s = report["summary"]
    emoji = {"pass": "✅", "fail": "❌", "skip": "⏭️", "error": "⚠️"}
    lines = [
        "# Polars Cloud Catalog Test Report", "",
        f"- **Timestamp:** {report['timestamp']}",
        f"- **Polars Version:** {report['polars_version']}",
        f"- **polars-iceberg Version:** {report['polars_iceberg_version']}",
        f"- **PyIceberg Version:** {report['pyiceberg_version']}", "",
        "## Summary", "", "| Metric | Count |", "|--------|-------|",
        f"| Total | {s['total']} |", f"| ✅ Passed | {s['passed']} |", f"| ❌ Failed | {s['failed']} |",
        f"| ⏭️ Skipped | {s['skipped']} |", f"| ⚠️ Errors | {s['errors']} |",
        f"| 🔍 Discrepancies | {s['discrepancies']} |", "",
        "## Test Results", "",
        "| Feature | Version | Result | Measured level | JSON Level | Match | Details |",
        "|---------|---------|--------|----------------|------------|-------|---------|",
    ]
    for t in report["tests"]:
        details = t["details"].replace("\n", " ").replace("|", "\\|")
        match = "✅" if t["match"] else "❌ DISCREPANCY"
        lines.append(f"| {t['feature_name']} | {t['version']} | {emoji.get(t['result'], '❓')} {t['result']} "
                     f"| {t['expected_level'] or '-'} | {t['json_level']} | {match} | {details} |")
    return "\n".join(lines) + "\n"


def main():
    print(f"Polars {POLARS_VERSION}: cloud catalog tests")
    os.makedirs(REPORT_DIR, exist_ok=True)
    results = []
    for test_fn in ALL_TESTS:
        print(f"\n--- Running {test_fn.__name__} ---")
        r = test_fn()
        results.append(r)
        icon = {"pass": "✅", "fail": "❌", "skip": "⏭️", "error": "⚠️"}.get(r.result, "?")
        print(f"  {icon} {r.result}: {_redact(r.details)}")
    report = generate_report(results)
    json_path = os.path.join(REPORT_DIR, "polars-cloud-catalog-test-report.json")
    with open(json_path, "w") as f:
        json.dump(report, f, indent=2)
    md_path = os.path.join(REPORT_DIR, "polars-cloud-catalog-test-report.md")
    with open(md_path, "w") as f:
        f.write(generate_markdown(report))
    s = report["summary"]
    print(f"\nReports: {json_path}, {md_path}\nRESULTS: {s['passed']} passed, {s['failed']} failed, "
          f"{s['skipped']} skipped, {s['errors']} errors, {s['discrepancies']} discrepancies")
    sys.exit(1 if s["discrepancies"] or s["errors"] else 0)


if __name__ == "__main__":
    main()
