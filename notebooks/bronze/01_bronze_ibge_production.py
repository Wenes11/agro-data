# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — IBGE Agricultural Production
# MAGIC Execute de cima para baixo. Por padrão, apenas leitura e validação. A escrita exige autorização explícita na configuração.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

CATALOG = "agro_data"

LANDING_SCHEMA = "landing"
BRONZE_SCHEMA = "bronze"

VOLUME = "raw_files"
SOURCE = "ibge"
DATASET = "agricultural_production"

LANDING_PATH = (
    f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/{VOLUME}"
    f"/{SOURCE}/{DATASET}"
)

TARGET_TABLE = (
    f"{CATALOG}.{BRONZE_SCHEMA}.ibge_production"
)

print(f"Landing path: {LANDING_PATH}")
print(f"Target table: {TARGET_TABLE}")
ENABLE_WRITE = False
import hashlib
import json

from datetime import datetime
from uuid import UUID
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)
from delta.tables import DeltaTable

print("Delta Lake API available")
EXPECTED_IBGE_FIELDS = {
    "NC",
    "NN",
    "MC",
    "MN",
    "V",
    "D1C",
    "D1N",
    "D2C",
    "D2N",
    "D3C",
    "D3N",
    "D4C",
    "D4N",
}

BUSINESS_KEY_COLUMNS = [
    "NC",
    "D1C",
    "D2C",
    "D3C",
    "D4C",
]

print("Data contracts configured successfully")
BRONZE_SOURCE_COLUMNS = [
    "NC",
    "NN",
    "MC",
    "MN",
    "V",
    "D1C",
    "D1N",
    "D2C",
    "D2N",
    "D3C",
    "D3N",
    "D4C",
    "D4N",
]

BRONZE_SOURCE_SCHEMA = StructType([
    StructField(column, StringType(), True)
    for column in BRONZE_SOURCE_COLUMNS
])

print(BRONZE_SOURCE_SCHEMA.simpleString())
KEY_COLUMNS = ["_source", "_dataset", "_run_id", *BUSINESS_KEY_COLUMNS]


# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Discovery and file validation

# COMMAND ----------

def discover_runs(landing_path: str) -> list[dict]:
    """Discover ingestion runs in the Landing Zone."""

    discovered_runs = []

    for date_dir in dbutils.fs.ls(landing_path):

        if not date_dir.isDir():
            continue

        date_name = date_dir.name.rstrip("/")

        if not date_name.startswith("ingestion_date="):
            continue

        ingestion_date = date_name.split("=", 1)[1]

        for run_dir in dbutils.fs.ls(date_dir.path):

            if not run_dir.isDir():
                continue

            run_name = run_dir.name.rstrip("/")

            if not run_name.startswith("run_id="):
                continue

            run_id = run_name.split("=", 1)[1]

            files = {
                file.name
                for file in dbutils.fs.ls(run_dir.path)
                if not file.isDir()
            }

            is_complete = {
                "data.json",
                "metadata.json",
            }.issubset(files)

            discovered_runs.append({
                "run_id": run_id,
                "ingestion_date": ingestion_date,
                "run_path": run_dir.path.removeprefix("dbfs:"),
                "is_complete": is_complete,
            })

    return sorted(
        discovered_runs,
        key=lambda run: (
            run["ingestion_date"],
            run["run_id"],
        ),
    )
def read_file_bytes(path: str) -> bytes:
    rows = spark.read.format("binaryFile").load(path).select("content").take(2)
    if len(rows) != 1:
        raise ValueError("Expected exactly one file")
    return bytes(rows[0]["content"])

def validate_run(run: dict) -> tuple[list[dict], dict]:
    """Validate an IBGE ingestion run before Bronze processing."""

    run_id = run["run_id"]
    run_path = run["run_path"].rstrip("/")
    payload = read_file_bytes(f"{run_path}/data.json")
    metadata = json.loads(read_file_bytes(f"{run_path}/metadata.json"))

    # 3. Validate ingestion metadata
    UUID(run_id)

    if metadata["run_id"] != run_id:
        raise ValueError("Run ID mismatch")

    if metadata["status"] != "success":
        raise ValueError("Invalid ingestion status")

    if metadata["source"] != "ibge":
        raise ValueError("Invalid data source")

    if metadata["dataset"] != "agricultural_production":
        raise ValueError("Invalid dataset")

    if metadata["ingestion_date"] != str(run["ingestion_date"]):
        raise ValueError("Ingestion date mismatch")

    if metadata["file_format"] != "json":
        raise ValueError("Invalid file format")

    ingested_at = datetime.fromisoformat(
        metadata["ingested_at"]
    )

    if ingested_at.utcoffset() is None:
        raise ValueError("Missing ingestion timezone")

    # 4. Validate file integrity
    checksum = hashlib.sha256(payload).hexdigest()

    if checksum != metadata["checksum_sha256"].lower():
        raise ValueError("Checksum validation failed")

    if len(payload) != metadata["file_size_bytes"]:
        raise ValueError("File size mismatch")

    # 5. Validate JSON structure
    records = json.loads(payload)

    if not isinstance(records, list):
        raise ValueError("Invalid JSON structure")

    if len(records) < 2:
        raise ValueError("No business records found")

    if len(records) != metadata["total_records"]:
        raise ValueError("Total record count mismatch")

    # 6. Validate SIDRA metadata record
    header = records[0]

    if (
        not isinstance(header, dict)
        or set(header) != EXPECTED_IBGE_FIELDS
        or header["V"] != "Valor"
        or header["NC"] != "Nível Territorial (Código)"
    ):
        raise ValueError("Invalid SIDRA metadata record")

    # 7. Separate business records
    business_records = records[1:]

    if len(business_records) != metadata["data_records"]:
        raise ValueError("Business record count mismatch")

    # 8. Validate schema and business keys
    business_keys = set()

    for index, record in enumerate(business_records):

        if not isinstance(record, dict):
            raise ValueError(f"Invalid record: {index}")

        if set(record) != EXPECTED_IBGE_FIELDS:
            raise ValueError(f"Schema mismatch: {index}")

        if any(
            not isinstance(value, str)
            for value in record.values()
        ):
            raise ValueError(f"Invalid field type: {index}")

        key = tuple(
            record[column]
            for column in BUSINESS_KEY_COLUMNS
        )

        if any(not value.strip() for value in key):
            raise ValueError(f"Invalid business key: {index}")

        if key in business_keys:
            raise ValueError(f"Duplicate business key: {index}")

        business_keys.add(key)

    return business_records, metadata

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Bronze construction and persistence

# COMMAND ----------

def build_bronze_dataframe(
    records: list[dict],
    metadata: dict,
    run_path: str,
) -> DataFrame:
    """Build a Bronze DataFrame with ingestion metadata."""

    # 1. Create the source DataFrame
    df = spark.createDataFrame(
        records,
        schema=BRONZE_SOURCE_SCHEMA,
    )

    # 2. Configure ingestion timestamps
    ingested_at = datetime.fromisoformat(
        metadata["ingested_at"]
    )

    bronze_loaded_at = datetime.now(timezone.utc)

    source_file = f"{run_path.rstrip('/')}/data.json"

    # 3. Add lineage and ingestion metadata
    df = (
        df
        .withColumn(
            "_source",
            F.lit(metadata["source"]),
        )
        .withColumn(
            "_dataset",
            F.lit(metadata["dataset"]),
        )
        .withColumn(
            "_run_id",
            F.lit(metadata["run_id"]),
        )
        .withColumn(
            "_ingestion_date",
            F.to_date(
                F.lit(metadata["ingestion_date"])
            ),
        )
        .withColumn(
            "_ingested_at",
            F.lit(ingested_at).cast("timestamp"),
        )
        .withColumn(
            "_bronze_loaded_at",
            F.lit(bronze_loaded_at).cast("timestamp"),
        )
        .withColumn(
            "_source_file",
            F.lit(source_file),
        )
        .withColumn(
            "_file_checksum",
            F.lit(
                metadata["checksum_sha256"].lower()
            ),
        )
    )

    # 4. Generate deterministic record identifiers
    df = df.withColumn(
        "_record_id",
        F.sha2(
            F.to_json(
                F.struct(
                    *[
                        F.col(column)
                        for column in KEY_COLUMNS
                    ]
                ),
                {"ignoreNullFields": "false"},
            ),
            256,
        ),
    )

    return df
def merge_bronze(
    source_df: DataFrame,
    target_table: str,
) -> dict:
    """Persist Bronze records using an idempotent merge."""

    # 1. Read the target table
    target_df = spark.table(target_table)

    # 2. Validate schema compatibility
    source_schema = [
        (field.name, field.dataType.simpleString())
        for field in source_df.schema.fields
    ]

    target_schema = [
        (field.name, field.dataType.simpleString())
        for field in target_df.schema.fields
    ]

    if source_schema != target_schema:
        raise ValueError("Bronze schema mismatch")

    # 3. Validate source records
    source_metrics = source_df.agg(
        F.count("*").alias("total"),
        F.countDistinct("_record_id").alias("unique"),
        F.count("_record_id").alias("non_null"),
    ).first()

    source_count = source_metrics["total"]

    if source_count == 0:
        raise ValueError("Source DataFrame is empty")

    if source_metrics["non_null"] != source_count:
        raise ValueError("Null record identifiers")

    if source_metrics["unique"] != source_count:
        raise ValueError("Duplicate record identifiers")

    # 4. Validate mandatory metadata
    required_columns = [
        "_source",
        "_dataset",
        "_run_id",
        "_ingestion_date",
        "_ingested_at",
        "_bronze_loaded_at",
        "_source_file",
        "_file_checksum",
        "_record_id",
    ]

    for column in required_columns:
        if source_df.filter(
            F.col(column).isNull()
        ).limit(1).count() > 0:
            raise ValueError(
                f"Null mandatory field: {column}"
            )

    # 5. Access the Delta table
    delta_table = DeltaTable.forName(
        spark,
        target_table,
    )

    # 6. Execute incremental merge
    (
        delta_table.alias("target")
        .merge(
            source_df.alias("source"),
            "target._record_id = source._record_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # 7. Retrieve operation metrics
    operation = delta_table.history(1).first()

    if operation["operation"] != "MERGE":
        raise RuntimeError(
            "Unexpected Delta operation"
        )

    metrics = operation["operationMetrics"]

    return {
        "target_table": target_table,
        "source_records": source_count,
        "inserted_records": int(
            metrics["numTargetRowsInserted"]
        ),
        "updated_records": int(
            metrics["numTargetRowsUpdated"]
        ),
        "deleted_records": int(
            metrics["numTargetRowsDeleted"]
        ),
        "table_version": operation["version"],
    }

from pyspark.sql import functions as F


def get_processed_runs(
    target_table: str,
) -> dict:
    """Return processed runs and their integrity metrics."""

    if not spark.catalog.tableExists(target_table):
        return {}

    processed_df = (
        spark.table(target_table)
        .groupBy("_run_id")
        .agg(
            F.count("*").alias("total_records"),

            F.countDistinct("_record_id")
            .alias("unique_records"),

            F.countDistinct("_file_checksum")
            .alias("checksum_count"),

            F.first(
                "_file_checksum",
                ignorenulls=True,
            ).alias("checksum"),

            F.count("_file_checksum")
            .alias("non_null_checksums"),
        )
    )

    processed_runs = {}

    for row in processed_df.collect():

        processed_runs[row["_run_id"]] = {
            "total_records": row["total_records"],
            "unique_records": row["unique_records"],
            "checksum_count": row["checksum_count"],
            "checksum": row["checksum"],
            "non_null_checksums": row["non_null_checksums"],
        }

    return processed_runs


# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Pipeline orchestration

# COMMAND ----------


from time import perf_counter
from uuid import uuid4

from pyspark.sql import functions as F


def run_pipeline(
    landing_path: str,
    target_table: str,
) -> dict:
    """Execute the automated Bronze ingestion pipeline."""

    pipeline_id = str(uuid4())
    started_at = perf_counter()

    summary = {
        "pipeline_id": pipeline_id,
        "discovered_runs": 0,
        "processed_runs": 0,
        "skipped_runs": 0,
        "incomplete_runs": 0,
        "failed_runs": 0,
        "inserted_records": 0,
    }

    runs = discover_runs(landing_path)
    processed = get_processed_runs(target_table)

    summary["discovered_runs"] = len(runs)

    print(f"Pipeline ID: {pipeline_id}")
    print(f"Discovered runs: {len(runs)}")

    for run in runs:

        run_id = run["run_id"]
        stage = "FILE_AVAILABILITY"

        print("=" * 60)
        print(f"Run ID: {run_id}")

        if not run["is_complete"]:

            summary["incomplete_runs"] += 1

            print("Status: INCOMPLETE")
            continue

        try:

            # 1. Validate ingestion files
            stage = "RUN_VALIDATION"

            records, metadata = validate_run(run)

            expected_count = len(records)

            expected_checksum = (
                metadata["checksum_sha256"].lower()
            )

            # 2. Build the expected Bronze records
            stage = "DATAFRAME_CONSTRUCTION"

            source_df = build_bronze_dataframe(
                records=records,
                metadata=metadata,
                run_path=run["run_path"],
            )

            existing = processed.get(run_id)

            # 3. Validate previously persisted records
            stage = "EXISTING_RUN_VALIDATION"

            if existing is not None:

                if (
                    existing["checksum_count"] != 1
                    or existing["checksum"] != expected_checksum
                    or existing["non_null_checksums"]
                    != existing["total_records"]
                    or existing["unique_records"]
                    != existing["total_records"]
                    or existing["total_records"] > expected_count
                ):
                    raise ValueError(
                        "Existing run integrity mismatch"
                    )

                expected_ids = source_df.select(
                    "_record_id"
                )

                existing_ids = (
                    spark.table(target_table)
                    .filter(F.col("_run_id") == run_id)
                    .select("_record_id")
                )

                unexpected_ids = (
                    existing_ids
                    .join(
                        expected_ids,
                        on="_record_id",
                        how="left_anti",
                    )
                    .limit(1)
                    .count()
                )

                if unexpected_ids > 0:
                    raise ValueError(
                        "Unexpected persisted record IDs"
                    )

                if existing["total_records"] == expected_count:

                    summary["skipped_runs"] += 1

                    print("Status: ALREADY_PROCESSED")
                    continue

            # 4. Persist pending records
            stage = "BRONZE_MERGE"

            result = merge_bronze(
                source_df=source_df,
                target_table=target_table,
            )

            summary["inserted_records"] += (
                result["inserted_records"]
            )

            # 5. Validate persisted records
            stage = "POST_MERGE_VALIDATION"

            persisted = get_processed_runs(
                target_table
            ).get(run_id)

            if (
                persisted is None
                or persisted["total_records"] != expected_count
                or persisted["unique_records"] != expected_count
                or persisted["checksum_count"] != 1
                or persisted["checksum"] != expected_checksum
                or persisted["non_null_checksums"] != expected_count
            ):
                raise ValueError(
                    "Post-merge validation failed"
                )

            expected_ids = source_df.select("_record_id")

            persisted_ids = (
                spark.table(target_table)
                .filter(F.col("_run_id") == run_id)
                .select("_record_id")
            )

            missing_ids = (
                expected_ids
                .join(
                    persisted_ids,
                    on="_record_id",
                    how="left_anti",
                )
                .limit(1)
                .count()
            )

            if missing_ids > 0:
                raise ValueError(
                    "Missing persisted record IDs"
                )

            processed[run_id] = persisted

            summary["processed_runs"] += 1

            print("Status: SUCCESS")
            print(
                f"Inserted records: "
                f"{result['inserted_records']}"
            )

        except Exception as error:

            summary["failed_runs"] += 1

            print("Status: FAILED")
            print(f"Failed stage: {stage}")
            print(f"Error type: {type(error).__name__}")

    summary["duration_seconds"] = round(
        perf_counter() - started_at,
        3,
    )

    if summary["failed_runs"] > 0:
        summary["status"] = "FAILED"

    elif summary["incomplete_runs"] > 0:
        summary["status"] = "INCOMPLETE"

    else:
        summary["status"] = "SUCCESS"

    return summary


# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Read-only preflight

# COMMAND ----------

runs = discover_runs(LANDING_PATH)
if not runs:
    raise ValueError("No runs found")
if not spark.catalog.tableExists(TARGET_TABLE):
    raise ValueError("Target table does not exist")
for run in runs:
    if not run["is_complete"]:
        raise ValueError(f"Incomplete run: {run['run_id']}")
    records, metadata = validate_run(run)
    print(f"{run['run_id']}: {len(records)} records — PASSED")
print("PREFLIGHT: SUCCESS")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Incremental execution — disabled by default

# COMMAND ----------

ENABLE_WRITE = False
if ENABLE_WRITE:
    pipeline_result = run_pipeline(
        landing_path=LANDING_PATH,
        target_table=TARGET_TABLE,
    )

    print("\n" + "=" * 60)
    print("PIPELINE EXECUTION SUMMARY")
    print("=" * 60)

    for key, value in pipeline_result.items():
        print(f"{key}: {value}")

    if pipeline_result["status"] != "SUCCESS":
        raise RuntimeError(
            "Bronze pipeline did not complete successfully"
        )
else:
    print("WRITE DISABLED — no changes to Bronze")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Bronze quality summary

# COMMAND ----------

spark.table(TARGET_TABLE).agg(
    F.count("*").alias("total_records"),
    F.countDistinct("_record_id").alias("unique_records"),
    F.countDistinct("_run_id").alias("total_runs"),
    F.countDistinct("_file_checksum").alias("unique_checksums"),
    F.count_if(F.col("_record_id").isNull()).alias("null_ids"),
    (F.count("_record_id") - F.countDistinct("_record_id")).alias("duplicate_ids"),
).show(truncate=False)


# COMMAND ----------

