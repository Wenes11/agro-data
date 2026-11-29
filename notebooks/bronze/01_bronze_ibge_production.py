# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bronze — IBGE Agricultural Production
# MAGIC Execute de cima para baixo. Por padrão, apenas leitura e validação. A escrita exige autorização explícita na configuração.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

import hashlib
import json

from datetime import datetime, timezone
from uuid import UUID

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)
from delta.tables import DeltaTable


# ============================================================
# 01. PIPELINE PARAMETERS
# ============================================================

dbutils.widgets.dropdown(
    "enable_write",
    "false",
    ["false", "true"],
    "Enable Write",
)

write_parameter = (
    dbutils.widgets.get("enable_write")
    .strip()
    .lower()
)

if write_parameter not in {"true", "false"}:
    raise ValueError(
        "Invalid enable_write parameter. "
        "Expected 'true' or 'false'."
    )

ENABLE_WRITE = write_parameter == "true"

EXECUTION_MODE = (
    "WRITE" if ENABLE_WRITE else "DRY_RUN"
)


# ============================================================
# 02. PIPELINE CONFIGURATION
# ============================================================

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


# ============================================================
# 03. DATA CONTRACTS
# ============================================================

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

KEY_COLUMNS = [
    "_source",
    "_dataset",
    "_run_id",
    *BUSINESS_KEY_COLUMNS,
]


# ============================================================
# 04. CONFIGURATION SUMMARY
# ============================================================

print("=" * 60)
print("AGRODATA INTELLIGENCE - BRONZE LAYER")
print("=" * 60)

print(f"Source:              {SOURCE}")
print(f"Dataset:             {DATASET}")
print(f"Execution mode:      {EXECUTION_MODE}")
print(f"Write enabled:       {ENABLE_WRITE}")
print(f"Spark version:       {spark.version}")
print(f"Landing path:        {LANDING_PATH}")
print(f"Target table:        {TARGET_TABLE}")
print(f"Source fields:       {len(BRONZE_SOURCE_COLUMNS)}")
print(f"Business key fields: {len(BUSINESS_KEY_COLUMNS)}")
print(f"Record key fields:   {len(KEY_COLUMNS)}")

print("-" * 60)
print("Delta Lake API available")
print("Data contracts configured successfully")
print("=" * 60)
print("Configuration validated successfully.")
print("No data has been written.")
print("=" * 60)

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

# ============================================================
# 01. BRONZE DATAFRAME CONSTRUCTION
# ============================================================

def build_bronze_dataframe(
    records: list[dict],
    metadata: dict,
    run_path: str,
) -> DataFrame:
    """Build a Bronze DataFrame with ingestion metadata."""

    df = spark.createDataFrame(
        records,
        schema=BRONZE_SOURCE_SCHEMA,
    )

    ingested_at = datetime.fromisoformat(
        metadata["ingested_at"]
    )

    bronze_loaded_at = datetime.now(timezone.utc)

    source_file = f"{run_path.rstrip('/')}/data.json"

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


# ============================================================
# 02. BRONZE DATAFRAME VALIDATION
# ============================================================

def validate_bronze_dataframe(
    source_df: DataFrame,
    target_table: str,
) -> dict:
    """Validate Bronze records without writing data."""

    if not spark.catalog.tableExists(target_table):
        raise ValueError(
            f"Bronze target table does not exist: "
            f"{target_table}"
        )

    target_df = spark.table(target_table)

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

    missing_columns = [
        column
        for column in required_columns
        if column not in source_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing mandatory columns: "
            f"{missing_columns}"
        )

    source_metrics = source_df.agg(
        F.count("*").alias("total"),

        F.countDistinct("_record_id")
        .alias("unique"),

        *[
            F.count(F.col(column))
            .alias(f"non_null{column}")
            for column in required_columns
        ],
    ).first()

    source_count = int(source_metrics["total"])
    unique_count = int(source_metrics["unique"])

    if source_count == 0:
        raise ValueError("Source DataFrame is empty")

    for column in required_columns:
        if source_metrics[
            f"non_null{column}"
        ] != source_count:
            raise ValueError(
                f"Null mandatory field: {column}"
            )

    if unique_count != source_count:
        raise ValueError(
            "Duplicate record identifiers"
        )

    return {
        "target_table": target_table,
        "source_records": source_count,
        "unique_records": unique_count,
        "duplicate_records": (
            source_count - unique_count
        ),
        "schema_validation": "PASSED",
        "quality_status": "PASSED",
    }


# ============================================================
# 03. INCREMENTAL DELTA PERSISTENCE
# ============================================================

def merge_bronze(
    source_df: DataFrame,
    target_table: str,
) -> dict:
    """Persist Bronze records using an idempotent merge."""

    if ENABLE_WRITE is not True:
        raise RuntimeError(
            "Bronze persistence is disabled. "
            "Enable write mode explicitly."
        )

    validation_metrics = validate_bronze_dataframe(
        source_df=source_df,
        target_table=target_table,
    )

    delta_table = DeltaTable.forName(
        spark,
        target_table,
    )

    (
        delta_table.alias("target")
        .merge(
            source_df.alias("source"),
            "target._record_id = source._record_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    operation = delta_table.history(1).first()

    if operation["operation"] != "MERGE":
        raise RuntimeError(
            "Unexpected Delta operation"
        )

    metrics = operation["operationMetrics"]

    return {
        "target_table": target_table,

        "source_records": validation_metrics[
            "source_records"
        ],

        "inserted_records": int(
            metrics["numTargetRowsInserted"]
        ),

        "updated_records": int(
            metrics["numTargetRowsUpdated"]
        ),

        "deleted_records": int(
            metrics["numTargetRowsDeleted"]
        ),

        "table_version": int(
            operation["version"]
        ),
    }


# ============================================================
# 04. PROCESSED RUN DISCOVERY
# ============================================================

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
            F.count("*")
            .alias("total_records"),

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

            "non_null_checksums": row[
                "non_null_checksums"
            ],
        }

    return processed_runs


# ============================================================
# 05. INITIALIZATION SUMMARY
# ============================================================

print("=" * 60)
print("BRONZE CONSTRUCTION AND PERSISTENCE")
print("=" * 60)
print("DataFrame construction: INITIALIZED")
print("DataFrame validation:   INITIALIZED")
print("Delta MERGE:            INITIALIZED")
print("Processed run discovery: INITIALIZED")
print(f"Execution mode:         {EXECUTION_MODE}")
print(f"Write enabled:          {ENABLE_WRITE}")
print("=" * 60)
print("Bronze functions initialized successfully.")
print("No data has been written.")
print("=" * 60)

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

    execution_mode = (
        "WRITE" if ENABLE_WRITE else "DRY_RUN"
    )

    summary = {
        "pipeline_id": pipeline_id,
        "execution_mode": execution_mode,
        "write_enabled": ENABLE_WRITE,
        "discovered_runs": 0,
        "validated_runs": 0,
        "pending_runs": 0,
        "processed_runs": 0,
        "skipped_runs": 0,
        "incomplete_runs": 0,
        "failed_runs": 0,
        "inserted_records": 0,
    }

    runs = discover_runs(landing_path)
    processed = get_processed_runs(target_table)

    summary["discovered_runs"] = len(runs)

    print("=" * 60)
    print("AGRODATA INTELLIGENCE - BRONZE PIPELINE")
    print("=" * 60)

    print(f"Pipeline ID: {pipeline_id}")
    print(f"Execution mode: {execution_mode}")
    print(f"Write enabled: {ENABLE_WRITE}")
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

            # 2. Build expected Bronze records
            stage = "DATAFRAME_CONSTRUCTION"

            source_df = build_bronze_dataframe(
                records=records,
                metadata=metadata,
                run_path=run["run_path"],
            )

            # 3. Validate constructed records
            stage = "DATAFRAME_VALIDATION"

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

            source_metrics = source_df.agg(
                F.count("*").alias("total"),
                F.countDistinct("_record_id").alias("unique"),
                *[
                    F.count(column).alias(column)
                    for column in required_columns
                ],
            ).first()

            if source_metrics["total"] != expected_count:
                raise ValueError(
                    "Unexpected source record count"
                )

            if expected_count == 0:
                raise ValueError(
                    "Source DataFrame is empty"
                )

            if source_metrics["unique"] != expected_count:
                raise ValueError(
                    "Invalid or duplicate record identifiers"
                )

            for column in required_columns:

                if source_metrics[column] != expected_count:
                    raise ValueError(
                        f"Null mandatory field: {column}"
                    )

            if spark.catalog.tableExists(target_table):

                source_schema = [
                    (
                        field.name,
                        field.dataType.simpleString(),
                    )
                    for field in source_df.schema.fields
                ]

                target_schema = [
                    (
                        field.name,
                        field.dataType.simpleString(),
                    )
                    for field in spark.table(
                        target_table
                    ).schema.fields
                ]

                if source_schema != target_schema:
                    raise ValueError(
                        "Bronze schema mismatch"
                    )

            summary["validated_runs"] += 1

            existing = processed.get(run_id)

            # 4. Validate previously persisted records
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

            # 5. Identify pending runs
            stage = "WRITE_CONTROL"

            summary["pending_runs"] += 1

            if not ENABLE_WRITE:

                print("Status: DRY_RUN_VALIDATED")
                print("Persistence skipped.")
                continue

            # 6. Persist pending records
            stage = "BRONZE_MERGE"

            result = merge_bronze(
                source_df=source_df,
                target_table=target_table,
            )

            summary["inserted_records"] += (
                result["inserted_records"]
            )

            # 7. Validate persisted records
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

            expected_ids = source_df.select(
                "_record_id"
            )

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

    elif not ENABLE_WRITE:

        summary["status"] = "DRY_RUN_SUCCESS"

    else:

        summary["status"] = "SUCCESS"

    return summary


# ============================================================
# Pipeline controller readiness
# ============================================================

print("=" * 60)
print("BRONZE PIPELINE ORCHESTRATION")
print("=" * 60)

print("Pipeline controller:     INITIALIZED")
print("Run discovery:           CONFIGURED")
print("DataFrame validation:    CONFIGURED")
print("Write control:           CONFIGURED")
print("Post-merge validation:   CONFIGURED")
print("Execution metrics:       CONFIGURED")

print(f"Execution mode:          {'WRITE' if ENABLE_WRITE else 'DRY_RUN'}")
print(f"Write enabled:           {ENABLE_WRITE}")

print("=" * 60)
print("Bronze pipeline controller initialized successfully.")
print("Pipeline execution has not been triggered.")
print("=" * 60)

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

# ============================================================
# BRONZE CONTROLLED EXECUTION
# ============================================================

print("=" * 60)
print("BRONZE CONTROLLED EXECUTION")
print("=" * 60)

print(f"Execution mode: {EXECUTION_MODE}")
print(f"Write enabled:  {ENABLE_WRITE}")

print("=" * 60)


# 1. Execute the pipeline in the configured mode

pipeline_result = run_pipeline(
    landing_path=LANDING_PATH,
    target_table=TARGET_TABLE,
)


# 2. Display execution metrics

print("\n" + "=" * 60)
print("BRONZE PIPELINE EXECUTION SUMMARY")
print("=" * 60)

for key, value in pipeline_result.items():
    print(f"{key:25}: {value}")

print("=" * 60)


# 3. Validate the expected execution status

expected_status = (
    "SUCCESS"
    if ENABLE_WRITE
    else "DRY_RUN_SUCCESS"
)

if pipeline_result["status"] != expected_status:
    raise RuntimeError(
        "Bronze pipeline did not complete successfully. "
        f"Expected: {expected_status}. "
        f"Received: {pipeline_result['status']}."
    )

if pipeline_result["discovered_runs"] == 0:
    raise RuntimeError(
        "No ingestion runs were discovered."
    )

if not ENABLE_WRITE:
    if pipeline_result["inserted_records"] != 0:
        raise RuntimeError(
            "Unexpected inserted records during dry run."
        )


# 4. Display final execution status

print("Execution validation: PASSED")

if ENABLE_WRITE:
    print("Bronze pipeline completed successfully.")
else:
    print("Dry run completed successfully.")
    print("No data has been written.")

print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Bronze quality summary

# COMMAND ----------

# ============================================================
# 01. BRONZE FINAL QUALITY GATE
# ============================================================

def validate_bronze_quality(
    target_table: str,
) -> dict:
    """Validate a versioned Bronze Delta snapshot."""

    if not spark.catalog.tableExists(target_table):
        raise RuntimeError(
            "Bronze target table does not exist."
        )

    delta_table = DeltaTable.forName(
        spark,
        target_table,
    )

    latest_version = (
        delta_table.history(1)
        .select("version")
        .first()
    )

    table_version = int(
        latest_version["version"]
    )

    # Read a consistent Delta snapshot.

    bronze_df = (
        spark.read
        .format("delta")
        .option("versionAsOf", table_version)
        .table(target_table)
    )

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

    missing_columns = [
        column
        for column in required_columns
        if column not in bronze_df.columns
    ]

    if missing_columns:
        raise RuntimeError(
            f"Missing mandatory columns: "
            f"{missing_columns}"
        )

    # Consolidate quality metrics.

    metrics = bronze_df.agg(

        F.count("*")
        .alias("total_records"),

        F.countDistinct("_record_id")
        .alias("unique_records"),

        F.countDistinct("_run_id")
        .alias("total_runs"),

        F.countDistinct("_file_checksum")
        .alias("unique_checksums"),

        F.count_if(
            F.col("_record_id").isNull()
        ).alias("null_ids"),

        (
            F.count("_record_id")
            - F.countDistinct("_record_id")
        ).alias("duplicate_ids"),

        F.count_if(
            ~F.col("_file_checksum").rlike(
                "^[a-f0-9]{64}$"
            )
        ).alias("invalid_checksums"),

        F.count_if(
            ~F.col("_record_id").rlike(
                "^[a-f0-9]{64}$"
            )
        ).alias("invalid_record_ids"),

        *[
            F.count_if(
                F.col(column).isNull()
            ).alias(f"null{column}")
            for column in required_columns
        ],

    ).first().asDict()

    # Validate checksum consistency per run.

    inconsistent_runs = (
        bronze_df
        .groupBy("_run_id")
        .agg(
            F.countDistinct("_file_checksum")
            .alias("checksum_count")
        )
        .filter(
            F.col("checksum_count") != 1
        )
        .count()
    )

    metrics["inconsistent_runs"] = (
        inconsistent_runs
    )

    # Define blocking quality rules.

    failed_rules = []

    if metrics["total_records"] == 0:
        failed_rules.append("EMPTY_TABLE")

    if metrics["total_runs"] == 0:
        failed_rules.append("NO_PERSISTED_RUNS")

    if metrics["duplicate_ids"] > 0:
        failed_rules.append("DUPLICATE_RECORD_IDS")

    if metrics["null_ids"] > 0:
        failed_rules.append("NULL_RECORD_IDS")

    if (
        metrics["unique_records"]
        != metrics["total_records"]
    ):
        failed_rules.append("RECORD_COUNT_MISMATCH")

    if metrics["invalid_checksums"] > 0:
        failed_rules.append("INVALID_CHECKSUMS")

    if metrics["invalid_record_ids"] > 0:
        failed_rules.append("INVALID_RECORD_IDS")

    if inconsistent_runs > 0:
        failed_rules.append("INCONSISTENT_RUN_CHECKSUMS")

    for column in required_columns:

        if metrics[f"null{column}"] > 0:

            failed_rules.append(
                f"NULL_MANDATORY_FIELD:{column}"
            )

    metrics["target_table"] = target_table

    metrics["table_version"] = table_version

    metrics["failed_rules"] = failed_rules

    metrics["quality_status"] = (
        "FAILED" if failed_rules else "PASSED"
    )

    return metrics


# ============================================================
# 02. EXECUTE FINAL QUALITY VALIDATION
# ============================================================

expected_status = (
    "SUCCESS"
    if ENABLE_WRITE
    else "DRY_RUN_SUCCESS"
)

if pipeline_result["status"] != expected_status:

    raise RuntimeError(
        "Task Values blocked: "
        "invalid pipeline execution status."
    )

quality_result = validate_bronze_quality(
    TARGET_TABLE
)

print("=" * 60)
print("BRONZE FINAL QUALITY GATE")
print("=" * 60)

for key, value in quality_result.items():
    print(f"{key:28}: {value}")

print("=" * 60)

if quality_result["quality_status"] != "PASSED":

    raise RuntimeError(
        "Bronze final quality validation failed. "
        f"Failed rules: "
        f"{quality_result['failed_rules']}"
    )

print("Final quality validation: PASSED")


# ============================================================
# 03. PREPARE TASK VALUES
# ============================================================

task_values = {

    "pipeline_id": pipeline_result[
        "pipeline_id"
    ],

    "execution_mode": EXECUTION_MODE,

    "target_table": TARGET_TABLE,

    "table_version": quality_result[
        "table_version"
    ],

    "total_records": quality_result[
        "total_records"
    ],

    "inserted_records": pipeline_result[
        "inserted_records"
    ],

    "quality_status": quality_result[
        "quality_status"
    ],

    "status": pipeline_result[
        "status"
    ],
}


# ============================================================
# 04. PUBLISH TASK VALUES
# ============================================================

print("\n" + "=" * 60)
print("BRONZE TASK VALUES")
print("=" * 60)

for key, value in task_values.items():

    dbutils.jobs.taskValues.set(
        key=key,
        value=value,
    )

    print(f"{key:28}: {value}")

print("=" * 60)

print("Task Values submission completed.")

print(
    "Values are available to downstream tasks "
    "when executed within a Databricks Job."
)

print("=" * 60)
print("BRONZE PIPELINE FINAL STATUS")
print("=" * 60)

print(f"Execution mode: {EXECUTION_MODE}")
print(f"Quality status: {quality_result['quality_status']}")
print(f"Delta version:  {quality_result['table_version']}")
print(f"Pipeline status: {pipeline_result['status']}")

print("=" * 60)

# COMMAND ----------

