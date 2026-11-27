# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # AgroData Intelligence — Silver Layer
# MAGIC
# MAGIC ## IBGE Agricultural Production
# MAGIC
# MAGIC ### Objective
# MAGIC
# MAGIC Transform raw agricultural production data from the Bronze
# MAGIC layer into standardized, validated and trusted datasets.
# MAGIC
# MAGIC ### Source
# MAGIC - agro_data.bronze.ibge_production
# MAGIC
# MAGIC ### Target
# MAGIC - agro_data.silver.ibge_production
# MAGIC
# MAGIC ### Processing Strategy
# MAGIC - Schema validation
# MAGIC - Data cleansing
# MAGIC - Data type conversion
# MAGIC - Business key deduplication
# MAGIC - Data quality validation
# MAGIC - Incremental Delta Lake MERGE
# MAGIC
# MAGIC ### Engineering Principles
# MAGIC - Idempotency
# MAGIC - Data lineage
# MAGIC - Data quality
# MAGIC - Security by design
# MAGIC - Cost efficiency
# MAGIC - Reproducibility
# MAGIC
# MAGIC ### Technology Stack
# MAGIC - Databricks
# MAGIC - PySpark
# MAGIC - Delta Lake
# MAGIC - Unity Catalog
# MAGIC - GitHub

# COMMAND ----------

# MAGIC %md
# MAGIC ## 01 — Configuration and Imports
# MAGIC
# MAGIC Initialize dependencies, environment configuration,
# MAGIC table references and pipeline execution controls.

# COMMAND ----------

from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from delta.tables import DeltaTable


# ============================================================
# Environment configuration
# ============================================================

CATALOG_NAME = "agro_data"

SOURCE_SCHEMA = "bronze"
TARGET_SCHEMA = "silver"

SOURCE_TABLE = (
    f"{CATALOG_NAME}.{SOURCE_SCHEMA}.ibge_production"
)

TARGET_TABLE = (
    f"{CATALOG_NAME}.{TARGET_SCHEMA}.ibge_production"
)

PIPELINE_NAME = "silver_ibge_production"

# Prevent unintended writes during development.
ENABLE_WRITE = False


# ============================================================
# Configuration validation
# ============================================================

if SOURCE_TABLE == TARGET_TABLE:
    raise ValueError(
        "Source and target tables must be different."
    )

if not spark.catalog.tableExists(SOURCE_TABLE):
    raise RuntimeError(
        f"Source table does not exist: {SOURCE_TABLE}"
    )


# ============================================================
# Configuration summary
# ============================================================

print("=" * 60)
print("AGRODATA INTELLIGENCE - SILVER LAYER")
print("=" * 60)

print(f"Pipeline:     {PIPELINE_NAME}")
print(f"Source table: {SOURCE_TABLE}")
print(f"Target table: {TARGET_TABLE}")
print(f"Spark version: {spark.version}")
print(f"Write enabled: {ENABLE_WRITE}")

print("=" * 60)
print("Configuration validated successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 02 — Bronze Data Reading and Schema Contract
# MAGIC
# MAGIC Read the source Delta table and validate its schema
# MAGIC before applying Silver transformations.

# COMMAND ----------

# ============================================================
# Bronze schema contract
# ============================================================

EXPECTED_BRONZE_SCHEMA = {
    "NC": "string",
    "NN": "string",
    "MC": "string",
    "MN": "string",
    "V": "string",
    "D1C": "string",
    "D1N": "string",
    "D2C": "string",
    "D2N": "string",
    "D3C": "string",
    "D3N": "string",
    "D4C": "string",
    "D4N": "string",
    "_source": "string",
    "_dataset": "string",
    "_run_id": "string",
    "_ingestion_date": "date",
    "_ingested_at": "timestamp",
    "_bronze_loaded_at": "timestamp",
    "_source_file": "string",
    "_file_checksum": "string",
    "_record_id": "string",
}


def validate_bronze_schema(df: DataFrame) -> None:
    """Validate required columns and data types."""

    actual_schema = {
        field.name: field.dataType.simpleString()
        for field in df.schema.fields
    }

    missing_columns = sorted(
        set(EXPECTED_BRONZE_SCHEMA) - set(actual_schema)
    )

    unexpected_columns = sorted(
        set(actual_schema) - set(EXPECTED_BRONZE_SCHEMA)
    )

    invalid_types = {
        column: {
            "expected": expected_type,
            "actual": actual_schema[column],
        }
        for column, expected_type
        in EXPECTED_BRONZE_SCHEMA.items()
        if column in actual_schema
        and actual_schema[column] != expected_type
    }

    if missing_columns or invalid_types or unexpected_columns:
        raise ValueError(
            "Bronze schema contract violation. "
            f"Missing columns: {missing_columns}. "
            f"Unexpected columns: {unexpected_columns}. "
            f"Invalid types: {invalid_types}."
        )

    print("Bronze schema contract validated successfully.")


def read_bronze_data(version: int) -> DataFrame:
    """Read and validate the Bronze Delta table."""

    df = spark.read.option("versionAsOf", version).table(SOURCE_TABLE)

    validate_bronze_schema(df)

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 03 — Data Cleansing and Standardization
# MAGIC
# MAGIC Standardize IBGE column names, normalize text values
# MAGIC and preserve source metadata for data lineage.
# MAGIC
# MAGIC ### Transformation rules
# MAGIC
# MAGIC - Use English column names.
# MAGIC - Apply snake_case naming convention.
# MAGIC - Remove leading and trailing whitespace.
# MAGIC - Convert empty strings to null.
# MAGIC - Preserve original business values.
# MAGIC - Preserve source metadata.
# MAGIC - Do not modify the Bronze table.

# COMMAND ----------

# ============================================================
# IBGE column mapping
# ============================================================

COLUMN_MAPPING = {
    "NC": "territorial_level_code",
    "NN": "territorial_level_name",
    "MC": "unit_code",
    "MN": "unit_name",
    "V": "metric_value_raw",
    "D1C": "territory_code",
    "D1N": "territory_name",
    "D2C": "variable_code",
    "D2N": "variable_name",
    "D3C": "reference_year",
    "D3N": "reference_period_name",
    "D4C": "product_code",
    "D4N": "product_name",
}


METADATA_COLUMNS = [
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


# ============================================================
# Text normalization
# ============================================================

def normalize_text(column_name: str):
    """Trim whitespace and convert empty strings to null."""

    cleaned_value = F.trim(F.col(column_name))

    return (
        F.when(
            cleaned_value == "",
            F.lit(None).cast("string"),
        )
        .otherwise(cleaned_value)
    )


# ============================================================
# Data cleansing and standardization
# ============================================================

def standardize_bronze_data(df: DataFrame) -> DataFrame:
    """Standardize business columns and preserve metadata."""

    business_columns = [
        normalize_text(source_column).alias(target_column)
        for source_column, target_column
        in COLUMN_MAPPING.items()
    ]

    metadata_columns = [
        F.col(column)
        for column in METADATA_COLUMNS
    ]

    return df.select(
        *business_columns,
        *metadata_columns,
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 04 — Data Type Conversion
# MAGIC
# MAGIC Convert business attributes into appropriate data types
# MAGIC while preserving original metric values.
# MAGIC
# MAGIC ### Transformation rules
# MAGIC
# MAGIC - Convert reference year to IntegerType.
# MAGIC - Convert metric values to DecimalType(24,6).
# MAGIC - Preserve business identifiers as strings.
# MAGIC - Preserve original metric values for auditing.
# MAGIC - Classify special IBGE values.
# MAGIC - Identify invalid conversions.
# MAGIC - Never silently replace invalid values with zero.

# COMMAND ----------

# ============================================================
# Data type configuration
# ============================================================

METRIC_PRECISION = 24
METRIC_SCALE = 6

METRIC_DATA_TYPE = T.DecimalType(
    METRIC_PRECISION,
    METRIC_SCALE,
)


# ============================================================
# Data type conversion
# ============================================================

def convert_data_types(df: DataFrame) -> DataFrame:
    """Safely convert business attributes and classify values."""

    raw_value = F.col("metric_value_raw")

    parsed_value = F.expr(
        f"try_cast(metric_value_raw AS "
        f"DECIMAL({METRIC_PRECISION},{METRIC_SCALE}))"
    )

    converted_df = (
        df
        .withColumn(
            "reference_year",
            F.expr("try_cast(reference_year AS INT)"),
        )
        .withColumn(
            "metric_value",
            F.when(
                raw_value == "-",
                F.lit(0).cast(METRIC_DATA_TYPE),
            )
            .otherwise(parsed_value),
        )
        .withColumn(
            "metric_value_status",
            F.when(
                raw_value.isNull(),
                F.lit("MISSING"),
            )
            .when(
                raw_value == "-",
                F.lit("ABSOLUTE_ZERO"),
            )
            .when(
                raw_value == "...",
                F.lit("NOT_AVAILABLE"),
            )
            .when(
                raw_value == "..",
                F.lit("NOT_APPLICABLE"),
            )
            .when(
                F.upper(raw_value) == "X",
                F.lit("SUPPRESSED"),
            )
            .when(
                F.col("metric_value").isNull(),
                F.lit("INVALID"),
            )
            .otherwise(
                F.lit("VALID"),
            ),
        )
    )

    return converted_df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 05 — Business Key Deduplication
# MAGIC
# MAGIC Identify unique agricultural business records and retain
# MAGIC the latest available version from the Bronze layer.
# MAGIC
# MAGIC ### Processing rules
# MAGIC
# MAGIC - Define a composite business key.
# MAGIC - Generate a deterministic SHA-256 identifier.
# MAGIC - Partition records by business attributes.
# MAGIC - Order records by ingestion timestamp.
# MAGIC - Apply deterministic tie-breaking.
# MAGIC - Retain the latest version of each business record.
# MAGIC - Preserve historical records in the Bronze layer.

# COMMAND ----------

# ============================================================
# Business key configuration
# ============================================================

BUSINESS_KEY_COLUMNS = [
    "_source",
    "_dataset",
    "territorial_level_code",
    "territory_code",
    "reference_year",
    "product_code",
    "variable_code",
]


# ============================================================
# Business key generation
# ============================================================

def generate_business_key(df: DataFrame) -> DataFrame:
    """Generate a deterministic business record identifier."""

    business_key_struct = F.struct(
        *[
            F.col(column)
            for column in BUSINESS_KEY_COLUMNS
        ]
    )

    return df.withColumn(
        "_business_key",
        F.sha2(
            F.to_json(
                business_key_struct,
                {"ignoreNullFields": "false"},
            ),
            256,
        ),
    )


# ============================================================
# Business key validation
# ============================================================

def validate_business_keys(df: DataFrame) -> None:
    """Reject records with incomplete business identifiers."""

    invalid_condition = F.lit(False)

    for column in BUSINESS_KEY_COLUMNS:
        invalid_condition = (
            invalid_condition | F.col(column).isNull()
        )

    for column in ["_ingested_at", "_run_id", "_record_id"]:
        invalid_condition = (
            invalid_condition | F.col(column).isNull()
        )

    invalid_count = df.filter(invalid_condition).count()

    if invalid_count > 0:
        raise ValueError(
            f"Found {invalid_count} records with "
            "incomplete business keys or version metadata."
        )


# ============================================================
# Business record deduplication
# ============================================================

def deduplicate_business_records(
    df: DataFrame,
) -> DataFrame:
    """Retain the latest version of each business record."""

    validate_business_keys(df)

    keyed_df = generate_business_key(df)

    deduplication_window = (
        Window
        .partitionBy(*BUSINESS_KEY_COLUMNS)
        .orderBy(
            F.col("_ingested_at").desc_nulls_last(),
            F.col("_run_id").desc(),
            F.col("_record_id").desc(),
        )
    )

    return (
        keyed_df
        .withColumn(
            "_row_number",
            F.row_number().over(deduplication_window),
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 06 — Data Quality Validation
# MAGIC
# MAGIC Validate standardized and deduplicated agricultural
# MAGIC records before publishing them to the Silver layer.
# MAGIC
# MAGIC ### Quality dimensions
# MAGIC
# MAGIC - Completeness
# MAGIC - Uniqueness
# MAGIC - Validity
# MAGIC - Consistency
# MAGIC - Integrity
# MAGIC
# MAGIC ### Processing strategy
# MAGIC
# MAGIC - Validate mandatory business attributes.
# MAGIC - Validate reference years.
# MAGIC - Validate agricultural metric values.
# MAGIC - Validate supported products and territories.
# MAGIC - Validate metric measurement units.
# MAGIC - Validate business key uniqueness.
# MAGIC - Validate source lineage metadata.
# MAGIC - Reject invalid datasets before persistence.

# COMMAND ----------

# ============================================================
# Data quality configuration
# ============================================================

MIN_REFERENCE_YEAR = 1974
MAX_REFERENCE_YEAR = datetime.now(timezone.utc).year

EXPECTED_TERRITORY_CODE = "52"
EXPECTED_TERRITORIAL_LEVEL = "3"

SUPPORTED_PRODUCT_CODES = [
    "40122",
    "40124",
]

ACCEPTED_METRIC_STATUSES = [
    "VALID",
    "ABSOLUTE_ZERO",
    "NOT_AVAILABLE",
    "NOT_APPLICABLE",
    "SUPPRESSED",
]

EXPECTED_VARIABLE_UNITS = {
    "112": "Quilogramas por Hectare",
    "214": "Toneladas",
    "215": "Mil Reais",
    "216": "Hectares",
    "8331": "Hectares",
}

REQUIRED_COLUMNS = list(dict.fromkeys(
    BUSINESS_KEY_COLUMNS + [
        "territory_name",
        "product_name",
        "variable_name",
        "unit_code",
        "unit_name",
        "metric_value_status",
        "_business_key",
        "_record_id",
        "_run_id",
        "_ingested_at",
        "_ingestion_date",
        "_bronze_loaded_at",
        "_source_file",
        "_file_checksum",
    ]
))


# ============================================================
# Data quality rules
# ============================================================

def validate_silver_quality(df: DataFrame) -> dict:
    """Validate Silver records against business rules."""

    missing_required = F.lit(False)

    for column in REQUIRED_COLUMNS:
        missing_required = (
            missing_required
            | F.col(column).isNull()
            | (F.trim(F.col(column).cast("string")) == "")
        )

    unit_mapping = F.create_map(
        *[
            F.lit(value)
            for pair in EXPECTED_VARIABLE_UNITS.items()
            for value in pair
        ]
    )

    expected_unit = F.element_at(
        unit_mapping,
        F.col("variable_code"),
    )

    rules = {
        "missing_required_fields": missing_required,

        "invalid_reference_year": (
            F.col("reference_year").isNull()
            | ~F.col("reference_year").between(
                MIN_REFERENCE_YEAR,
                MAX_REFERENCE_YEAR,
            )
        ),

        "invalid_territory": (
            (F.col("territory_code")
             != EXPECTED_TERRITORY_CODE)
            | (F.col("territorial_level_code")
               != EXPECTED_TERRITORIAL_LEVEL)
        ),

        "invalid_product": (
            ~F.col("product_code").isin(
                SUPPORTED_PRODUCT_CODES
            )
        ),

        "invalid_variable": (
            ~F.col("variable_code").isin(
                list(EXPECTED_VARIABLE_UNITS)
            )
        ),

        "invalid_measurement_unit": (
            expected_unit.isNull()
            | (
                F.lower(F.col("unit_name"))
                != F.lower(expected_unit)
            )
        ),

        "invalid_metric_status": (
            ~F.col("metric_value_status").isin(
                ACCEPTED_METRIC_STATUSES
            )
        ),

        "negative_metric_value": (
            F.col("metric_value") < 0
        ),

        "inconsistent_metric_value": (
            (
                F.col("metric_value_status").isin(
                    "VALID",
                    "ABSOLUTE_ZERO",
                )
                & F.col("metric_value").isNull()
            )
            | (
                F.col("metric_value_status").isin(
                    "NOT_AVAILABLE",
                    "NOT_APPLICABLE",
                    "SUPPRESSED",
                )
                & F.col("metric_value").isNotNull()
            )
            | (
                (F.col("metric_value_status")
                 == "ABSOLUTE_ZERO")
                & (F.col("metric_value") != 0)
            )
        ),

        "invalid_business_key": (
            ~F.col("_business_key").rlike(
                "^[a-f0-9]{64}$"
            )
        ),

        "invalid_source_record_id": (
            ~F.col("_record_id").rlike(
                "^[a-f0-9]{64}$"
            )
        ),

        "invalid_file_checksum": (
            ~F.col("_file_checksum").rlike(
                "^[a-f0-9]{64}$"
            )
        ),
    }

    # Evaluate quality rules in a consolidated aggregation.
    metrics = df.agg(
        F.count("*").alias("total_records"),

        F.countDistinct("_business_key").alias(
            "unique_business_keys"
        ),

        *[
            F.count(
                F.when(condition, 1)
            ).alias(rule_name)
            for rule_name, condition in rules.items()
        ],
    ).first().asDict()

    total_records = metrics["total_records"]

    metrics["duplicate_business_keys"] = (
        total_records
        - metrics["unique_business_keys"]
    )

    failed_rules = {
        rule_name: metrics[rule_name]
        for rule_name in rules
        if metrics[rule_name] > 0
    }

    if metrics["duplicate_business_keys"] > 0:
        failed_rules["duplicate_business_keys"] = (
            metrics["duplicate_business_keys"]
        )

    if total_records == 0:
        failed_rules["empty_dataset"] = 1

    metrics["failed_rules"] = failed_rules

    metrics["status"] = (
        "FAILED" if failed_rules else "PASSED"
    )

    return metrics

# COMMAND ----------

# MAGIC %md
# MAGIC ## 07 — Incremental Delta MERGE
# MAGIC
# MAGIC Persist validated agricultural records into the Silver
# MAGIC Delta table using an idempotent MERGE strategy.
# MAGIC
# MAGIC ### Persistence rules
# MAGIC
# MAGIC - Create the target Delta table if necessary.
# MAGIC - Validate the target schema.
# MAGIC - Match records using the business key.
# MAGIC - Insert new business records.
# MAGIC - Update only newer source versions.
# MAGIC - Prevent older versions from replacing newer records.
# MAGIC - Preserve source lineage metadata.
# MAGIC - Capture Delta operation metrics.
# MAGIC - Respect the write enablement configuration.

# COMMAND ----------

# ============================================================
# Delta Lake persistence configuration
# ============================================================



# ============================================================
# Silver target preparation
# ============================================================

def prepare_silver_dataframe(df: DataFrame) -> DataFrame:
    """Add Silver processing metadata."""

    return df.withColumn(
        "_silver_loaded_at",
        F.current_timestamp(),
    )


# ============================================================
# Target table initialization
# ============================================================

def ensure_silver_table(df: DataFrame) -> None:
    """Create an empty managed Delta table if necessary."""

    if not ENABLE_WRITE:
        raise PermissionError(
            "Silver table creation is disabled."
        )

    if SOURCE_TABLE == TARGET_TABLE:
        raise ValueError(
            "Source and target tables must be different."
        )

    if not spark.catalog.tableExists(TARGET_TABLE):

        (
            df.limit(0)
            .writeTo(TARGET_TABLE)
            .using("delta")
            .create()
        )

        print(f"Silver table created: {TARGET_TABLE}")

    else:
        print(f"Silver table already exists: {TARGET_TABLE}")


# ============================================================
# Target schema validation
# ============================================================

def validate_silver_target_schema(
    source_df: DataFrame,
) -> None:
    """Validate source and target schema compatibility."""

    target_df = spark.table(TARGET_TABLE)

    source_schema = {
        field.name: field.dataType.simpleString()
        for field in source_df.schema.fields
    }

    target_schema = {
        field.name: field.dataType.simpleString()
        for field in target_df.schema.fields
    }

    if source_schema != target_schema:
        raise ValueError(
            "Silver target schema mismatch. "
            f"Source: {source_schema}. "
            f"Target: {target_schema}."
        )


# ============================================================
# Version comparison
# ============================================================

NEWER_VERSION_CONDITION = """
    source._ingested_at > target._ingested_at

    OR (
        source._ingested_at = target._ingested_at
        AND source._run_id > target._run_id
    )

    OR (
        source._ingested_at = target._ingested_at
        AND source._run_id = target._run_id
        AND source._record_id > target._record_id
    )
"""


# ============================================================
# Incremental Delta MERGE
# ============================================================

def merge_silver(source_df: DataFrame) -> dict:
    """Insert new records and update newer versions."""

    if not ENABLE_WRITE:
        raise PermissionError(
            "Silver MERGE is disabled."
        )

    if SOURCE_TABLE == TARGET_TABLE:
        raise ValueError(
            "Source and target tables must be different."
        )

    # Validate the exact input before persistence.
    report = validate_silver_quality(source_df)

    if report["status"] != "PASSED":
        raise ValueError(
            "Silver persistence blocked by Data Quality. "
            f"Failed rules: {report['failed_rules']}"
        )

    prepared_df = prepare_silver_dataframe(source_df)

    ensure_silver_table(prepared_df)

    validate_silver_target_schema(prepared_df)

    delta_table = DeltaTable.forName(
        spark,
        TARGET_TABLE,
    )

    # Validate existing target records before MERGE.
    target_report = validate_silver_quality(
        spark.table(TARGET_TABLE)
    )

    if (
        target_report["total_records"] > 0
        and target_report["status"] != "PASSED"
    ):
        raise ValueError(
            "Existing Silver table failed Data Quality."
        )

    (
        delta_table.alias("target")
        .merge(
            prepared_df.alias("source"),
            """
            target._business_key =
            source._business_key
            """,
        )
        .whenMatchedUpdateAll(
            condition=NEWER_VERSION_CONDITION,
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Retrieve Delta transaction metrics.
    operation = (
        delta_table.history(1)
        .select(
            "version",
            "operation",
            "operationMetrics",
        )
        .first()
    )

    if operation["operation"] != "MERGE":
        raise RuntimeError(
            "Unexpected Delta operation in table history."
        )

    metrics = operation["operationMetrics"] or {}

    return {
        "target_table": TARGET_TABLE,
        "delta_version": operation["version"],
        "operation": operation["operation"],
        "source_records": report["total_records"],
        "inserted_records": int(
            metrics["numTargetRowsInserted"]
        ),
        "updated_records": int(
            metrics["numTargetRowsUpdated"]
        ),
        "deleted_records": int(
            metrics["numTargetRowsDeleted"]
        ),
        "status": "SUCCESS",
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## 08 — Pipeline Orchestration
# MAGIC
# MAGIC Orchestrate the complete Silver data processing workflow
# MAGIC through a centralized execution function.
# MAGIC
# MAGIC The Bronze Delta version is fixed per run. Execute with a single
# MAGIC Silver writer; transaction metrics use the latest Delta history entry.
# MAGIC
# MAGIC ### Responsibilities
# MAGIC
# MAGIC - Generate a unique pipeline execution identifier.
# MAGIC - Read and validate Bronze data.
# MAGIC - Execute data standardization.
# MAGIC - Convert business data types.
# MAGIC - Deduplicate business records.
# MAGIC - Enforce data quality rules.
# MAGIC - Support dry-run execution.
# MAGIC - Execute controlled Delta MERGE operations.
# MAGIC - Capture execution metrics and duration.
# MAGIC - Propagate pipeline failures.

# COMMAND ----------

# ============================================================
# Silver pipeline orchestration
# ============================================================

def run_silver_pipeline() -> tuple[dict, DataFrame]:
    """Execute the complete Silver processing workflow."""

    pipeline_run_id = str(uuid4())
    started_at = datetime.now(timezone.utc)

    current_stage = "INITIALIZATION"

    summary = {
        "pipeline_name": PIPELINE_NAME,
        "pipeline_run_id": pipeline_run_id,
        "source_table": SOURCE_TABLE,
        "target_table": TARGET_TABLE,
        "started_at": started_at.isoformat(),
        "write_enabled": ENABLE_WRITE,
        "input_records": 0,
        "output_records": 0,
        "redundant_versions": 0,
        "inserted_records": 0,
        "updated_records": 0,
        "deleted_records": 0,
        "quality_status": "NOT_EXECUTED",
        "delta_version": None,
        "status": "RUNNING",
    }

    print("=" * 60)
    print("AGRODATA INTELLIGENCE - SILVER PIPELINE")
    print("=" * 60)

    print(f"Pipeline run ID: {pipeline_run_id}")
    print(f"Started at: {started_at.isoformat()}")
    print(f"Write enabled: {ENABLE_WRITE}")

    try:

        # ----------------------------------------------------
        # Stage 01 - Read Bronze
        # ----------------------------------------------------

        current_stage = "BRONZE_READ"

        print(f"\n[01] {current_stage}")

        bronze_version = int(
            DeltaTable.forName(spark, SOURCE_TABLE)
            .history(1).select("version").first()["version"]
        )
        summary["bronze_version"] = bronze_version
        source_df = read_bronze_data(bronze_version)

        summary["input_records"] = source_df.count()

        print(
            f"Input records: "
            f"{summary['input_records']}"
        )

        # ----------------------------------------------------
        # Stage 02 - Standardization
        # ----------------------------------------------------

        current_stage = "STANDARDIZATION"

        print(f"\n[02] {current_stage}")

        standardized_data = standardize_bronze_data(
            source_df
        )

        print("Standardization completed.")

        # ----------------------------------------------------
        # Stage 03 - Data type conversion
        # ----------------------------------------------------

        current_stage = "TYPE_CONVERSION"

        print(f"\n[03] {current_stage}")

        typed_data = convert_data_types(
            standardized_data
        )

        print("Type conversion configured.")

        # ----------------------------------------------------
        # Stage 04 - Deduplication
        # ----------------------------------------------------

        current_stage = "DEDUPLICATION"

        print(f"\n[04] {current_stage}")

        silver_data = deduplicate_business_records(
            typed_data
        )

        print("Deduplication configured.")

        # ----------------------------------------------------
        # Stage 05 - Data Quality
        # ----------------------------------------------------

        current_stage = "DATA_QUALITY"

        print(f"\n[05] {current_stage}")

        report = validate_silver_quality(
            silver_data
        )

        summary["quality_status"] = report["status"]

        summary["output_records"] = report[
            "total_records"
        ]

        summary["redundant_versions"] = (
            summary["input_records"]
            - summary["output_records"]
        )

        if report["status"] != "PASSED":
            raise ValueError(
                "Silver Data Quality validation failed. "
                f"Failed rules: {report['failed_rules']}"
            )

        print("Data Quality: PASSED")

        # ----------------------------------------------------
        # Stage 06 - Controlled persistence
        # ----------------------------------------------------

        current_stage = "PERSISTENCE"

        print(f"\n[06] {current_stage}")

        if ENABLE_WRITE:

            merge_result = merge_silver(
                silver_data
            )

            summary["inserted_records"] = (
                merge_result["inserted_records"]
            )

            summary["updated_records"] = (
                merge_result["updated_records"]
            )

            summary["deleted_records"] = (
                merge_result["deleted_records"]
            )

            summary["delta_version"] = (
                merge_result["delta_version"]
            )

            summary["status"] = "SUCCESS"

            print("Delta MERGE completed successfully.")

        else:

            summary["status"] = "DRY_RUN_SUCCESS"

            print(
                "Dry run completed. "
                "No data has been written."
            )

    except Exception as error:

        summary["status"] = "FAILED"

        summary["failed_stage"] = current_stage

        summary["error_type"] = type(error).__name__

        print(
            f"\nPipeline failed at stage: "
            f"{current_stage}"
        )

        print(
            f"Error type: "
            f"{type(error).__name__}"
        )

        raise

    finally:

        finished_at = datetime.now(timezone.utc)

        summary["finished_at"] = (
            finished_at.isoformat()
        )

        summary["duration_seconds"] = round(
            (finished_at - started_at).total_seconds(),
            3,
        )

        print("\n" + "=" * 60)
        print("SILVER PIPELINE EXECUTION SUMMARY")
        print("=" * 60)

        for key, value in summary.items():
            print(f"{key:<24}: {value}")

        print("=" * 60)

    return summary, silver_data

# COMMAND ----------

# MAGIC %md
# MAGIC ## 09 — Controlled Pipeline Execution
# MAGIC
# MAGIC Execute the Silver pipeline using the configured
# MAGIC write enablement policy.
# MAGIC
# MAGIC ### Execution modes
# MAGIC
# MAGIC - Dry run: validate the complete processing workflow.
# MAGIC - Write mode: persist validated records using Delta MERGE.
# MAGIC
# MAGIC ### Safety requirements
# MAGIC
# MAGIC - Disable writes by default.
# MAGIC - Enforce data quality before persistence.
# MAGIC - Capture execution metrics.
# MAGIC - Propagate pipeline failures.

# COMMAND ----------

# ============================================================
# Controlled pipeline execution
# ============================================================

print("=" * 60)
print("SILVER CONTROLLED EXECUTION")
print("=" * 60)

execution_mode = (
    "WRITE" if ENABLE_WRITE else "DRY_RUN"
)

print(f"Execution mode: {execution_mode}")
print(f"Write enabled: {ENABLE_WRITE}")

# Execute the complete Silver pipeline.
pipeline_summary, expected_silver_df = run_silver_pipeline()

# Display consolidated execution metrics.
display(
    spark.createDataFrame([
        (
            pipeline_summary["pipeline_run_id"],
            execution_mode,
            pipeline_summary["input_records"],
            pipeline_summary["output_records"],
            pipeline_summary["redundant_versions"],
            pipeline_summary["inserted_records"],
            pipeline_summary["updated_records"],
            pipeline_summary["deleted_records"],
            pipeline_summary["quality_status"],
            pipeline_summary["duration_seconds"],
            pipeline_summary["status"],
        )
    ],
    schema="""
        pipeline_run_id STRING,
        execution_mode STRING,
        input_records LONG,
        output_records LONG,
        redundant_versions LONG,
        inserted_records LONG,
        updated_records LONG,
        deleted_records LONG,
        quality_status STRING,
        duration_seconds DOUBLE,
        status STRING
    """)
)

# Verify target table availability.
print(
    "Target table exists: "
    f"{spark.catalog.tableExists(TARGET_TABLE)}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10 — Final Data Quality Verification
# MAGIC
# MAGIC Validate the persisted Silver Delta table after a successful write.
# MAGIC Dry runs skip persisted-table verification.
# MAGIC
# MAGIC ### Validation objectives
# MAGIC
# MAGIC - Verify target table availability.
# MAGIC - Validate the persisted schema.
# MAGIC - Validate business key uniqueness.
# MAGIC - Verify data quality rules.
# MAGIC - Compare Bronze and Silver record counts.
# MAGIC - Inspect Delta Lake transaction history.
# MAGIC - Validate persisted data against expected records.

# COMMAND ----------

if pipeline_summary["status"] == "DRY_RUN_SUCCESS":
    print("Dry run: persisted table verification skipped.")
else:


    # ============================================================
    # Final Silver table verification
    # ============================================================

    if not spark.catalog.tableExists(TARGET_TABLE):
        raise ValueError(
            f"Silver table does not exist: {TARGET_TABLE}"
        )

    final_silver_df = spark.table(TARGET_TABLE)

    # Validate persisted schema.
    validate_silver_target_schema(
        prepare_silver_dataframe(expected_silver_df)
    )

    # Validate persisted data quality.
    final_quality_report = validate_silver_quality(
        final_silver_df
    )

    # Compare Bronze and Silver record counts.
    bronze_total = pipeline_summary["input_records"]

    silver_total = final_quality_report["total_records"]

    expected_total = expected_silver_df.count()

    # Compare persisted records with expected records,
    # excluding the generated Silver loading timestamp.
    comparison_columns = expected_silver_df.columns

    expected_df = expected_silver_df.select(
        *comparison_columns
    )

    persisted_df = final_silver_df.select(
        *comparison_columns
    )

    missing_records = expected_df.exceptAll(
        persisted_df
    ).count()

    unexpected_records = persisted_df.exceptAll(
        expected_df
    ).count()

    # Validate Silver processing metadata.
    null_silver_timestamps = final_silver_df.filter(
        F.col("_silver_loaded_at").isNull()
    ).count()

    # ============================================================
    # Final verification report
    # ============================================================

    print("=" * 60)
    print("FINAL SILVER TABLE VERIFICATION")
    print("=" * 60)

    print(f"Target table:            {TARGET_TABLE}")
    print(f"Bronze records:          {bronze_total}")
    print(f"Silver records:          {silver_total}")
    print(f"Expected records:        {expected_total}")
    print(f"Silver columns:          {len(final_silver_df.columns)}")

    print(
        "Unique business keys:    "
        f"{final_quality_report['unique_business_keys']}"
    )

    print(
        "Duplicate business keys: "
        f"{final_quality_report['duplicate_business_keys']}"
    )

    print(f"Missing records:         {missing_records}")
    print(f"Unexpected records:      {unexpected_records}")
    print(f"Null Silver timestamps:  {null_silver_timestamps}")

    print(
        "Quality status:          "
        f"{final_quality_report['status']}"
    )

    # ============================================================
    # Final quality gate
    # ============================================================

    if (
        final_quality_report["status"] != "PASSED"
        or silver_total != expected_total
        or missing_records != 0
        or unexpected_records != 0
        or null_silver_timestamps != 0
    ):
        raise ValueError(
            "Final Silver verification failed."
        )

    print("=" * 60)
    print("Verification status: PASSED")
    print("=" * 60)

    # ============================================================
    # Delta Lake transaction history
    # ============================================================

    display(
        DeltaTable.forName(spark, TARGET_TABLE)
        .history(10)
        .select(
            "version",
            "timestamp",
            "operation",
            "operationMetrics",
        )
        .orderBy(F.col("version").desc())
    )

    # ============================================================
    # Business data distribution
    # ============================================================

    display(
        final_silver_df
        .groupBy(
            "territory_name",
            "product_name",
        )
        .agg(
            F.count("*").alias("total_records"),
            F.countDistinct("reference_year").alias("total_years"),
            F.countDistinct("variable_code").alias("total_metrics"),
            F.min("reference_year").alias("first_year"),
            F.max("reference_year").alias("last_year"),
        )
        .orderBy("product_name")
    )

# COMMAND ----------

