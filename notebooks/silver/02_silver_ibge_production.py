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
# 01. PIPELINE PARAMETERS
# ============================================================

dbutils.widgets.dropdown(
    "enable_write",
    "false",
    ["false", "true"],
    "Enable Write",
)

dbutils.widgets.dropdown(
    "execution_context",
    "standalone",
    ["standalone", "orchestrated"],
    "Execution Context",
)

dbutils.widgets.text(
    "bronze_version",
    "",
    "Bronze Delta Version",
)

dbutils.widgets.text(
    "bronze_quality_status",
    "",
    "Bronze Quality Status",
)

dbutils.widgets.text(
    "bronze_status",
    "",
    "Bronze Pipeline Status",
)

dbutils.widgets.text(
    "bronze_execution_mode",
    "",
    "Bronze Execution Mode",
)

dbutils.widgets.text(
    "bronze_pipeline_id",
    "",
    "Bronze Pipeline ID",
)


# ============================================================
# 02. PARAMETER READING
# ============================================================

write_parameter = (
    dbutils.widgets.get("enable_write")
    .strip()
    .lower()
)

EXECUTION_CONTEXT = (
    dbutils.widgets.get("execution_context")
    .strip()
    .lower()
)

bronze_version_parameter = (
    dbutils.widgets.get("bronze_version")
    .strip()
)

BRONZE_QUALITY_STATUS = (
    dbutils.widgets.get("bronze_quality_status")
    .strip()
    .upper()
)

BRONZE_STATUS = (
    dbutils.widgets.get("bronze_status")
    .strip()
    .upper()
)

BRONZE_EXECUTION_MODE = (
    dbutils.widgets.get("bronze_execution_mode")
    .strip()
    .upper()
)

BRONZE_PIPELINE_ID = (
    dbutils.widgets.get("bronze_pipeline_id")
    .strip()
)


# ============================================================
# 03. PARAMETER VALIDATION
# ============================================================

if write_parameter not in {"true", "false"}:
    raise ValueError(
        "Invalid enable_write parameter."
    )

if EXECUTION_CONTEXT not in {
    "standalone",
    "orchestrated",
}:
    raise ValueError(
        "Invalid execution context."
    )

ENABLE_WRITE = write_parameter == "true"

EXECUTION_MODE = (
    "WRITE" if ENABLE_WRITE else "DRY_RUN"
)

REQUESTED_BRONZE_VERSION = None

if bronze_version_parameter:

    if not bronze_version_parameter.isascii() or not (
        bronze_version_parameter.isdecimal()
    ):
        raise ValueError(
            "Bronze version must be a "
            "non-negative integer."
        )

    REQUESTED_BRONZE_VERSION = int(
        bronze_version_parameter
    )


# ============================================================
# 04. ENVIRONMENT CONFIGURATION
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


# ============================================================
# 05. CONFIGURATION VALIDATION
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
# 06. UPSTREAM TASK VALIDATION
# ============================================================

if EXECUTION_CONTEXT == "orchestrated":

    if REQUESTED_BRONZE_VERSION is None:

        raise ValueError(
            "Bronze version is required "
            "for orchestrated execution."
        )

    if not BRONZE_PIPELINE_ID:

        raise ValueError(
            "Bronze pipeline ID is required."
        )

    if BRONZE_QUALITY_STATUS != "PASSED":

        raise RuntimeError(
            "Silver execution blocked: "
            "Bronze quality validation did not pass."
        )

    if BRONZE_EXECUTION_MODE != EXECUTION_MODE:

        raise RuntimeError(
            "Silver execution blocked: "
            "Bronze and Silver execution modes "
            "must be consistent."
        )

    expected_bronze_status = (
        "SUCCESS"
        if ENABLE_WRITE
        else "DRY_RUN_SUCCESS"
    )

    if BRONZE_STATUS != expected_bronze_status:

        raise RuntimeError(
            "Silver execution blocked: "
            "invalid Bronze pipeline status."
        )

    UPSTREAM_VALIDATION_STATUS = "PASSED"

else:

    UPSTREAM_VALIDATION_STATUS = (
        "NOT_REQUIRED"
    )


# ============================================================
# 07. CONFIGURATION SUMMARY
# ============================================================

print("=" * 60)
print("AGRODATA INTELLIGENCE - SILVER LAYER")
print("=" * 60)

print(f"Pipeline:            {PIPELINE_NAME}")
print(f"Source table:        {SOURCE_TABLE}")
print(f"Target table:        {TARGET_TABLE}")
print(f"Spark version:       {spark.version}")

print(f"Execution context:   {EXECUTION_CONTEXT}")
print(f"Execution mode:      {EXECUTION_MODE}")
print(f"Write enabled:       {ENABLE_WRITE}")

print(
    "Requested version:   "
    f"{REQUESTED_BRONZE_VERSION}"
)

print(
    "Bronze quality:      "
    f"{BRONZE_QUALITY_STATUS or 'NOT_PROVIDED'}"
)

print(
    "Bronze status:       "
    f"{BRONZE_STATUS or 'NOT_PROVIDED'}"
)

print(
    "Bronze mode:         "
    f"{BRONZE_EXECUTION_MODE or 'NOT_PROVIDED'}"
)

print(
    "Bronze pipeline ID:  "
    f"{BRONZE_PIPELINE_ID or 'NOT_PROVIDED'}"
)

print(
    "Upstream validation: "
    f"{UPSTREAM_VALIDATION_STATUS}"
)

print("=" * 60)
print("Configuration validated successfully.")
print("No data has been written.")
print("=" * 60)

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

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from delta.tables import DeltaTable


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
# Incremental change detection
# ============================================================

def detect_silver_changes(
    source_df: DataFrame,
    target_df: DataFrame,
) -> dict:
    """Identify new, newer and unchanged business records."""

    comparison_df = (
        source_df.alias("source")
        .join(
            target_df.select(
                "_business_key",
                "_ingested_at",
                "_run_id",
                "_record_id",
            ).alias("target"),
            F.col("source._business_key")
            == F.col("target._business_key"),
            "left",
        )
        .select(
            F.when(
                F.col("target._business_key").isNull(),
                F.lit("INSERT"),
            )
            .when(
                F.expr(NEWER_VERSION_CONDITION),
                F.lit("UPDATE"),
            )
            .otherwise(
                F.lit("UNCHANGED"),
            )
            .alias("change_type")
        )
    )

    metrics = comparison_df.agg(
        F.count("*").alias("total_records"),
        F.count(
            F.when(F.col("change_type") == "INSERT", 1)
        ).alias("insert_candidates"),
        F.count(
            F.when(F.col("change_type") == "UPDATE", 1)
        ).alias("update_candidates"),
        F.count(
            F.when(F.col("change_type") == "UNCHANGED", 1)
        ).alias("unchanged_records"),
    ).first().asDict()

    metrics["has_changes"] = (
        metrics["insert_candidates"] > 0
        or metrics["update_candidates"] > 0
    )

    return metrics


# ============================================================
# Incremental Delta MERGE
# ============================================================

def merge_silver(source_df: DataFrame) -> dict:
    """Persist only new records and newer versions."""

    if not ENABLE_WRITE:
        raise PermissionError(
            "Silver MERGE is disabled."
        )

    if SOURCE_TABLE == TARGET_TABLE:
        raise ValueError(
            "Source and target tables must be different."
        )

    # Validate source data before persistence.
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

    # Identify the current target snapshot.
    current_version = int(
        delta_table.history(1)
        .select("version")
        .first()["version"]
    )

    target_df = (
        spark.read
        .format("delta")
        .option("versionAsOf", current_version)
        .table(TARGET_TABLE)
    )

    # Validate the existing target snapshot.
    target_report = validate_silver_quality(target_df)

    if (
        target_report["total_records"] > 0
        and target_report["status"] != "PASSED"
    ):
        raise ValueError(
            "Existing Silver table failed Data Quality."
        )

    # Identify changes before executing MERGE.
    changes = detect_silver_changes(
        source_df=prepared_df,
        target_df=target_df,
    )

    if changes["total_records"] != report["total_records"]:
        raise RuntimeError(
            "Silver change detection record count mismatch."
        )

    print("=" * 60)
    print("SILVER INCREMENTAL CHANGE DETECTION")
    print("=" * 60)

    for key, value in changes.items():
        print(f"{key:<25}: {value}")

    print("=" * 60)

    # Detect target changes during validation.
    latest_version = int(
        delta_table.history(1)
        .select("version")
        .first()["version"]
    )

    if latest_version != current_version:
        raise RuntimeError(
            "Silver target changed during validation. "
            "Retry the pipeline."
        )

    # Avoid unnecessary Delta transactions.
    if not changes["has_changes"]:

        print("No changes detected. MERGE skipped.")
        print(f"Delta version preserved: {current_version}")

        return {
            "target_table": TARGET_TABLE,
            "delta_version": current_version,
            "operation": "NO_CHANGES",
            "source_records": report["total_records"],
            "inserted_records": 0,
            "updated_records": 0,
            "deleted_records": 0,
            "status": "SUCCESS",
        }

    # Execute incremental persistence.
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

    inserted_records = int(
        metrics["numTargetRowsInserted"]
    )

    updated_records = int(
        metrics["numTargetRowsUpdated"]
    )

    deleted_records = int(
        metrics["numTargetRowsDeleted"]
    )

    if (
        inserted_records != changes["insert_candidates"]
        or updated_records != changes["update_candidates"]
        or deleted_records != 0
    ):
        raise RuntimeError(
            "Delta MERGE metrics differ from expected changes."
        )

    return {
        "target_table": TARGET_TABLE,
        "delta_version": int(operation["version"]),
        "operation": operation["operation"],
        "source_records": report["total_records"],
        "inserted_records": inserted_records,
        "updated_records": updated_records,
        "deleted_records": deleted_records,
        "status": "SUCCESS",
    }


# ============================================================
# Initialization report
# ============================================================

print("=" * 60)
print("SILVER INCREMENTAL PERSISTENCE INITIALIZED")
print("=" * 60)
print("Change detection: ENABLED")
print("Unnecessary MERGE prevention: ENABLED")
print("Version comparison: ENABLED")
print("Data Quality protection: ENABLED")
print("Persistence functions initialized successfully.")
print("No data has been written.")
print("=" * 60)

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
# 01. BRONZE VERSION RESOLUTION
# ============================================================

def resolve_bronze_version() -> int:
    """Resolve the Bronze snapshot for Silver processing."""

    latest_version = int(
        DeltaTable.forName(spark, SOURCE_TABLE)
        .history(1)
        .select("version")
        .first()["version"]
    )

    if EXECUTION_CONTEXT == "orchestrated":

        if UPSTREAM_VALIDATION_STATUS != "PASSED":
            raise RuntimeError(
                "Upstream validation did not pass."
            )

        if REQUESTED_BRONZE_VERSION is None:
            raise ValueError(
                "Bronze version is required."
            )

    selected_version = (
        REQUESTED_BRONZE_VERSION
        if REQUESTED_BRONZE_VERSION is not None
        else latest_version
    )

    if selected_version < 0:
        raise ValueError(
            "Bronze version cannot be negative."
        )

    if selected_version > latest_version:
        raise ValueError(
            "Requested Bronze version does not exist."
        )

    print(f"Latest Bronze version:   {latest_version}")
    print(f"Selected Bronze version: {selected_version}")

    return selected_version


# ============================================================
# 02. SILVER PIPELINE ORCHESTRATION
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
        "execution_context": EXECUTION_CONTEXT,
        "execution_mode": EXECUTION_MODE,
        "write_enabled": ENABLE_WRITE,
        "bronze_pipeline_id": (
            BRONZE_PIPELINE_ID or None
        ),
        "upstream_validation": (
            UPSTREAM_VALIDATION_STATUS
        ),
        "bronze_version": None,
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
    print(f"Execution context: {EXECUTION_CONTEXT}")
    print(f"Execution mode: {EXECUTION_MODE}")
    print(f"Write enabled: {ENABLE_WRITE}")

    try:

        # ----------------------------------------------------
        # Stage 01 - Read Bronze
        # ----------------------------------------------------

        current_stage = "BRONZE_READ"

        print(f"\n[01] {current_stage}")

        bronze_version = resolve_bronze_version()

        summary["bronze_version"] = bronze_version

        source_df = read_bronze_data(
            bronze_version
        )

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

            print("Silver persistence completed.")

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


# ============================================================
# 03. CONTROLLER INITIALIZATION
# ============================================================

print("=" * 60)
print("SILVER PIPELINE ORCHESTRATION")
print("=" * 60)

print("Pipeline controller:     INITIALIZED")
print("Bronze version control: CONFIGURED")
print("Upstream validation:    CONFIGURED")
print("Data transformation:    CONFIGURED")
print("Data quality:           CONFIGURED")
print("Write control:          CONFIGURED")
print("Execution metrics:      CONFIGURED")

print(f"Execution context:      {EXECUTION_CONTEXT}")
print(f"Execution mode:         {EXECUTION_MODE}")
print(f"Write enabled:          {ENABLE_WRITE}")
print(f"Requested version:      {REQUESTED_BRONZE_VERSION}")

print("=" * 60)
print("Silver pipeline controller initialized successfully.")
print("Pipeline execution has not been triggered.")
print("=" * 60)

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
# 01. CONTROLLED PIPELINE EXECUTION
# ============================================================

print("=" * 60)
print("SILVER CONTROLLED EXECUTION")
print("=" * 60)

print(f"Execution context: {EXECUTION_CONTEXT}")
print(f"Execution mode:    {EXECUTION_MODE}")
print(f"Write enabled:     {ENABLE_WRITE}")
print(f"Requested version: {REQUESTED_BRONZE_VERSION}")


# ============================================================
# 02. EXECUTE SILVER PIPELINE
# ============================================================

pipeline_summary, silver_data = run_silver_pipeline()


# ============================================================
# 03. PIPELINE STATUS VALIDATION
# ============================================================

expected_status = (
    "SUCCESS"
    if ENABLE_WRITE
    else "DRY_RUN_SUCCESS"
)

if pipeline_summary["status"] != expected_status:

    raise RuntimeError(
        "Unexpected Silver pipeline status. "
        f"Expected: {expected_status}. "
        f"Received: {pipeline_summary['status']}."
    )

if pipeline_summary["quality_status"] != "PASSED":

    raise RuntimeError(
        "Silver pipeline failed Data Quality."
    )


# ============================================================
# 04. SOURCE VERSION VALIDATION
# ============================================================

if REQUESTED_BRONZE_VERSION is not None:

    if (
        pipeline_summary["bronze_version"]
        != REQUESTED_BRONZE_VERSION
    ):

        raise RuntimeError(
            "Silver processed an unexpected "
            "Bronze Delta version."
        )


# ============================================================
# 05. DRY RUN SAFETY VALIDATION
# ============================================================

if not ENABLE_WRITE:

    write_metrics = [
        "inserted_records",
        "updated_records",
        "deleted_records",
    ]

    for metric in write_metrics:

        if pipeline_summary[metric] != 0:

            raise RuntimeError(
                "Unexpected write operation "
                f"during Dry Run: {metric}."
            )

    if pipeline_summary["delta_version"] is not None:

        raise RuntimeError(
            "Unexpected Delta write version "
            "during Dry Run."
        )


# ============================================================
# 06. CONSOLIDATED EXECUTION REPORT
# ============================================================

print("\n" + "=" * 60)
print("SILVER CONTROLLED EXECUTION REPORT")
print("=" * 60)

report_fields = [
    "pipeline_run_id",
    "bronze_pipeline_id",
    "execution_context",
    "execution_mode",
    "bronze_version",
    "input_records",
    "output_records",
    "redundant_versions",
    "inserted_records",
    "updated_records",
    "deleted_records",
    "delta_version",
    "quality_status",
    "duration_seconds",
    "status",
]

for field in report_fields:

    print(
        f"{field:<24}: "
        f"{pipeline_summary[field]}"
    )


# ============================================================
# 07. EXECUTION RESULT
# ============================================================

print("=" * 60)

print(
    "Target table exists: "
    f"{spark.catalog.tableExists(TARGET_TABLE)}"
)

print("Execution validation: PASSED")

if not ENABLE_WRITE:
    print("Dry Run completed without persistence.")

print("=" * 60)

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

# ============================================================
# Silver final quality gate
# ============================================================

def validate_persisted_silver(
    candidate_df: DataFrame,
    summary: dict,
) -> dict:
    """Validate the persisted Silver snapshot."""

    expected_status = (
        "SUCCESS" if ENABLE_WRITE else "DRY_RUN_SUCCESS"
    )

    if summary["status"] != expected_status:
        raise RuntimeError(
            "Silver pipeline did not complete successfully."
        )

    if summary["quality_status"] != "PASSED":
        raise RuntimeError(
            "Silver candidate failed Data Quality."
        )

    if not spark.catalog.tableExists(TARGET_TABLE):
        raise RuntimeError(
            "Silver target table does not exist."
        )

    delta_table = DeltaTable.forName(
        spark,
        TARGET_TABLE,
    )

    current_version = int(
        delta_table.history(1)
        .select("version")
        .first()["version"]
    )

    if ENABLE_WRITE:

        if summary["delta_version"] is None:
            raise RuntimeError(
                "Silver write version is missing."
            )

        if current_version != int(summary["delta_version"]):
            raise RuntimeError(
                "Silver target version changed after persistence."
            )

    # Read a fixed Delta snapshot.
    persisted_df = (
        spark.read
        .format("delta")
        .option("versionAsOf", current_version)
        .table(TARGET_TABLE)
    )

    # Validate persisted schema.
    expected_schema = {
        field.name: field.dataType.simpleString()
        for field in prepare_silver_dataframe(
            candidate_df
        ).schema.fields
    }

    persisted_schema = {
        field.name: field.dataType.simpleString()
        for field in persisted_df.schema.fields
    }

    if expected_schema != persisted_schema:
        raise RuntimeError(
            "Persisted Silver schema mismatch."
        )

    # Validate persisted business records.
    quality_report = validate_silver_quality(
        persisted_df
    )

    null_silver_timestamps = (
        persisted_df
        .filter(F.col("_silver_loaded_at").isNull())
        .count()
    )

    if quality_report["status"] != "PASSED":
        raise RuntimeError(
            "Persisted Silver failed Data Quality. "
            f"Rules: {quality_report['failed_rules']}"
        )

    if null_silver_timestamps != 0:
        raise RuntimeError(
            "Silver loading timestamps contain null values."
        )

    # Compare candidate and persisted records in WRITE mode.
    missing_records = None
    unexpected_records = None

    if ENABLE_WRITE:

        comparison_columns = candidate_df.columns

        expected_df = candidate_df.select(
            *comparison_columns
        )

        actual_df = persisted_df.select(
            *comparison_columns
        )

        missing_records = (
            expected_df.exceptAll(actual_df).count()
        )

        unexpected_records = (
            actual_df.exceptAll(expected_df).count()
        )

        if (
            missing_records != 0
            or unexpected_records != 0
            or quality_report["total_records"]
            != summary["output_records"]
        ):
            raise RuntimeError(
                "Persisted Silver differs from the "
                "expected candidate snapshot."
            )

    return {
        "target_table": TARGET_TABLE,
        "table_version": current_version,
        "total_records": quality_report["total_records"],
        "total_columns": len(persisted_df.columns),
        "unique_business_keys": (
            quality_report["unique_business_keys"]
        ),
        "duplicate_business_keys": (
            quality_report["duplicate_business_keys"]
        ),
        "null_silver_timestamps": null_silver_timestamps,
        "missing_records": missing_records,
        "unexpected_records": unexpected_records,
        "quality_status": "PASSED",
    }


# ============================================================
# Execute final quality gate
# ============================================================

final_quality_report = validate_persisted_silver(
    candidate_df=silver_data,
    summary=pipeline_summary,
)

print("=" * 60)
print("SILVER FINAL QUALITY GATE")
print("=" * 60)

print(f"Execution mode: {EXECUTION_MODE}")

for key, value in final_quality_report.items():
    print(f"{key:<28}: {value}")

if not ENABLE_WRITE:
    print(
        "DRY_RUN: persisted snapshot validated "
        "independently from candidate data."
    )

print("Verification status: PASSED")
print("=" * 60)


# ============================================================
# Downstream orchestration task values
# ============================================================

task_values = {
    "pipeline_id": pipeline_summary["pipeline_run_id"],
    "execution_mode": EXECUTION_MODE,
    "target_table": TARGET_TABLE,
    "table_version": final_quality_report["table_version"],
    "total_records": final_quality_report["total_records"],
    "inserted_records": pipeline_summary["inserted_records"],
    "updated_records": pipeline_summary["updated_records"],
    "deleted_records": pipeline_summary["deleted_records"],
    "bronze_version": pipeline_summary["bronze_version"],
    "bronze_pipeline_id": (
        pipeline_summary["bronze_pipeline_id"] or ""
    ),
    "quality_status": final_quality_report["quality_status"],
    "status": pipeline_summary["status"],
}

print("=" * 60)
print("SILVER ORCHESTRATION TASK VALUES")
print("=" * 60)

for key, value in task_values.items():

    dbutils.jobs.taskValues.set(
        key=key,
        value=value,
    )

    print(f"{key:<28}: {value}")

print("=" * 60)
print("Task values prepared successfully.")
print("SILVER PIPELINE COMPLETED")
print("=" * 60)

# COMMAND ----------

