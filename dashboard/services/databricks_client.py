"""Read-only Databricks SQL client and connectivity spike for the Gold layer."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from dataclasses import dataclass
from importlib.util import find_spec
from pathlib import Path
from time import perf_counter
from typing import Any

from dotenv import dotenv_values

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ALLOWED_GOLD_TABLE = "agro_data.gold.fact_agricultural_production"
DEFAULT_TIMEOUT_SECONDS = 30
REQUIRED_ENV_VARS: tuple[str, ...] = (
    "DATABRICKS_HOST",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_TOKEN",
)

GOLD_EXPECTED_COLUMNS: tuple[str, ...] = (
    # Dimensions (7)
    "territorial_level_code",
    "territorial_level_name",
    "territory_code",
    "territory_name",
    "reference_year",
    "product_code",
    "product_name",
    # Base metrics (5)
    "production_quantity_tons",
    "average_yield_kg_ha",
    "production_value_brl",
    "harvested_area_ha",
    "planted_area_ha",
    # Gold KPIs (5)
    "production_value_per_ton_brl",
    "production_value_per_hectare_brl",
    "yield_tons_per_hectare",
    "harvested_area_pct",
    "unharvested_area_ha",
    # Gold YoY metrics (6)
    "production_quantity_yoy_pct",
    "production_value_yoy_pct",
    "yield_yoy_pct",
    "planted_area_yoy_pct",
    "harvested_area_yoy_pct",
    "production_value_per_ton_yoy_pct",
    # Lineage (4)
    "_gold_business_key",
    "_source_table",
    "_silver_version",
    "_gold_loaded_at",
)


class DataSourceError(Exception):
    """Base sanitized exception for data source failures."""


class DataSourceConfigError(DataSourceError):
    """Raised when required read-only connection configuration is missing/invalid."""


class DataSourceAuthError(DataSourceError):
    """Raised when Databricks SQL authentication or authorization fails."""


class DataSourceUnavailableError(DataSourceError):
    """Raised when Databricks SQL endpoint is unreachable or times out."""


class DataContractError(DataSourceError):
    """Raised when the queried Gold table violates the expected schema contract."""


@dataclass(frozen=True, repr=False)
class DatabricksConnectionConfig:
    """Validated, non-printable Databricks SQL connection configuration."""

    server_hostname: str
    http_path: str
    access_token: str
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS

    def __repr__(self) -> str:
        return "DatabricksConnectionConfig(configured=True)"


@dataclass(frozen=True)
class ConnectivitySpikeReport:
    """Sanitized report produced by the read-only connectivity spike."""

    status: str
    driver_available: bool
    latency_ms: float | None
    row_count: int | None
    column_count: int | None
    contract_valid: bool | None
    min_year: int | None
    max_year: int | None
    latest_silver_version: int | None
    latest_gold_loaded_at: str | None
    error_category: str | None
    message: str


def build_gold_select_query() -> str:
    """Build a fixed, strictly read-only SELECT query for the Gold fact table."""

    columns_sql = ",\n    ".join(GOLD_EXPECTED_COLUMNS)
    return (
        f"SELECT\n    {columns_sql}\n"
        f"FROM {ALLOWED_GOLD_TABLE}\n"
        "ORDER BY reference_year ASC, product_code ASC"
    )


def _is_driver_available() -> bool:
    """Check whether databricks-sql-connector is importable."""

    return find_spec("databricks.sql") is not None


def _parse_timeout(raw_timeout: str | None) -> int:
    """Parse socket timeout safely without exposing raw invalid values."""

    if raw_timeout is None or not raw_timeout.strip():
        return DEFAULT_TIMEOUT_SECONDS

    try:
        parsed = int(raw_timeout.strip())
    except ValueError as exc:
        raise DataSourceConfigError(
            "DATABRICKS_SQL_TIMEOUT_SECONDS deve ser um inteiro positivo."
        ) from exc

    if parsed <= 0:
        raise DataSourceConfigError(
            "DATABRICKS_SQL_TIMEOUT_SECONDS deve ser maior que zero."
        )

    return parsed


def _read_env_file(env_path: Path) -> dict[str, str | None]:
    """Read key-value pairs from .env safely without mutating os.environ."""

    if not env_path.is_file():
        return {}

    try:
        parsed = dotenv_values(
            env_path,
            encoding="utf-8-sig",
            interpolate=False,
        )
    except UnicodeError:
        raise DataSourceConfigError(
            "Não foi possível ler o arquivo .env em UTF-8. "
            "Salve o arquivo em UTF-8."
        ) from None
    except OSError:
        raise DataSourceConfigError(
            "Não foi possível acessar o arquivo .env na raiz do projeto."
        ) from None

    return dict(parsed)


def _resolve_setting(
    var_name: str,
    file_values: dict[str, str | None],
) -> str:
    """Resolve setting giving priority to non-empty process env vars."""

    process_value = os.getenv(var_name)
    if process_value is not None and process_value.strip():
        return process_value.strip()

    file_value = file_values.get(var_name)
    if file_value is not None and file_value.strip():
        return file_value.strip()

    return ""


def load_connection_config(
    *, load_env_file: bool = True
) -> DatabricksConnectionConfig:
    """Load and validate Databricks SQL configuration without logging values."""

    file_values = _read_env_file(PROJECT_ROOT / ".env") if load_env_file else {}

    values: dict[str, str] = {}
    missing: list[str] = []

    for var_name in REQUIRED_ENV_VARS:
        resolved = _resolve_setting(var_name, file_values)
        if not resolved:
            missing.append(var_name)
        else:
            values[var_name] = resolved

    if missing:
        missing_list = ", ".join(missing)
        raise DataSourceConfigError(
            f"Variáveis obrigatórias ausentes para conexão: {missing_list}."
        )

    raw_host = values["DATABRICKS_HOST"]
    if raw_host.startswith("http://"):
        raise DataSourceConfigError(
            "DATABRICKS_HOST deve usar HTTPS ou informar apenas o hostname."
        )

    server_hostname = raw_host.removeprefix("https://").rstrip("/")
    if not server_hostname or "/" in server_hostname or any(
        ch.isspace() for ch in server_hostname
    ):
        raise DataSourceConfigError(
            "DATABRICKS_HOST inválido; informe apenas o host ou URL https:// válida."
        )

    http_path = values["DATABRICKS_HTTP_PATH"]
    if not http_path.startswith("/"):
        raise DataSourceConfigError(
            "DATABRICKS_HTTP_PATH deve iniciar com '/'."
        )

    raw_timeout = _resolve_setting("DATABRICKS_SQL_TIMEOUT_SECONDS", file_values)
    timeout_seconds = _parse_timeout(raw_timeout or None)

    return DatabricksConnectionConfig(
        server_hostname=server_hostname,
        http_path=http_path,
        access_token=values["DATABRICKS_TOKEN"],
        timeout_seconds=timeout_seconds,
    )


def _classify_connector_error(exc: Exception) -> DataSourceError:
    """Map connector exceptions to sanitized domain errors without leaking details."""

    exc_type = type(exc).__name__.lower()
    exc_text = str(exc).lower()
    auth_markers = (
        "401",
        "403",
        "unauthorized",
        "forbidden",
        "authentication",
        "invalid access token",
        "invalid token",
        "permission",
    )

    if any(marker in exc_text or marker in exc_type for marker in auth_markers):
        return DataSourceAuthError(
            "Falha de autenticação ou permissão no Databricks SQL. "
            "Verifique token e privilégios SELECT na tabela Gold."
        )

    return DataSourceUnavailableError(
        "Não foi possível consultar a camada Gold no Databricks SQL no momento."
    )


def fetch_gold_table(
    config: DatabricksConnectionConfig,
) -> tuple[list[str], list[tuple[Any, ...]]]:
    """Execute a short-lived read-only query against the Gold fact table."""

    if not _is_driver_available():
        raise DataSourceUnavailableError(
            "Driver databricks-sql-connector não está disponível no ambiente."
        )

    from databricks import sql as databricks_sql

    query = build_gold_select_query()
    if not query.lstrip().upper().startswith("SELECT"):
        raise DataContractError("Operação não permitida: apenas leitura é suportada.")

    try:
        with databricks_sql.connect(
            server_hostname=config.server_hostname,
            http_path=config.http_path,
            access_token=config.access_token,
            _socket_timeout=config.timeout_seconds,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query)
                description = cursor.description or []
                columns = [col[0] for col in description]
                rows = [tuple(row) for row in cursor.fetchall()]
    except DataSourceError:
        raise
    except Exception as exc:
        logger.warning(
            "Databricks SQL read failed with category=%s",
            type(exc).__name__,
        )
        raise _classify_connector_error(exc) from None

    expected_set = set(GOLD_EXPECTED_COLUMNS)
    actual_set = set(columns)
    missing_columns = sorted(expected_set - actual_set)
    unexpected_columns = sorted(actual_set - expected_set)

    if missing_columns or unexpected_columns:
        raise DataContractError(
            "Contrato da tabela Gold divergente do esperado "
            f"(ausentes={len(missing_columns)}, inesperadas={len(unexpected_columns)})."
        )

    return columns, rows


def run_connectivity_spike(*, dry_run: bool = False) -> ConnectivitySpikeReport:
    """Run a sanitized read-only connectivity check against the Gold table."""

    driver_available = _is_driver_available()

    if dry_run:
        query = build_gold_select_query()
        is_select = query.lstrip().upper().startswith("SELECT")
        has_target = f"FROM {ALLOWED_GOLD_TABLE}" in query
        if not driver_available or not is_select or not has_target:
            return ConnectivitySpikeReport(
                status="FAILED",
                driver_available=driver_available,
                latency_ms=None,
                row_count=None,
                column_count=len(GOLD_EXPECTED_COLUMNS),
                contract_valid=False,
                min_year=None,
                max_year=None,
                latest_silver_version=None,
                latest_gold_loaded_at=None,
                error_category="DryRunValidationError",
                message="Validação local do cliente somente-leitura falhou.",
            )

        return ConnectivitySpikeReport(
            status="DRY_RUN_OK",
            driver_available=driver_available,
            latency_ms=None,
            row_count=None,
            column_count=len(GOLD_EXPECTED_COLUMNS),
            contract_valid=True,
            min_year=None,
            max_year=None,
            latest_silver_version=None,
            latest_gold_loaded_at=None,
            error_category=None,
            message=(
                "Validação local concluída sem leitura de .env e sem acesso de rede."
            ),
        )

    started_at = perf_counter()
    try:
        config = load_connection_config(load_env_file=True)
        columns, rows = fetch_gold_table(config)
    except DataSourceError as exc:
        elapsed_ms = round((perf_counter() - started_at) * 1000, 2)
        return ConnectivitySpikeReport(
            status="FAILED",
            driver_available=driver_available,
            latency_ms=elapsed_ms,
            row_count=None,
            column_count=None,
            contract_valid=False,
            min_year=None,
            max_year=None,
            latest_silver_version=None,
            latest_gold_loaded_at=None,
            error_category=type(exc).__name__,
            message=str(exc),
        )

    elapsed_ms = round((perf_counter() - started_at) * 1000, 2)
    col_index = {name: idx for idx, name in enumerate(columns)}

    years = [
        int(row[col_index["reference_year"]])
        for row in rows
        if row[col_index["reference_year"]] is not None
    ]
    silver_versions = [
        int(row[col_index["_silver_version"]])
        for row in rows
        if row[col_index["_silver_version"]] is not None
    ]
    loaded_timestamps = [
        row[col_index["_gold_loaded_at"]]
        for row in rows
        if row[col_index["_gold_loaded_at"]] is not None
    ]

    latest_loaded_str = (
        str(max(loaded_timestamps)) if loaded_timestamps else None
    )

    return ConnectivitySpikeReport(
        status="OK",
        driver_available=driver_available,
        latency_ms=elapsed_ms,
        row_count=len(rows),
        column_count=len(columns),
        contract_valid=True,
        min_year=min(years) if years else None,
        max_year=max(years) if years else None,
        latest_silver_version=max(silver_versions) if silver_versions else None,
        latest_gold_loaded_at=latest_loaded_str,
        error_category=None,
        message="Conexão somente-leitura com a camada Gold validada com sucesso.",
    )


def _format_report(report: ConnectivitySpikeReport) -> str:
    """Format a sanitized human-readable diagnostic summary."""

    lines = [
        "=" * 60,
        "AGRODATA INTELLIGENCE - DATABRICKS CONNECTIVITY SPIKE",
        "=" * 60,
        f"status               : {report.status}",
        f"target_table         : {ALLOWED_GOLD_TABLE}",
        f"driver_available     : {report.driver_available}",
        f"contract_valid       : {report.contract_valid}",
        f"column_count         : {report.column_count}",
        f"row_count            : {report.row_count}",
        f"latency_ms           : {report.latency_ms}",
        f"min_year             : {report.min_year}",
        f"max_year             : {report.max_year}",
        f"latest_silver_version: {report.latest_silver_version}",
        f"latest_gold_loaded_at: {report.latest_gold_loaded_at}",
        f"error_category       : {report.error_category}",
        f"message              : {report.message}",
        "=" * 60,
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for validating read-only Databricks connectivity."""

    parser = argparse.ArgumentParser(
        description="Spike somente-leitura para validar conexão com a tabela Gold."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Valida driver e contrato da consulta sem ler .env nem acessar a rede.",
    )
    args = parser.parse_args(argv)

    report = run_connectivity_spike(dry_run=args.dry_run)
    print(_format_report(report))
    return 0 if report.status in {"OK", "DRY_RUN_OK"} else 1


if __name__ == "__main__":
    sys.exit(main())
