"""Cached read-only data repository for the Gold agricultural production table."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd
import streamlit as st

from dashboard.config import (
    DEFAULT_TERRITORY_NAME,
    FLOAT_COLUMNS,
    GOLD_GRAIN_COLUMNS,
    INT_COLUMNS,
    TIMESTAMP_COLUMNS,
    get_cache_ttl_seconds,
)
from dashboard.services.databricks_client import (
    ALLOWED_GOLD_TABLE,
    GOLD_EXPECTED_COLUMNS,
    DataContractError,
    fetch_gold_table,
    load_connection_config,
)
from dashboard.services.metrics import sort_crop_names


@dataclass(frozen=True)
class DatasetMetadata:
    """Real execution and lineage metadata distinguishing data vs UI load time."""

    table_name: str
    row_count: int
    column_count: int
    territory_name: str
    min_year: int
    max_year: int
    available_crops: tuple[str, ...]
    latest_silver_version: int | None
    latest_gold_loaded_at: pd.Timestamp | None
    fetched_at_utc: pd.Timestamp
    source_table: str | None
    cache_ttl_seconds: int


def normalize_gold_dataframe(
    columns: list[str],
    rows: list[tuple[Any, ...]],
) -> pd.DataFrame:
    """Validate Gold schema/grain contract and coerce Decimal/timestamp types."""

    expected_set = set(GOLD_EXPECTED_COLUMNS)
    actual_set = set(columns)
    missing = sorted(expected_set - actual_set)
    if missing:
        raise DataContractError(
            f"Contrato Gold incompleto: {len(missing)} coluna(s) ausente(s)."
        )

    df = pd.DataFrame.from_records(rows, columns=columns)
    ordered_df = df.loc[:, list(GOLD_EXPECTED_COLUMNS)].copy()

    for column in FLOAT_COLUMNS:
        ordered_df[column] = pd.to_numeric(
            ordered_df[column],
            errors="raise",
        ).astype("float64")

    for column in INT_COLUMNS:
        ordered_df[column] = pd.to_numeric(
            ordered_df[column],
            errors="raise",
        ).astype("int64")

    for column in TIMESTAMP_COLUMNS:
        ordered_df[column] = pd.to_datetime(
            ordered_df[column],
            utc=True,
            errors="raise",
        )

    grain_df = ordered_df.loc[:, list(GOLD_GRAIN_COLUMNS)]
    if grain_df.isna().any().any() or grain_df.duplicated().any():
        raise DataContractError(
            "Violação de granularidade na Gold: chaves de grão nulas ou duplicadas."
        )

    return ordered_df.sort_values(
        ["reference_year", "product_code"]
    ).reset_index(drop=True)


def extract_dataset_metadata(
    df: pd.DataFrame,
    *,
    cache_ttl_seconds: int,
    fetched_at_utc: pd.Timestamp | None = None,
) -> DatasetMetadata:
    """Extract lineage and coverage metadata directly from Gold records."""

    if df.empty:
        raise DataContractError(
            "A tabela Gold retornou vazia; não há registros disponíveis para análise."
        )

    territories = [str(v) for v in df["territory_name"].dropna().unique()]
    territory_name = territories[0] if territories else DEFAULT_TERRITORY_NAME

    source_tables = [str(v) for v in df["_source_table"].dropna().unique()]
    source_table = source_tables[0] if source_tables else None

    silver_series = df["_silver_version"].dropna()
    latest_silver = int(silver_series.max()) if not silver_series.empty else None

    loaded_series = df["_gold_loaded_at"].dropna()
    latest_loaded = loaded_series.max() if not loaded_series.empty else None

    crops = sort_crop_names([str(v) for v in df["product_name"].dropna().unique()])
    resolved_fetch_time = (
        fetched_at_utc
        if fetched_at_utc is not None
        else pd.Timestamp.now(tz="UTC")
    )

    return DatasetMetadata(
        table_name=ALLOWED_GOLD_TABLE,
        row_count=len(df),
        column_count=len(df.columns),
        territory_name=territory_name,
        min_year=int(df["reference_year"].min()),
        max_year=int(df["reference_year"].max()),
        available_crops=crops,
        latest_silver_version=latest_silver,
        latest_gold_loaded_at=latest_loaded,
        fetched_at_utc=resolved_fetch_time,
        source_table=source_table,
        cache_ttl_seconds=cache_ttl_seconds,
    )


@st.cache_data(ttl=get_cache_ttl_seconds(), show_spinner=False)
def _fetch_cached_gold_dataframe() -> tuple[pd.DataFrame, pd.Timestamp]:
    """Fetch and normalize Gold data in memory once per cache TTL window."""

    config = load_connection_config(load_env_file=True)
    columns, rows = fetch_gold_table(config)
    normalized_df = normalize_gold_dataframe(columns, rows)
    fetched_at_utc = pd.Timestamp.now(tz="UTC")
    return normalized_df, fetched_at_utc


def load_gold_dataset() -> tuple[pd.DataFrame, DatasetMetadata]:
    """Return a defensive copy of Gold data and extracted lineage metadata."""

    cached_df, fetched_at_utc = _fetch_cached_gold_dataframe()
    df = cached_df.copy()
    metadata = extract_dataset_metadata(
        df,
        cache_ttl_seconds=get_cache_ttl_seconds(),
        fetched_at_utc=fetched_at_utc,
    )
    return df, metadata


def clear_gold_cache() -> None:
    """Invalidate the cached Gold query so the next load refreshes from source."""

    _fetch_cached_gold_dataframe.clear()
