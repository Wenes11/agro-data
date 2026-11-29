"""Brazilian (pt-BR) formatting helpers independent of OS locale."""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def _to_clean_float(value: float | int | Decimal | None) -> float | None:
    """Convert numeric values safely to finite float, returning None otherwise."""

    if value is None:
        return None

    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None

    if math.isnan(numeric) or math.isinf(numeric):
        return None

    return numeric


def _format_grouped_number(value: float, decimals: int) -> str:
    """Format a float with dot thousands separator and comma decimal separator."""

    rounded = round(value, decimals)
    if rounded == 0:
        rounded = 0.0

    formatted = f"{rounded:,.{decimals}f}"
    return formatted.replace(",", "_").replace(".", ",").replace("_", ".")


def format_currency_brl(
    value: float | int | Decimal | None,
    *,
    compact: bool = False,
    decimals: int = 2,
) -> str:
    """Format nominal BRL monetary values in pt-BR."""

    numeric = _to_clean_float(value)
    if numeric is None:
        return "—"

    sign = "-" if numeric < 0 else ""
    abs_val = abs(numeric)

    if compact:
        if abs_val >= 1_000_000_000:
            scaled = _format_grouped_number(abs_val / 1_000_000_000, decimals)
            return f"{sign}R$ {scaled} bi"
        if abs_val >= 1_000_000:
            scaled = _format_grouped_number(abs_val / 1_000_000, decimals)
            return f"{sign}R$ {scaled} mi"
        if abs_val >= 1_000:
            scaled = _format_grouped_number(abs_val / 1_000, decimals)
            return f"{sign}R$ {scaled} mil"

    formatted = _format_grouped_number(abs_val, decimals)
    return f"{sign}R$ {formatted}"


def format_tons(
    value: float | int | Decimal | None,
    *,
    compact: bool = False,
) -> str:
    """Format agricultural production mass in metric tons."""

    numeric = _to_clean_float(value)
    if numeric is None:
        return "—"

    sign = "-" if numeric < 0 else ""
    abs_val = abs(numeric)

    if compact:
        if abs_val >= 1_000_000:
            return f"{sign}{_format_grouped_number(abs_val / 1_000_000, 2)} mi t"
        if abs_val >= 1_000:
            return f"{sign}{_format_grouped_number(abs_val / 1_000, 1)} mil t"

    return f"{sign}{_format_grouped_number(abs_val, 0)} t"


def format_hectares(
    value: float | int | Decimal | None,
    *,
    compact: bool = False,
) -> str:
    """Format land area in hectares."""

    numeric = _to_clean_float(value)
    if numeric is None:
        return "—"

    sign = "-" if numeric < 0 else ""
    abs_val = abs(numeric)

    if compact:
        if abs_val >= 1_000_000:
            return f"{sign}{_format_grouped_number(abs_val / 1_000_000, 2)} mi ha"
        if abs_val >= 1_000:
            return f"{sign}{_format_grouped_number(abs_val / 1_000, 1)} mil ha"

    return f"{sign}{_format_grouped_number(abs_val, 0)} ha"


def format_yield_tons_ha(value: float | int | Decimal | None) -> str:
    """Format agricultural yield in tons per hectare."""

    numeric = _to_clean_float(value)
    if numeric is None:
        return "—"
    return f"{_format_grouped_number(numeric, 2)} t/ha"


def format_yield_kg_ha(value: float | int | Decimal | None) -> str:
    """Format agricultural yield in kilograms per hectare."""

    numeric = _to_clean_float(value)
    if numeric is None:
        return "—"
    return f"{_format_grouped_number(numeric, 0)} kg/ha"


def format_percent(
    value: float | int | Decimal | None,
    *,
    decimals: int = 2,
    signed: bool = False,
) -> str:
    """Format percentage in Brazilian notation with optional explicit sign."""

    numeric = _to_clean_float(value)
    if numeric is None:
        return "—"

    rounded = round(numeric, decimals)
    if rounded == 0:
        rounded = 0.0

    prefix = "+" if signed and rounded > 0 else ""
    return f"{prefix}{_format_grouped_number(rounded, decimals)}%"


def format_utc_timestamp(value: Any) -> str:
    """Format a datetime/Timestamp as readable UTC string."""

    if value is None:
        return "Indisponível"

    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()

    if not isinstance(value, datetime):
        return str(value)

    if value.tzinfo is None:
        utc_dt = value.replace(tzinfo=timezone.utc)
    else:
        utc_dt = value.astimezone(timezone.utc)

    return utc_dt.strftime("%d/%m/%Y %H:%M UTC")


def format_brasilia_timestamp(value: Any) -> str:
    """Format UTC timestamp in America/Sao_Paulo with explicit fallback label."""

    if value is None:
        return "Indisponível"

    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()

    if not isinstance(value, datetime):
        return str(value)

    utc_dt = (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )

    try:
        br_dt = utc_dt.astimezone(ZoneInfo("America/Sao_Paulo"))
        return br_dt.strftime("%d/%m/%Y %H:%M (Brasília)")
    except ZoneInfoNotFoundError:
        fixed_brt = timezone(timedelta(hours=-3))
        return utc_dt.astimezone(fixed_brt).strftime("%d/%m/%Y %H:%M (UTC-03:00 fixo)")
