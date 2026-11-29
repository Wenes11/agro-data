"""Central configuration, design tokens, and Gold data contract constants."""

from __future__ import annotations

import os
from dataclasses import dataclass

APP_TITLE = "AgroData Intelligence"
OFFICIAL_SOURCE_LABEL = "IBGE · PAM (Tabela 5457)"
DEFAULT_TERRITORY_NAME = "Goiás"
DEFAULT_CACHE_TTL_SECONDS = 300


@dataclass(frozen=True)
class ThemePalette:
    """Editorial agribusiness color tokens with verified WCAG contrast."""

    background: str = "#101713"
    surface: str = "#1B2520"
    surface_elevated: str = "#212D27"
    primary: str = "#57966D"
    accent: str = "#C9A45C"
    text: str = "#EDEFE9"
    muted: str = "#A1ADA4"
    border: str = "#354039"
    error: str = "#D78B80"
    grid: str = "rgba(161, 173, 164, 0.14)"


COLORS = ThemePalette()

SOYBEAN_CODE = "40124"
CORN_CODE = "40122"

CROP_COLOR_BY_NAME: dict[str, str] = {
    "Soja (em grão)": COLORS.primary,
    "Milho (em grão)": COLORS.accent,
}

CROP_SHORT_NAME: dict[str, str] = {
    "Soja (em grão)": "Soja",
    "Milho (em grão)": "Milho",
}

CROP_MARKER_BY_NAME: dict[str, str] = {
    "Soja (em grão)": "circle",
    "Milho (em grão)": "diamond",
}

CROP_SORT_ORDER: dict[str, int] = {
    "Soja (em grão)": 0,
    "Milho (em grão)": 1,
}

FLOAT_COLUMNS: tuple[str, ...] = (
    "production_quantity_tons",
    "average_yield_kg_ha",
    "production_value_brl",
    "harvested_area_ha",
    "planted_area_ha",
    "production_value_per_ton_brl",
    "production_value_per_hectare_brl",
    "yield_tons_per_hectare",
    "harvested_area_pct",
    "unharvested_area_ha",
    "production_quantity_yoy_pct",
    "production_value_yoy_pct",
    "yield_yoy_pct",
    "planted_area_yoy_pct",
    "harvested_area_yoy_pct",
    "production_value_per_ton_yoy_pct",
)

INT_COLUMNS: tuple[str, ...] = (
    "reference_year",
    "_silver_version",
)

TIMESTAMP_COLUMNS: tuple[str, ...] = ("_gold_loaded_at",)

GOLD_GRAIN_COLUMNS: tuple[str, ...] = (
    "territorial_level_code",
    "territory_code",
    "reference_year",
    "product_code",
)

ROADMAP_MODULES: tuple[tuple[str, str, str], ...] = (
    (
        "Mercado agrícola",
        "CONAB e séries históricas de preços",
        "Acompanhamento de cotações regionais e dinâmica de comercialização.",
    ),
    (
        "Rentabilidade",
        "Bases futuras de custos e preços",
        "Estimativa de margem operacional e retorno por hectare.",
    ),
    (
        "Solo",
        "SoilGrids",
        "Indicadores físico-químicos e aptidão produtiva regional.",
    ),
    (
        "Clima",
        "Open-Meteo",
        "Séries de chuva, temperatura e risco climático por safra.",
    ),
)


def get_cache_ttl_seconds() -> int:
    """Resolve configurable cache TTL from non-sensitive env var."""

    raw = os.getenv("DASHBOARD_CACHE_TTL_SECONDS", "").strip()
    if not raw:
        return DEFAULT_CACHE_TTL_SECONDS

    try:
        ttl = int(raw)
    except ValueError:
        return DEFAULT_CACHE_TTL_SECONDS

    return ttl if ttl > 0 else DEFAULT_CACHE_TTL_SECONDS
