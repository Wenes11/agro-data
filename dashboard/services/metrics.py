"""Pure analytical metrics, filtering, weighted aggregations, and insights."""

from __future__ import annotations

import re
from dataclasses import dataclass

import pandas as pd

from dashboard.config import (
    COLORS,
    CROP_COLOR_BY_NAME,
    CROP_SHORT_NAME,
    CROP_SORT_ORDER,
    GOLD_GRAIN_COLUMNS,
)
from dashboard.services.databricks_client import GOLD_EXPECTED_COLUMNS
from dashboard.services.formatters import (
    format_currency_brl,
    format_hectares,
    format_percent,
    format_tons,
    format_yield_kg_ha,
    format_yield_tons_ha,
)


@dataclass(frozen=True)
class FilterState:
    """Synchronized dashboard filter state."""

    reference_year: int | None
    selected_crops: tuple[str, ...]
    year_range: tuple[int, int]


@dataclass(frozen=True)
class CropYieldItem:
    """Weighted productivity for a single agricultural product."""

    product_name: str
    short_name: str
    yield_tons_per_hectare: float | None
    average_yield_kg_ha: float | None
    yield_yoy_pct: float | None


@dataclass(frozen=True)
class KpiSummary:
    """Validated analytical KPI summary consistent with the Gold layer."""

    production_value_brl: float | None
    production_value_yoy_pct: float | None
    production_quantity_tons: float | None
    production_quantity_yoy_pct: float | None
    planted_area_ha: float | None
    planted_area_yoy_pct: float | None
    harvested_area_ha: float | None
    harvested_area_yoy_pct: float | None
    harvested_area_pct: float | None
    unharvested_area_ha: float | None
    production_value_per_ton_brl: float | None
    production_value_per_hectare_brl: float | None
    single_crop_yield_t_ha: float | None
    single_crop_yield_kg_ha: float | None
    single_crop_yield_yoy_pct: float | None
    crop_yields: tuple[CropYieldItem, ...]
    yoy_reference_label: str | None


@dataclass(frozen=True)
class AnalyticalInsight:
    """Deterministic factual insight derived strictly from filtered Gold records."""

    category: str
    title: str
    body: str
    accent_color: str


def _safe_divide(
    numerator: float | None,
    denominator: float | None,
) -> float | None:
    """Divide safely returning None when inputs are missing or denominator is zero."""

    if numerator is None or denominator is None or denominator == 0:
        return None
    return numerator / denominator


def _optional_float(value: object) -> float | None:
    """Convert scalar value to float if finite and non-null."""

    if value is None or pd.isna(value):
        return None
    return float(value)


def _sum_strict(series: pd.Series) -> float | None:
    """Sum numeric series without coercing missing values into zero."""

    if series.empty or series.isna().any():
        return None
    return float(series.sum())


def validate_gold_granularity(df: pd.DataFrame) -> None:
    """Validate Gold grain columns exist, are non-null, and have unique keys."""

    missing_cols = [col for col in GOLD_GRAIN_COLUMNS if col not in df.columns]
    if missing_cols:
        raise ValueError(
            "Granularidade inválida na camada Gold: colunas de grão ausentes."
        )

    if df.empty:
        return

    grain_df = df.loc[:, list(GOLD_GRAIN_COLUMNS)]
    if grain_df.isna().any().any() or grain_df.duplicated().any():
        raise ValueError(
            "Granularidade inválida na camada Gold: chaves nulas ou duplicadas."
        )


def sort_crop_names(crops: list[str] | tuple[str, ...]) -> tuple[str, ...]:
    """Sort product names deterministically placing Soy then Corn."""

    unique = list(dict.fromkeys(crops))
    return tuple(sorted(unique, key=lambda name: (CROP_SORT_ORDER.get(name, 99), name)))


def get_default_filter_state(df: pd.DataFrame) -> FilterState:
    """Build default filter state from available Gold records."""

    years = sorted(int(y) for y in df["reference_year"].dropna().unique())
    crops = sort_crop_names(
        [str(c) for c in df["product_name"].dropna().unique()]
    )
    min_year = years[0]
    max_year = years[-1]
    return FilterState(
        reference_year=max_year,
        selected_crops=crops,
        year_range=(min_year, max_year),
    )


def apply_historical_filters(
    df: pd.DataFrame,
    filters: FilterState,
) -> pd.DataFrame:
    """Filter Gold DataFrame by selected crops and inclusive year range."""

    if not filters.selected_crops:
        return df.iloc[0:0].copy()

    min_year, max_year = filters.year_range
    mask = (
        df["product_name"].isin(filters.selected_crops)
        & (df["reference_year"] >= min_year)
        & (df["reference_year"] <= max_year)
    )
    return df.loc[mask].sort_values(["reference_year", "product_code"]).copy()


def apply_focus_filters(
    df: pd.DataFrame,
    filters: FilterState,
) -> pd.DataFrame:
    """Filter Gold DataFrame for the active KPI focus (year or historical range)."""

    historical_df = apply_historical_filters(df, filters)
    if historical_df.empty or filters.reference_year is None:
        return historical_df

    return historical_df.loc[
        historical_df["reference_year"] == filters.reference_year
    ].copy()


def _compute_crop_yield_items(focus_df: pd.DataFrame) -> tuple[CropYieldItem, ...]:
    """Compute weighted productivity per crop without blending across crops."""

    items: list[CropYieldItem] = []
    present_crops = sort_crop_names(
        [str(c) for c in focus_df["product_name"].dropna().unique()]
    )

    for crop_name in present_crops:
        crop_df = focus_df.loc[focus_df["product_name"] == crop_name]
        if len(crop_df) == 1:
            row = crop_df.iloc[0]
            yield_t_ha = _optional_float(row["yield_tons_per_hectare"])
            yield_kg_ha = _optional_float(row["average_yield_kg_ha"])
            yield_yoy = _optional_float(row["yield_yoy_pct"])
        else:
            total_tons = _sum_strict(crop_df["production_quantity_tons"])
            total_harvested = _sum_strict(crop_df["harvested_area_ha"])
            yield_t_ha = _safe_divide(total_tons, total_harvested)
            yield_kg_ha = yield_t_ha * 1000.0 if yield_t_ha is not None else None
            yield_yoy = None

        items.append(
            CropYieldItem(
                product_name=crop_name,
                short_name=CROP_SHORT_NAME.get(crop_name, crop_name),
                yield_tons_per_hectare=yield_t_ha,
                average_yield_kg_ha=yield_kg_ha,
                yield_yoy_pct=yield_yoy,
            )
        )

    return tuple(items)


def _compute_consolidated_yoy(
    full_df: pd.DataFrame,
    selected_crops: tuple[str, ...],
    year: int,
    metric_col: str,
    current_total: float | None,
) -> float | None:
    """Compute YoY percentage from consecutive-year totals for identical crops."""

    if current_total is None:
        return None

    prev_year = year - 1
    prev_df = full_df.loc[
        (full_df["reference_year"] == prev_year)
        & (full_df["product_name"].isin(selected_crops))
    ]
    if set(prev_df["product_name"].dropna().unique()) != set(selected_crops):
        return None

    prev_total = _sum_strict(prev_df[metric_col])
    if prev_total is None or prev_total == 0:
        return None
    return ((current_total - prev_total) / prev_total) * 100.0


def compute_kpi_summary(full_df: pd.DataFrame, filters: FilterState) -> KpiSummary:
    """Compute KPI summary prioritizing pre-calculated Gold metrics and weights."""

    validate_gold_granularity(full_df)
    focus_df = apply_focus_filters(full_df, filters)
    if focus_df.empty:
        return KpiSummary(
            production_value_brl=None,
            production_value_yoy_pct=None,
            production_quantity_tons=None,
            production_quantity_yoy_pct=None,
            planted_area_ha=None,
            planted_area_yoy_pct=None,
            harvested_area_ha=None,
            harvested_area_yoy_pct=None,
            harvested_area_pct=None,
            unharvested_area_ha=None,
            production_value_per_ton_brl=None,
            production_value_per_hectare_brl=None,
            single_crop_yield_t_ha=None,
            single_crop_yield_kg_ha=None,
            single_crop_yield_yoy_pct=None,
            crop_yields=(),
            yoy_reference_label=None,
        )

    crop_yields = _compute_crop_yield_items(focus_df)

    # Single Gold record: consume pre-calculated Gold KPIs and YoY directly.
    if len(focus_df) == 1:
        row = focus_df.iloc[0]
        year_val = int(row["reference_year"])
        val_yoy = _optional_float(row["production_value_yoy_pct"])
        qty_yoy = _optional_float(row["production_quantity_yoy_pct"])
        planted_yoy = _optional_float(row["planted_area_yoy_pct"])
        harvested_yoy = _optional_float(row["harvested_area_yoy_pct"])
        yield_yoy = _optional_float(row["yield_yoy_pct"])
        has_any_yoy = any(
            x is not None
            for x in (val_yoy, qty_yoy, planted_yoy, harvested_yoy, yield_yoy)
        )
        return KpiSummary(
            production_value_brl=_optional_float(row["production_value_brl"]),
            production_value_yoy_pct=val_yoy,
            production_quantity_tons=_optional_float(row["production_quantity_tons"]),
            production_quantity_yoy_pct=qty_yoy,
            planted_area_ha=_optional_float(row["planted_area_ha"]),
            planted_area_yoy_pct=planted_yoy,
            harvested_area_ha=_optional_float(row["harvested_area_ha"]),
            harvested_area_yoy_pct=harvested_yoy,
            harvested_area_pct=_optional_float(row["harvested_area_pct"]),
            unharvested_area_ha=_optional_float(row["unharvested_area_ha"]),
            production_value_per_ton_brl=_optional_float(
                row["production_value_per_ton_brl"]
            ),
            production_value_per_hectare_brl=_optional_float(
                row["production_value_per_hectare_brl"]
            ),
            single_crop_yield_t_ha=_optional_float(row["yield_tons_per_hectare"]),
            single_crop_yield_kg_ha=_optional_float(row["average_yield_kg_ha"]),
            single_crop_yield_yoy_pct=yield_yoy,
            crop_yields=crop_yields,
            yoy_reference_label=f"vs. {year_val - 1}" if has_any_yoy else None,
        )

    total_value = _sum_strict(focus_df["production_value_brl"])
    total_qty = _sum_strict(focus_df["production_quantity_tons"])
    total_planted = _sum_strict(focus_df["planted_area_ha"])
    total_harvested = _sum_strict(focus_df["harvested_area_ha"])
    total_unharvested = _sum_strict(focus_df["unharvested_area_ha"])

    harvested_ratio = _safe_divide(total_harvested, total_planted)
    harvested_pct = harvested_ratio * 100.0 if harvested_ratio is not None else None
    value_per_ton = _safe_divide(total_value, total_qty)
    value_per_ha = _safe_divide(total_value, total_harvested)

    # Single crop across multiple years -> weighted yield; multi-crop -> keep None.
    if len(crop_yields) == 1:
        single_t_ha = crop_yields[0].yield_tons_per_hectare
        single_kg_ha = crop_yields[0].average_yield_kg_ha
    else:
        single_t_ha = None
        single_kg_ha = None

    val_yoy = qty_yoy = planted_yoy = harvested_yoy = None
    yoy_label = None
    if filters.reference_year is not None:
        year = filters.reference_year
        val_yoy = _compute_consolidated_yoy(
            full_df, filters.selected_crops, year, "production_value_brl", total_value
        )
        qty_yoy = _compute_consolidated_yoy(
            full_df,
            filters.selected_crops,
            year,
            "production_quantity_tons",
            total_qty,
        )
        planted_yoy = _compute_consolidated_yoy(
            full_df, filters.selected_crops, year, "planted_area_ha", total_planted
        )
        harvested_yoy = _compute_consolidated_yoy(
            full_df, filters.selected_crops, year, "harvested_area_ha", total_harvested
        )
        if any(x is not None for x in (val_yoy, qty_yoy, planted_yoy, harvested_yoy)):
            yoy_label = f"vs. {year - 1}"

    return KpiSummary(
        production_value_brl=total_value,
        production_value_yoy_pct=val_yoy,
        production_quantity_tons=total_qty,
        production_quantity_yoy_pct=qty_yoy,
        planted_area_ha=total_planted,
        planted_area_yoy_pct=planted_yoy,
        harvested_area_ha=total_harvested,
        harvested_area_yoy_pct=harvested_yoy,
        harvested_area_pct=harvested_pct,
        unharvested_area_ha=total_unharvested,
        production_value_per_ton_brl=value_per_ton,
        production_value_per_hectare_brl=value_per_ha,
        single_crop_yield_t_ha=single_t_ha,
        single_crop_yield_kg_ha=single_kg_ha,
        single_crop_yield_yoy_pct=None,
        crop_yields=crop_yields,
        yoy_reference_label=yoy_label,
    )


def compute_crop_share(
    focus_df: pd.DataFrame,
    metric_column: str,
) -> pd.DataFrame:
    """Compute share breakdown by crop for the active focus selection."""

    validate_gold_granularity(focus_df)
    if focus_df.empty:
        return pd.DataFrame(
            columns=["product_name", "short_name", "value", "share_pct", "color"]
        )

    grouped = (
        focus_df.groupby("product_name", as_index=False)[metric_column]
        .sum(min_count=1)
        .rename(columns={metric_column: "value"})
        .dropna(subset=["value"])
    )
    if grouped.empty:
        return pd.DataFrame(
            columns=["product_name", "short_name", "value", "share_pct", "color"]
        )

    total = float(grouped["value"].sum())
    grouped["share_pct"] = (
        (grouped["value"] / total) * 100.0 if total > 0 else float("nan")
    )
    grouped["short_name"] = grouped["product_name"].map(
        lambda name: CROP_SHORT_NAME.get(name, name)
    )
    grouped["color"] = grouped["product_name"].map(
        lambda name: CROP_COLOR_BY_NAME.get(name, COLORS.muted)
    )
    return grouped.sort_values("value", ascending=False).reset_index(drop=True)


def generate_real_insights(
    full_df: pd.DataFrame,
    filters: FilterState,
) -> list[AnalyticalInsight]:
    """Generate factual, deterministic insights from real filtered Gold data."""

    validate_gold_granularity(full_df)
    historical_df = apply_historical_filters(full_df, filters)
    focus_df = apply_focus_filters(full_df, filters)
    if historical_df.empty or focus_df.empty:
        return []

    insights: list[AnalyticalInsight] = []
    period_label = (
        f"em {filters.reference_year}"
        if filters.reference_year is not None
        else f"no acumulado {filters.year_range[0]}–{filters.year_range[1]}"
    )

    # Insight 1: Crop share or representativeness in Goiás total
    share_val = compute_crop_share(focus_df, "production_value_brl")
    share_qty = compute_crop_share(focus_df, "production_quantity_tons")
    if len(share_val) >= 2:
        leader_val = share_val.iloc[0]
        qty_map = dict(zip(share_qty["product_name"], share_qty["share_pct"]))
        leader_qty_pct = qty_map.get(leader_val["product_name"])
        leader_val_fmt = format_currency_brl(leader_val["value"], compact=True)
        leader_title = (
            f"{leader_val['short_name']} concentra o maior VBP {period_label}"
        )
        insights.append(
            AnalyticalInsight(
                category="Participação no estado",
                title=leader_title,
                body=(
                    f"A cultura representou {format_percent(leader_val['share_pct'])} "
                    f"do valor bruto da produção ({leader_val_fmt}) e "
                    f"{format_percent(leader_qty_pct)} do volume colhido no recorte."
                ),
                accent_color=str(leader_val["color"]),
            )
        )
    elif len(share_val) == 1:
        crop_name = filters.selected_crops[0]
        short_name = CROP_SHORT_NAME.get(crop_name, crop_name)
        all_crops_focus = full_df.copy()
        if filters.reference_year is not None:
            all_crops_focus = all_crops_focus.loc[
                all_crops_focus["reference_year"] == filters.reference_year
            ]
        else:
            min_y, max_y = filters.year_range
            all_crops_focus = all_crops_focus.loc[
                (all_crops_focus["reference_year"] >= min_y)
                & (all_crops_focus["reference_year"] <= max_y)
            ]
        total_state_val = _sum_strict(all_crops_focus["production_value_brl"])
        crop_val = _sum_strict(focus_df["production_value_brl"])
        crop_ratio = _safe_divide(crop_val, total_state_val)
        crop_share_pct = crop_ratio * 100.0 if crop_ratio is not None else None
        insights.append(
            AnalyticalInsight(
                category="Participação no estado",
                title=f"Peso da {short_name.lower()} no recorte {period_label}",
                body=(
                    f"O valor bruto nominal somou "
                    f"{format_currency_brl(crop_val, compact=True)}, equivalente a "
                    f"{format_percent(crop_share_pct)} do conjunto soja e milho "
                    "em Goiás."
                ),
                accent_color=CROP_COLOR_BY_NAME.get(crop_name, COLORS.primary),
            )
        )

    # Insight 2: Historical trajectory across selected year_range
    yearly = (
        historical_df.groupby("reference_year", as_index=False)[
            ["production_quantity_tons", "production_value_brl"]
        ]
        .sum(min_count=1)
        .sort_values("reference_year")
    )
    if len(yearly) >= 2:
        first_row = yearly.iloc[0]
        last_row = yearly.iloc[-1]
        valid_vbp = yearly.dropna(subset=["production_value_brl"])
        qty_delta = _safe_divide(
            _optional_float(last_row["production_quantity_tons"])
            - _optional_float(first_row["production_quantity_tons"])
            if not pd.isna(last_row["production_quantity_tons"])
            and not pd.isna(first_row["production_quantity_tons"])
            else None,
            _optional_float(first_row["production_quantity_tons"]),
        )
        qty_delta_pct = qty_delta * 100.0 if qty_delta is not None else None
        qty_delta_fmt = format_percent(qty_delta_pct, signed=True)
        if not valid_vbp.empty:
            peak_val_row = valid_vbp.loc[
                valid_vbp["production_value_brl"].idxmax()
            ]
            peak_vbp_fmt = format_currency_brl(
                peak_val_row["production_value_brl"], compact=True
            )
            peak_text = (
                f"com maior valor nominal registrado em "
                f"{int(peak_val_row['reference_year'])} ({peak_vbp_fmt})."
            )
        else:
            peak_text = "sem pico de valor nominal disponível."
        insights.append(
            AnalyticalInsight(
                category="Série histórica",
                title=(
                    f"Comportamento entre {int(first_row['reference_year'])} e "
                    f"{int(last_row['reference_year'])}"
                ),
                body=(
                    f"Na comparação entre os extremos do período, o volume físico "
                    f"teve variação de {qty_delta_fmt}, {peak_text}"
                ),
                accent_color=COLORS.accent,
            )
        )
    elif len(yearly) == 1:
        only_row = yearly.iloc[0]
        only_tons_fmt = format_tons(
            _optional_float(only_row["production_quantity_tons"]), compact=True
        )
        only_vbp_fmt = format_currency_brl(
            _optional_float(only_row["production_value_brl"]), compact=True
        )
        insights.append(
            AnalyticalInsight(
                category="Safra selecionada",
                title=f"Resultados de {int(only_row['reference_year'])}",
                body=(
                    f"A colheita somou {only_tons_fmt}, com valor bruto nominal "
                    f"de {only_vbp_fmt}."
                ),
                accent_color=COLORS.accent,
            )
        )

    # Insight 3: Harvest efficiency & weighted productivity/unit value
    summary = compute_kpi_summary(full_df, filters)
    if len(summary.crop_yields) >= 2:
        yield_text = " e ".join(
            f"{item.short_name}: {format_yield_tons_ha(item.yield_tons_per_hectare)}"
            for item in summary.crop_yields
        )
    elif summary.crop_yields:
        item = summary.crop_yields[0]
        yield_text = (
            f"{item.short_name}: {format_yield_tons_ha(item.yield_tons_per_hectare)}"
        )
    else:
        yield_text = "—"

    harvest_pct_fmt = format_percent(summary.harvested_area_pct)
    vbp_ton_fmt = format_currency_brl(summary.production_value_per_ton_brl)
    insights.append(
        AnalyticalInsight(
            category="Rendimento e colheita",
            title=f"Área colhida de {harvest_pct_fmt} sobre o plantio",
            body=(
                f"Ficaram {format_hectares(summary.unharvested_area_ha)} sem "
                f"colheita {period_label}. A produtividade ponderada foi de "
                f"{yield_text}, com média nominal de {vbp_ton_fmt}/t."
            ),
            accent_color=COLORS.primary,
        )
    )

    return insights


def compute_economic_ranking(focus_df: pd.DataFrame) -> pd.DataFrame:
    """Rank crops by nominal production value with weighted unit indicators."""

    validate_gold_granularity(focus_df)
    columns = [
        "rank",
        "product_name",
        "short_name",
        "color",
        "production_value_brl",
        "share_pct",
        "production_value_per_ton_brl",
        "production_value_per_hectare_brl",
        "production_quantity_tons",
        "harvested_area_ha",
    ]
    if focus_df.empty:
        return pd.DataFrame(columns=columns)

    records: list[dict[str, object]] = []
    present_crops = sort_crop_names(
        [str(c) for c in focus_df["product_name"].dropna().unique()]
    )

    for crop_name in present_crops:
        crop_df = focus_df.loc[focus_df["product_name"] == crop_name]
        vbp = _sum_strict(crop_df["production_value_brl"])
        tons = _sum_strict(crop_df["production_quantity_tons"])
        harvested = _sum_strict(crop_df["harvested_area_ha"])

        if len(crop_df) == 1:
            row = crop_df.iloc[0]
            vbp_ton = _optional_float(row["production_value_per_ton_brl"])
            vbp_ha = _optional_float(row["production_value_per_hectare_brl"])
        else:
            vbp_ton = _safe_divide(vbp, tons)
            vbp_ha = _safe_divide(vbp, harvested)

        records.append(
            {
                "product_name": crop_name,
                "short_name": CROP_SHORT_NAME.get(crop_name, crop_name),
                "color": CROP_COLOR_BY_NAME.get(crop_name, COLORS.muted),
                "production_value_brl": vbp,
                "production_value_per_ton_brl": vbp_ton,
                "production_value_per_hectare_brl": vbp_ha,
                "production_quantity_tons": tons,
                "harvested_area_ha": harvested,
            }
        )

    ranking_df = pd.DataFrame(records)
    valid_vbp = ranking_df["production_value_brl"].dropna()
    total_vbp = float(valid_vbp.sum()) if not valid_vbp.empty else None

    ranking_df["share_pct"] = ranking_df["production_value_brl"].map(
        lambda val: (
            (float(val) / total_vbp) * 100.0
            if val is not None
            and not pd.isna(val)
            and total_vbp is not None
            and total_vbp > 0
            else float("nan")
        )
    )
    ranking_df = ranking_df.sort_values(
        "production_value_brl",
        ascending=False,
        na_position="last",
    ).reset_index(drop=True)
    ranking_df["rank"] = range(1, len(ranking_df) + 1)
    return ranking_df.loc[:, columns]


def compute_physical_vs_value_growth(
    full_df: pd.DataFrame,
    filters: FilterState,
) -> pd.DataFrame:
    """Compute annual YoY growth for physical production and nominal VBP."""

    validate_gold_granularity(full_df)
    historical_df = apply_historical_filters(full_df, filters)
    columns = [
        "reference_year",
        "production_quantity_yoy_pct",
        "production_value_yoy_pct",
    ]
    if historical_df.empty:
        return pd.DataFrame(columns=columns)

    years = sorted(int(y) for y in historical_df["reference_year"].unique())
    rows: list[dict[str, object]] = []

    for year in years:
        year_df = historical_df.loc[historical_df["reference_year"] == year]
        if len(filters.selected_crops) == 1 and len(year_df) == 1:
            row = year_df.iloc[0]
            qty_yoy = _optional_float(row["production_quantity_yoy_pct"])
            val_yoy = _optional_float(row["production_value_yoy_pct"])
        else:
            current_qty = _sum_strict(year_df["production_quantity_tons"])
            current_val = _sum_strict(year_df["production_value_brl"])
            qty_yoy = _compute_consolidated_yoy(
                full_df,
                filters.selected_crops,
                year,
                "production_quantity_tons",
                current_qty,
            )
            val_yoy = _compute_consolidated_yoy(
                full_df,
                filters.selected_crops,
                year,
                "production_value_brl",
                current_val,
            )

        rows.append(
            {
                "reference_year": year,
                "production_quantity_yoy_pct": qty_yoy,
                "production_value_yoy_pct": val_yoy,
            }
        )

    return pd.DataFrame(rows, columns=columns)


def generate_production_insights(
    full_df: pd.DataFrame,
    filters: FilterState,
) -> list[AnalyticalInsight]:
    """Generate deterministic agricultural production insights from Gold."""

    validate_gold_granularity(full_df)
    historical_df = apply_historical_filters(full_df, filters)
    focus_df = apply_focus_filters(full_df, filters)
    if historical_df.empty or focus_df.empty:
        return []

    summary = compute_kpi_summary(full_df, filters)
    period_label = (
        f"em {filters.reference_year}"
        if filters.reference_year is not None
        else f"no acumulado {filters.year_range[0]}–{filters.year_range[1]}"
    )

    yearly = (
        historical_df.groupby("reference_year", as_index=False)[
            ["production_quantity_tons", "unharvested_area_ha"]
        ]
        .sum(min_count=1)
        .sort_values("reference_year")
    )

    # Insight 1: Physical production volume and peak year
    qty_fmt = format_tons(summary.production_quantity_tons, compact=True)
    valid_qty = yearly.dropna(subset=["production_quantity_tons"])
    if len(valid_qty) >= 2:
        first_qty = _optional_float(valid_qty.iloc[0]["production_quantity_tons"])
        last_qty = _optional_float(valid_qty.iloc[-1]["production_quantity_tons"])
        delta_ratio = _safe_divide(
            last_qty - first_qty
            if first_qty is not None and last_qty is not None
            else None,
            first_qty,
        )
        delta_pct = delta_ratio * 100.0 if delta_ratio is not None else None
        peak_row = valid_qty.loc[valid_qty["production_quantity_tons"].idxmax()]
        peak_fmt = format_tons(
            _optional_float(peak_row["production_quantity_tons"]), compact=True
        )
        traj_text = (
            f"De {filters.year_range[0]} a {filters.year_range[1]}, o volume "
            f"colhido variou {format_percent(delta_pct, signed=True)}, atingindo "
            f"o maior patamar em {int(peak_row['reference_year'])} ({peak_fmt})."
        )
    else:
        traj_text = (
            f"Registro referente à safra de "
            f"{int(valid_qty.iloc[0]['reference_year'])}."
            if not valid_qty.empty
            else ""
        )

    insight_volume = AnalyticalInsight(
        category="Volume colhido",
        title=f"Safra de {qty_fmt} {period_label}",
        body=traj_text.strip(),
        accent_color=COLORS.primary,
    )

    # Insight 2: Harvested vs unharvested area
    valid_unharv = yearly.dropna(subset=["unharvested_area_ha"])
    if not valid_unharv.empty:
        max_unharv_row = valid_unharv.loc[
            valid_unharv["unharvested_area_ha"].idxmax()
        ]
        max_unharv_yr = int(max_unharv_row["reference_year"])
        max_unharv_val = format_hectares(
            _optional_float(max_unharv_row["unharvested_area_ha"])
        )
        unharv_note = (
            f"A maior diferença entre plantio e colheita no intervalo ocorreu em "
            f"{max_unharv_yr} ({max_unharv_val})."
        )
    else:
        unharv_note = "Sem registro histórico de área não colhida."

    planted_fmt = format_hectares(summary.planted_area_ha, compact=True)
    unharv_fmt = format_hectares(summary.unharvested_area_ha)
    insight_area = AnalyticalInsight(
        category="Aproveitamento de área",
        title=f"{format_percent(summary.harvested_area_pct)} da área plantada colhida",
        body=(
            f"Foram plantados {planted_fmt}, com {unharv_fmt} não colhidos "
            f"{period_label}. {unharv_note}"
        ),
        accent_color=COLORS.accent,
    )

    # Insight 3: Weighted productivity and historical peaks per crop
    peak_parts: list[str] = []
    for item in summary.crop_yields:
        crop_hist = historical_df.loc[
            historical_df["product_name"] == item.product_name
        ].dropna(subset=["yield_tons_per_hectare"])
        cur_t = format_yield_tons_ha(item.yield_tons_per_hectare)
        cur_kg = format_yield_kg_ha(item.average_yield_kg_ha)
        if not crop_hist.empty:
            best = crop_hist.loc[crop_hist["yield_tons_per_hectare"].idxmax()]
            best_t = format_yield_tons_ha(
                _optional_float(best["yield_tons_per_hectare"])
            )
            peak_parts.append(
                f"{item.short_name}: {cur_t} ({cur_kg}), com máxima da série em "
                f"{int(best['reference_year'])} ({best_t})"
            )
        else:
            peak_parts.append(f"{item.short_name}: {cur_t} ({cur_kg})")

    insight_yield = AnalyticalInsight(
        category="Rendimento por hectare",
        title="Produtividade média por cultura",
        body="; ".join(peak_parts) + ".",
        accent_color=COLORS.primary,
    )

    return [insight_volume, insight_area, insight_yield]


def generate_economic_insights(
    full_df: pd.DataFrame,
    filters: FilterState,
) -> list[AnalyticalInsight]:
    """Generate factual economic insights using strictly nominal Gold metrics."""

    validate_gold_granularity(full_df)
    historical_df = apply_historical_filters(full_df, filters)
    focus_df = apply_focus_filters(full_df, filters)
    if historical_df.empty or focus_df.empty:
        return []

    summary = compute_kpi_summary(full_df, filters)
    ranking_df = compute_economic_ranking(focus_df)
    period_label = (
        f"em {filters.reference_year}"
        if filters.reference_year is not None
        else f"no acumulado {filters.year_range[0]}–{filters.year_range[1]}"
    )

    # Insight 1: Economic leadership in nominal VBP
    if len(ranking_df) >= 2:
        top = ranking_df.iloc[0]
        second = ranking_df.iloc[1]
        insight_leader = AnalyticalInsight(
            category="Participação no VBP",
            title=f"{top['short_name']} concentra o maior valor {period_label}",
            body=(
                f"Respondeu por {format_percent(top['share_pct'])} do VBP nominal "
                f"({format_currency_brl(top['production_value_brl'], compact=True)}), "
                f"diante de {format_percent(second['share_pct'])} da cultura de "
                f"{second['short_name'].lower()}."
            ),
            accent_color=str(top["color"]),
        )
    elif len(ranking_df) == 1:
        only = ranking_df.iloc[0]
        only_vbp = format_currency_brl(only["production_value_brl"], compact=True)
        insight_leader = AnalyticalInsight(
            category="VBP nominal no recorte",
            title=f"{only['short_name']} somou {only_vbp}",
            body=(
                f"Total nominal de {only_vbp} no filtro selecionado "
                f"{period_label}, em R$ correntes."
            ),
            accent_color=str(only["color"]),
        )
    else:
        return []

    # Insight 2: Weighted unit values (VBP/t and VBP/ha)
    vbp_ton_str = format_currency_brl(summary.production_value_per_ton_brl)
    vbp_ha_str = format_currency_brl(summary.production_value_per_hectare_brl)
    valid_unit = historical_df.dropna(subset=["production_value_per_ton_brl"])
    if not valid_unit.empty:
        peak_u = valid_unit.loc[valid_unit["production_value_per_ton_brl"].idxmax()]
        peak_crop = CROP_SHORT_NAME.get(
            str(peak_u["product_name"]), str(peak_u["product_name"])
        )
        peak_u_str = format_currency_brl(
            _optional_float(peak_u["production_value_per_ton_brl"])
        )
        unit_note = (
            f"O maior valor médio por tonelada da série ocorreu na cultura de "
            f"{peak_crop.lower()} em {int(peak_u['reference_year'])} "
            f"({peak_u_str}/t)."
        )
    else:
        unit_note = ""

    insight_unit = AnalyticalInsight(
        category="Valor unitário nominal",
        title=f"Média ponderada de {vbp_ton_str}/t e {vbp_ha_str}/ha",
        body=unit_note or "Razões ponderadas calculadas na camada Gold.",
        accent_color=COLORS.accent,
    )

    # Insight 3: Descriptive comparison of physical growth vs nominal VBP
    yearly = (
        historical_df.groupby("reference_year", as_index=False)[
            ["production_quantity_tons", "production_value_brl"]
        ]
        .sum(min_count=1)
        .sort_values("reference_year")
    )
    if len(yearly) >= 2:
        first_r = yearly.iloc[0]
        last_r = yearly.iloc[-1]
        qty_chg = _safe_divide(
            _optional_float(last_r["production_quantity_tons"])
            - _optional_float(first_r["production_quantity_tons"])
            if not pd.isna(last_r["production_quantity_tons"])
            and not pd.isna(first_r["production_quantity_tons"])
            else None,
            _optional_float(first_r["production_quantity_tons"]),
        )
        val_chg = _safe_divide(
            _optional_float(last_r["production_value_brl"])
            - _optional_float(first_r["production_value_brl"])
            if not pd.isna(last_r["production_value_brl"])
            and not pd.isna(first_r["production_value_brl"])
            else None,
            _optional_float(first_r["production_value_brl"]),
        )
        qty_pct = qty_chg * 100.0 if qty_chg is not None else None
        val_pct = val_chg * 100.0 if val_chg is not None else None
        comp_body = (
            f"Entre {int(first_r['reference_year'])} e "
            f"{int(last_r['reference_year'])}, o volume físico variou "
            f"{format_percent(qty_pct, signed=True)}, enquanto o VBP nominal "
            f"variou {format_percent(val_pct, signed=True)} (valores correntes, "
            "sem ajuste pela inflação)."
        )
    else:
        comp_body = (
            "Selecione ao menos dois anos no período histórico para comparar "
            "a evolução do volume físico e do VBP nominal."
        )

    insight_comp = AnalyticalInsight(
        category="Volume físico e valor nominal",
        title="Comparação no período selecionado",
        body=comp_body,
        accent_color=COLORS.primary,
    )

    return [insight_leader, insight_unit, insight_comp]


def compute_gold_quality_checks(df: pd.DataFrame) -> list[dict[str, str]]:
    """Run read-only data quality checks on the loaded Gold DataFrame."""

    expected_cols = set(GOLD_EXPECTED_COLUMNS)
    present_cols = set(df.columns)
    cols_ok = expected_cols.issubset(present_cols)

    grain_ok = True
    try:
        validate_gold_granularity(df)
    except ValueError:
        grain_ok = False

    required_cols = [
        *GOLD_GRAIN_COLUMNS,
        "territory_name",
        "product_name",
        "production_quantity_tons",
        "average_yield_kg_ha",
        "production_value_brl",
        "harvested_area_ha",
        "planted_area_ha",
        "_gold_business_key",
        "_source_table",
        "_silver_version",
        "_gold_loaded_at",
    ]
    null_count = int(df[required_cols].isna().sum().sum()) if not df.empty else 0

    base_metrics = [
        "production_quantity_tons",
        "average_yield_kg_ha",
        "production_value_brl",
        "harvested_area_ha",
        "planted_area_ha",
    ]
    neg_count = int((df[base_metrics] < 0).sum().sum()) if not df.empty else 0

    area_violations = (
        int((df["harvested_area_ha"] > df["planted_area_ha"]).sum())
        if not df.empty
        else 0
    )
    pct_violations = (
        int(
            ((df["harvested_area_pct"] < 0) | (df["harvested_area_pct"] > 100)).sum()
        )
        if not df.empty
        else 0
    )

    sha_pattern = re.compile(r"^[0-9a-fA-F]{64}$")
    sha_ok = (
        bool(
            df["_gold_business_key"]
            .map(lambda k: bool(sha_pattern.match(str(k))))
            .all()
        )
        if not df.empty
        else False
    )

    cols_ev = f"{len(present_cols & expected_cols)}/{len(expected_cols)} colunas"
    grain_ev = f"{len(df)} registros únicos por território × ano × cultura"
    null_ev = f"{null_count} valores nulos em chaves, métricas e linhagem"
    area_status = "Aprovado" if area_violations == 0 and not df.empty else "Atenção"

    return [
        {
            "Regra de qualidade": "Contrato de schema Gold",
            "Evidência em leitura": cols_ev,
            "Status": "Aprovado" if cols_ok else "Atenção",
        },
        {
            "Regra de qualidade": "Unicidade do grão analítico",
            "Evidência em leitura": grain_ev,
            "Status": "Aprovado" if grain_ok and not df.empty else "Atenção",
        },
        {
            "Regra de qualidade": "Completude de campos obrigatórios",
            "Evidência em leitura": null_ev,
            "Status": "Aprovado" if null_count == 0 and not df.empty else "Atenção",
        },
        {
            "Regra de qualidade": "Não negatividade das métricas base",
            "Evidência em leitura": f"{neg_count} ocorrências negativas",
            "Status": "Aprovado" if neg_count == 0 and not df.empty else "Atenção",
        },
        {
            "Regra de qualidade": "Consistência agronômica (colhida <= plantada)",
            "Evidência em leitura": f"{area_violations} violações de área",
            "Status": area_status,
        },
        {
            "Regra de qualidade": "Percentual colhido entre 0% e 100%",
            "Evidência em leitura": f"{pct_violations} ocorrências fora do intervalo",
            "Status": "Aprovado" if pct_violations == 0 and not df.empty else "Atenção",
        },
        {
            "Regra de qualidade": "Chave de negócio determinística (SHA-256)",
            "Evidência em leitura": "64 caracteres hexadecimais em todos os registros"
            if sha_ok
            else "Formato divergente",
            "Status": "Aprovado" if sha_ok else "Atenção",
        },
    ]
