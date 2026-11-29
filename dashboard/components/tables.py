"""Analytical table formatting and rendering components."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from dashboard.config import CROP_SHORT_NAME
from dashboard.services.formatters import (
    format_currency_brl,
    format_hectares,
    format_percent,
    format_tons,
    format_yield_kg_ha,
    format_yield_tons_ha,
)

_COMPACT_COL_CONFIG = {
    "Ano": st.column_config.NumberColumn("Ano", format="%d", width="small"),
    "Cultura": st.column_config.TextColumn("Cultura", width="small"),
    "Var. prod.": st.column_config.TextColumn("Var. prod.", width="small"),
    "Var. VBP": st.column_config.TextColumn("Var. VBP", width="small"),
    "% Colh.": st.column_config.TextColumn("% Colh.", width="small"),
    "Produtiv.": st.column_config.TextColumn("Produtiv.", width="small"),
}


def build_analytical_table_display(df: pd.DataFrame) -> pd.DataFrame:
    """Transform Gold records into a clean pt-BR presentation DataFrame."""

    ordered = df.sort_values(
        ["reference_year", "product_code"],
        ascending=[False, True],
    )

    rows: list[dict[str, str | int]] = []
    for _, row in ordered.iterrows():
        crop_name = str(row["product_name"])
        rows.append(
            {
                "Ano": int(row["reference_year"]),
                "Cultura": CROP_SHORT_NAME.get(crop_name, crop_name),
                "Produção": format_tons(row["production_quantity_tons"]),
                "Var. prod.": format_percent(
                    row["production_quantity_yoy_pct"], signed=True
                ),
                "VBP nominal": format_currency_brl(
                    row["production_value_brl"], compact=True
                ),
                "Var. VBP": format_percent(
                    row["production_value_yoy_pct"], signed=True
                ),
                "Área plant.": format_hectares(row["planted_area_ha"], compact=True),
                "Área colh.": format_hectares(row["harvested_area_ha"], compact=True),
                "% Colh.": format_percent(row["harvested_area_pct"]),
                "Produtiv.": format_yield_tons_ha(row["yield_tons_per_hectare"]),
                "VBP / t": format_currency_brl(row["production_value_per_ton_brl"]),
                "VBP / ha": format_currency_brl(
                    row["production_value_per_hectare_brl"]
                ),
            }
        )

    return pd.DataFrame(rows)


def build_production_table_display(df: pd.DataFrame) -> pd.DataFrame:
    """Format detailed agricultural production records in pt-BR."""

    ordered = df.sort_values(
        ["reference_year", "product_code"],
        ascending=[False, True],
    )
    rows: list[dict[str, str | int]] = []
    for _, row in ordered.iterrows():
        crop_name = str(row["product_name"])
        rows.append(
            {
                "Ano": int(row["reference_year"]),
                "Cultura": CROP_SHORT_NAME.get(crop_name, crop_name),
                "Produção (t)": format_tons(row["production_quantity_tons"]),
                "Var. prod.": format_percent(
                    row["production_quantity_yoy_pct"], signed=True
                ),
                "Área plant.": format_hectares(row["planted_area_ha"]),
                "Área colh.": format_hectares(row["harvested_area_ha"]),
                "Não colh.": format_hectares(row["unharvested_area_ha"]),
                "% Colh.": format_percent(row["harvested_area_pct"]),
                "Produtiv. (t/ha)": format_yield_tons_ha(row["yield_tons_per_hectare"]),
                "Produtiv. (kg/ha)": format_yield_kg_ha(row["average_yield_kg_ha"]),
                "Var. produtiv.": format_percent(row["yield_yoy_pct"], signed=True),
            }
        )
    return pd.DataFrame(rows)


def build_economics_table_display(df: pd.DataFrame) -> pd.DataFrame:
    """Format detailed nominal economic indicators in pt-BR."""

    ordered = df.sort_values(
        ["reference_year", "product_code"],
        ascending=[False, True],
    )
    rows: list[dict[str, str | int]] = []
    for _, row in ordered.iterrows():
        crop_name = str(row["product_name"])
        rows.append(
            {
                "Ano": int(row["reference_year"]),
                "Cultura": CROP_SHORT_NAME.get(crop_name, crop_name),
                "VBP nominal": format_currency_brl(
                    row["production_value_brl"], compact=True
                ),
                "VBP completo (R$)": format_currency_brl(row["production_value_brl"]),
                "Var. VBP": format_percent(
                    row["production_value_yoy_pct"], signed=True
                ),
                "VBP / t": format_currency_brl(row["production_value_per_ton_brl"]),
                "Var. VBP / t": format_percent(
                    row["production_value_per_ton_yoy_pct"], signed=True
                ),
                "VBP / ha": format_currency_brl(
                    row["production_value_per_hectare_brl"]
                ),
                "Produção": format_tons(row["production_quantity_tons"], compact=True),
                "Área colh.": format_hectares(row["harvested_area_ha"], compact=True),
            }
        )
    return pd.DataFrame(rows)


def render_analytical_table(df: pd.DataFrame) -> None:
    """Render formatted Gold records inside a bordered Streamlit container."""

    display_df = build_analytical_table_display(df)
    with st.container(border=True):
        st.dataframe(
            display_df,
            width="stretch",
            hide_index=True,
            column_config=_COMPACT_COL_CONFIG,
        )


def render_production_table(df: pd.DataFrame) -> None:
    """Render detailed production table inside a bordered Streamlit container."""

    display_df = build_production_table_display(df)
    with st.container(border=True):
        st.dataframe(
            display_df,
            width="stretch",
            hide_index=True,
            column_config={
                "Ano": st.column_config.NumberColumn("Ano", format="%d", width="small"),
                "Cultura": st.column_config.TextColumn("Cultura", width="small"),
                "Var. prod.": st.column_config.TextColumn("Var. prod.", width="small"),
                "% Colh.": st.column_config.TextColumn("% Colh.", width="small"),
                "Var. produtiv.": st.column_config.TextColumn(
                    "Var. produtiv.", width="small"
                ),
            },
        )


def render_economics_table(df: pd.DataFrame) -> None:
    """Render detailed nominal economic table inside a bordered container."""

    display_df = build_economics_table_display(df)
    with st.container(border=True):
        st.dataframe(
            display_df,
            width="stretch",
            hide_index=True,
            column_config={
                "Ano": st.column_config.NumberColumn("Ano", format="%d", width="small"),
                "Cultura": st.column_config.TextColumn("Cultura", width="small"),
                "Var. VBP": st.column_config.TextColumn("Var. VBP", width="small"),
                "Var. VBP / t": st.column_config.TextColumn(
                    "Var. VBP / t", width="small"
                ),
            },
        )
