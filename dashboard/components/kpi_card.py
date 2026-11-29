"""Editorial KPI cards, share breakdown, and data observations components."""

from __future__ import annotations

import html
import math
from collections.abc import Callable

import pandas as pd
import streamlit as st

from dashboard.config import COLORS, CROP_COLOR_BY_NAME, SOYBEAN_CODE
from dashboard.services.formatters import (
    format_currency_brl,
    format_hectares,
    format_percent,
    format_tons,
    format_yield_kg_ha,
    format_yield_tons_ha,
)
from dashboard.services.metrics import AnalyticalInsight, KpiSummary


def _delta_badge_html(
    delta_value: float | None,
    reference_label: str | None,
) -> str:
    """Build clean directional variation text without financial value judgment."""

    if delta_value is None:
        return '<span class="ag-delta-flat">—</span>'

    formatted = format_percent(delta_value, signed=True)
    ref_html = (
        f'<span class="ag-delta-ref">{html.escape(reference_label)}</span>'
        if reference_label
        else ""
    )
    if delta_value > 0:
        delta_el = f'<span class="ag-delta-up">↗ {html.escape(formatted)}</span>'
    elif delta_value < 0:
        delta_el = f'<span class="ag-delta-down">↘ {html.escape(formatted)}</span>'
    else:
        delta_el = f'<span class="ag-delta-flat">• {html.escape(formatted)}</span>'

    return f'<span class="ag-delta-group">{delta_el}{ref_html}</span>'


def build_kpi_card_html(
    label: str,
    value: str,
    *,
    context: str = "",
    delta_value: float | None = None,
    delta_reference: str | None = None,
    show_delta: bool = True,
    hero: bool = False,
) -> str:
    """Build sanitized editorial KPI card without decorative icon boxes."""

    card_cls = "ag-kpi-card ag-kpi-card-hero" if hero else "ag-kpi-card"
    delta_html = (
        _delta_badge_html(delta_value, delta_reference)
        if show_delta
        else '<span class="ag-delta-flat"></span>'
    )

    return (
        f'<div class="{card_cls}">'
        f'<div class="ag-kpi-label">{html.escape(label)}</div>'
        f'<div class="ag-kpi-value">{html.escape(value)}</div>'
        '<div class="ag-kpi-footer">'
        f'<span class="ag-kpi-context">{html.escape(context)}</span>'
        f"{delta_html}"
        "</div>"
        "</div>"
    )


def build_split_yield_card_html(summary: KpiSummary) -> str:
    """Build balanced dual-crop productivity card for Soybean and Corn."""

    rows_html = []
    for item in summary.crop_yields:
        color = CROP_COLOR_BY_NAME.get(item.product_name, COLORS.primary)
        is_soy = item.short_name == "Soja" or SOYBEAN_CODE in item.product_name
        swatch_cls = "ag-swatch-circle" if is_soy else "ag-swatch-diamond"
        yield_str = format_yield_tons_ha(item.yield_tons_per_hectare)
        yoy_html = (
            _delta_badge_html(item.yield_yoy_pct, None)
            if item.yield_yoy_pct is not None
            else ""
        )
        rows_html.append(
            '<div class="ag-yield-row">'
            '<span class="ag-yield-crop">'
            f'<span class="{swatch_cls}" style="background:{html.escape(color)};">'
            "</span>"
            f"{html.escape(item.short_name)}"
            "</span>"
            '<span class="ag-delta-group">'
            f'<span class="ag-yield-val">{html.escape(yield_str)}</span>'
            f"{yoy_html}"
            "</span>"
            "</div>"
        )

    return (
        '<div class="ag-kpi-card">'
        '<div class="ag-kpi-label">Produtividade por cultura</div>'
        f'<div class="ag-yield-split">{"".join(rows_html)}</div>'
        '<div class="ag-kpi-footer">'
        '<span class="ag-kpi-context">Ponderada pela área colhida</span>'
        "</div>"
        "</div>"
    )


def render_kpi_cards_grid(
    cards_html: list[str],
    *,
    container_class: str = "ag-kpi-grid",
) -> None:
    """Render KPI card HTML strings inside a responsive CSS grid."""

    if not cards_html:
        return
    st.html(
        f'<div class="{html.escape(container_class)}">{"".join(cards_html)}</div>',
        width="stretch",
        unsafe_allow_javascript=False,
    )


def render_kpi_strip(summary: KpiSummary) -> None:
    """Render Visão Geral metrics in an asymmetric 2-hero + 3-supporting layout."""

    harvested_pct_str = format_percent(summary.harvested_area_pct)

    hero_cards = [
        build_kpi_card_html(
            label="Valor da produção (VBP)",
            value=format_currency_brl(summary.production_value_brl, compact=True),
            context="Nominal, sem correção pela inflação",
            delta_value=summary.production_value_yoy_pct,
            delta_reference=summary.yoy_reference_label,
            hero=True,
        ),
        build_kpi_card_html(
            label="Quantidade produzida",
            value=format_tons(summary.production_quantity_tons, compact=True),
            context=format_tons(summary.production_quantity_tons, compact=False),
            delta_value=summary.production_quantity_yoy_pct,
            delta_reference=summary.yoy_reference_label,
            hero=True,
        ),
    ]

    if summary.single_crop_yield_t_ha is not None and len(summary.crop_yields) == 1:
        crop = summary.crop_yields[0]
        yield_card = build_kpi_card_html(
            label=f"Produtividade ({crop.short_name})",
            value=format_yield_tons_ha(summary.single_crop_yield_t_ha),
            context=format_yield_kg_ha(summary.single_crop_yield_kg_ha),
            delta_value=summary.single_crop_yield_yoy_pct,
            delta_reference=summary.yoy_reference_label,
        )
    else:
        yield_card = build_split_yield_card_html(summary)

    support_cards = [
        build_kpi_card_html(
            label="Área plantada",
            value=format_hectares(summary.planted_area_ha, compact=True),
            context=format_hectares(summary.planted_area_ha, compact=False),
            delta_value=summary.planted_area_yoy_pct,
            delta_reference=summary.yoy_reference_label,
        ),
        build_kpi_card_html(
            label="Área colhida",
            value=format_hectares(summary.harvested_area_ha, compact=True),
            context=f"{harvested_pct_str} da área plantada",
            delta_value=summary.harvested_area_yoy_pct,
            delta_reference=summary.yoy_reference_label,
        ),
        yield_card,
    ]

    render_kpi_cards_grid(hero_cards, container_class="ag-hero-band")
    render_kpi_cards_grid(support_cards, container_class="ag-kpi-grid")


def build_share_breakdown_html(
    share_df: pd.DataFrame,
    value_formatter: Callable[[float], str],
) -> str:
    """Build sanitized, single-line HTML breakdown with proportion bars."""

    if share_df.empty:
        return ""

    rows_html: list[str] = []
    for _, row in share_df.iterrows():
        color = html.escape(str(row["color"]))
        raw_name = str(row["short_name"])
        name = html.escape(raw_name)
        swatch_cls = (
            "ag-swatch-diamond" if raw_name == "Milho" else "ag-swatch-circle"
        )
        val_text = html.escape(value_formatter(float(row["value"])))
        raw_pct = float(row["share_pct"])
        pct_text = html.escape(format_percent(raw_pct))
        clamped_pct = (
            max(0.0, min(100.0, raw_pct)) if math.isfinite(raw_pct) else 0.0
        )

        rows_html.append(
            '<div class="ag-share-row">'
            '<div class="ag-share-top">'
            '<span class="ag-share-name">'
            f'<span class="{swatch_cls}" style="background:{color};"></span>'
            f"{name}"
            "</span>"
            '<span class="ag-share-values">'
            f"<strong>{val_text}</strong>"
            f'<span class="ag-share-pct">{pct_text}</span>'
            "</span>"
            "</div>"
            '<div class="ag-share-track">'
            f'<div class="ag-share-fill" '
            f'style="width:{clamped_pct:.2f}%;background:{color};"></div>'
            "</div>"
            "</div>"
        )

    return f'<div class="ag-share-list">{"".join(rows_html)}</div>'


def render_share_breakdown(
    share_df: pd.DataFrame,
    value_formatter: Callable[[float], str],
) -> None:
    """Render compact tabular legend with proportion bars below donut charts."""

    markup = build_share_breakdown_html(share_df, value_formatter)
    if markup:
        st.html(markup, width="stretch", unsafe_allow_javascript=False)


def render_insights_row(insights: list[AnalyticalInsight]) -> None:
    """Render editorial data observations in a cohesive multi-column panel."""

    if not insights:
        return

    items = [
        (
            f'<div class="ag-obs-item" '
            f'style="border-left-color: {html.escape(insight.accent_color)};">'
            f'<div class="ag-obs-category">{html.escape(insight.category)}</div>'
            f'<div class="ag-obs-title">{html.escape(insight.title)}</div>'
            f'<div class="ag-obs-body">{html.escape(insight.body)}</div>'
            "</div>"
        )
        for insight in insights
    ]
    st.html(
        f'<div class="ag-observations">{"".join(items)}</div>',
        width="stretch",
        unsafe_allow_javascript=False,
    )
