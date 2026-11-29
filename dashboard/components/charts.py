"""Plotly chart builders integrated with the AgroData Intelligence design system."""

from __future__ import annotations

from collections.abc import Callable

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.config import (
    COLORS,
    CROP_COLOR_BY_NAME,
    CROP_MARKER_BY_NAME,
    CROP_SHORT_NAME,
)
from dashboard.services.formatters import format_hectares, format_percent
from dashboard.services.metrics import sort_crop_names

_SYSTEM_FONT = (
    'system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", '
    "Arial, sans-serif"
)

PLOTLY_CONFIG: dict[str, object] = {
    "displayModeBar": "hover",
    "displaylogo": False,
    "modeBarButtonsToRemove": [
        "lasso2d",
        "select2d",
        "autoScale2d",
        "hoverClosestCartesian",
        "hoverCompareCartesian",
        "toggleSpikelines",
    ],
}


def apply_agro_theme(
    fig: go.Figure,
    *,
    y_title: str = "",
    height: int = 320,
    hovermode: str = "x unified",
) -> go.Figure:
    """Apply dark-mode design tokens, typography, and grid styling to Plotly."""

    fig.update_layout(
        autosize=True,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        height=height,
        margin=dict(l=14, r=14, t=44, b=20),
        separators=",.",
        font=dict(
            family=_SYSTEM_FONT,
            size=12,
            color=COLORS.text,
        ),
        hovermode=hovermode,
        hoverlabel=dict(
            bgcolor=COLORS.background,
            bordercolor=COLORS.border,
            font=dict(family=_SYSTEM_FONT, color=COLORS.text, size=12),
        ),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.08,
            xanchor="left",
            x=0,
            bgcolor="rgba(0,0,0,0)",
            font=dict(color=COLORS.text, size=12),
            title_text="",
        ),
        xaxis=dict(
            automargin=True,
            showgrid=False,
            zeroline=False,
            linecolor=COLORS.border,
            tickfont=dict(color=COLORS.muted, size=11.5),
            title_font=dict(color=COLORS.muted, size=11.5),
        ),
        yaxis=dict(
            title=dict(text=y_title, standoff=10),
            automargin=True,
            showgrid=True,
            gridcolor=COLORS.grid,
            gridwidth=1,
            zeroline=False,
            tickfont=dict(color=COLORS.muted, size=11.5),
            title_font=dict(color=COLORS.muted, size=11.5),
        ),
    )
    return fig


def build_line_evolution_chart(
    df: pd.DataFrame,
    metric_col: str,
    y_title: str,
    value_formatter: Callable[[float], str],
    *,
    focus_year: int | None = None,
    height: int = 320,
) -> go.Figure:
    """Build multi-crop historical line chart with color + dash + marker encoding."""

    fig = go.Figure()
    crops = sort_crop_names([str(c) for c in df["product_name"].dropna().unique()])

    for crop_name in crops:
        crop_df = df.loc[df["product_name"] == crop_name].sort_values("reference_year")
        short_name = CROP_SHORT_NAME.get(crop_name, crop_name)
        color = CROP_COLOR_BY_NAME.get(crop_name, COLORS.primary)
        marker_symbol = CROP_MARKER_BY_NAME.get(crop_name, "circle")
        line_dash = "solid" if short_name == "Soja" else "dash"
        formatted_vals = [value_formatter(float(v)) for v in crop_df[metric_col]]

        fig.add_trace(
            go.Scatter(
                x=crop_df["reference_year"],
                y=crop_df[metric_col],
                name=short_name,
                mode="lines+markers",
                line=dict(color=color, width=2.5, dash=line_dash),
                marker=dict(
                    symbol=marker_symbol,
                    size=8,
                    color=color,
                    line=dict(width=1.5, color=COLORS.surface),
                ),
                customdata=formatted_vals,
                hovertemplate=f"{short_name}: <b>%{{customdata}}</b><extra></extra>",
            )
        )

    apply_agro_theme(fig, y_title=y_title, height=height, hovermode="x unified")
    fig.update_xaxes(dtick=1, tickformat="d")

    if focus_year is not None and not df.empty:
        years_present = set(int(y) for y in df["reference_year"].unique())
        if focus_year in years_present:
            fig.add_vline(
                x=focus_year,
                line_width=1,
                line_dash="dot",
                line_color=COLORS.muted,
                opacity=0.65,
            )

    return fig


def build_grouped_comparison_chart(
    df: pd.DataFrame,
    metric_col: str,
    y_title: str,
    value_formatter: Callable[[float], str],
    *,
    height: int = 320,
) -> go.Figure:
    """Build grouped bar chart with color + pattern accessibility encoding."""

    fig = go.Figure()
    crops = sort_crop_names([str(c) for c in df["product_name"].dropna().unique()])

    for crop_name in crops:
        crop_df = df.loc[df["product_name"] == crop_name].sort_values("reference_year")
        short_name = CROP_SHORT_NAME.get(crop_name, crop_name)
        color = CROP_COLOR_BY_NAME.get(crop_name, COLORS.primary)
        formatted_vals = [value_formatter(float(v)) for v in crop_df[metric_col]]

        marker_cfg: dict[str, object] = dict(color=color, line=dict(width=0))
        if short_name != "Soja":
            marker_cfg["pattern"] = dict(
                shape="/",
                solidity=0.82,
                fgcolor="rgba(16, 23, 19, 0.34)",
            )

        fig.add_trace(
            go.Bar(
                x=crop_df["reference_year"],
                y=crop_df[metric_col],
                name=short_name,
                marker=marker_cfg,
                customdata=formatted_vals,
                hovertemplate=f"{short_name}: <b>%{{customdata}}</b><extra></extra>",
            )
        )

    apply_agro_theme(fig, y_title=y_title, height=height, hovermode="x unified")
    fig.update_layout(barmode="group", bargap=0.28, bargroupgap=0.12)
    fig.update_xaxes(dtick=1, tickformat="d")
    return fig


def build_crop_share_donut_chart(
    share_df: pd.DataFrame,
    value_formatter: Callable[[float], str],
    *,
    center_label: str = "Total",
    height: int = 216,
) -> go.Figure:
    """Build centered donut chart with pt-BR labels and crisp center total."""

    total_val = float(share_df["value"].sum()) if not share_df.empty else 0.0
    slice_texts = [
        format_percent(row["share_pct"], decimals=1)
        if float(row["share_pct"]) >= 8.0
        else ""
        for _, row in share_df.iterrows()
    ]
    formatted_vals = [
        f"{value_formatter(float(row['value']))} ({format_percent(row['share_pct'])})"
        for _, row in share_df.iterrows()
    ]

    fig = go.Figure(
        data=[
            go.Pie(
                labels=share_df["short_name"],
                values=share_df["value"],
                domain=dict(x=[0.0, 1.0], y=[0.0, 1.0]),
                hole=0.66,
                sort=False,
                direction="clockwise",
                marker=dict(
                    colors=list(share_df["color"]),
                    line=dict(color=COLORS.surface, width=2),
                ),
                text=slice_texts,
                textinfo="text",
                textposition="inside",
                insidetextorientation="horizontal",
                textfont=dict(color=COLORS.text, size=12),
                customdata=formatted_vals,
                hovertemplate="<b>%{label}</b><br>%{customdata}<extra></extra>",
            )
        ]
    )

    apply_agro_theme(fig, height=height, hovermode="closest")
    fig.update_layout(
        showlegend=False,
        margin=dict(l=14, r=14, t=10, b=10),
        annotations=[
            dict(
                text=(
                    f"<span style='font-size:11px;color:{COLORS.muted}'>"
                    f"{center_label}</span><br>"
                    f"<b>{value_formatter(total_val)}</b>"
                ),
                x=0.5,
                y=0.5,
                xanchor="center",
                yanchor="middle",
                showarrow=False,
                font=dict(family=_SYSTEM_FONT, size=14, color=COLORS.text),
            )
        ],
    )
    return fig


def build_planted_vs_harvested_chart(
    df: pd.DataFrame,
    *,
    height: int = 320,
) -> go.Figure:
    """Build annual comparison of planted vs harvested area in hectares."""

    fig = go.Figure()
    if df.empty:
        return apply_agro_theme(fig, y_title="Área (ha)", height=height)

    grouped = (
        df.groupby("reference_year", as_index=False)[
            ["planted_area_ha", "harvested_area_ha"]
        ]
        .sum(min_count=1)
        .sort_values("reference_year")
    )

    planted_fmt = [
        format_hectares(float(v), compact=True) if not pd.isna(v) else "—"
        for v in grouped["planted_area_ha"]
    ]
    harvested_fmt = [
        format_hectares(float(v), compact=True) if not pd.isna(v) else "—"
        for v in grouped["harvested_area_ha"]
    ]

    fig.add_trace(
        go.Bar(
            x=grouped["reference_year"],
            y=grouped["planted_area_ha"],
            name="Área plantada",
            marker=dict(
                color=COLORS.muted,
                line=dict(width=0),
                pattern=dict(
                    shape="/",
                    solidity=0.78,
                    fgcolor="rgba(16, 23, 19, 0.34)",
                ),
            ),
            customdata=planted_fmt,
            hovertemplate="Área plantada: <b>%{customdata}</b><extra></extra>",
        )
    )
    fig.add_trace(
        go.Bar(
            x=grouped["reference_year"],
            y=grouped["harvested_area_ha"],
            name="Área colhida",
            marker=dict(color=COLORS.primary, line=dict(width=0)),
            customdata=harvested_fmt,
            hovertemplate="Área colhida: <b>%{customdata}</b><extra></extra>",
        )
    )

    apply_agro_theme(fig, y_title="Área (ha)", height=height, hovermode="x unified")
    fig.update_layout(barmode="group", bargap=0.28, bargroupgap=0.12)
    fig.update_xaxes(dtick=1, tickformat="d")
    return fig


def build_yoy_bar_chart(
    df: pd.DataFrame,
    metric_col: str,
    y_title: str,
    *,
    height: int = 320,
) -> go.Figure:
    """Build annual YoY percentage bar chart omitting null non-consecutive years."""

    fig = go.Figure()
    crops = sort_crop_names([str(c) for c in df["product_name"].dropna().unique()])

    for crop_name in crops:
        crop_df = (
            df.loc[df["product_name"] == crop_name]
            .dropna(subset=[metric_col])
            .sort_values("reference_year")
        )
        if crop_df.empty:
            continue

        short_name = CROP_SHORT_NAME.get(crop_name, crop_name)
        color = CROP_COLOR_BY_NAME.get(crop_name, COLORS.primary)
        formatted_vals = [
            format_percent(float(v), signed=True) for v in crop_df[metric_col]
        ]

        marker_cfg: dict[str, object] = dict(color=color, line=dict(width=0))
        if short_name != "Soja":
            marker_cfg["pattern"] = dict(
                shape="/",
                solidity=0.82,
                fgcolor="rgba(16, 23, 19, 0.34)",
            )

        fig.add_trace(
            go.Bar(
                x=crop_df["reference_year"],
                y=crop_df[metric_col],
                name=short_name,
                marker=marker_cfg,
                customdata=formatted_vals,
                hovertemplate=f"{short_name}: <b>%{{customdata}}</b><extra></extra>",
            )
        )

    apply_agro_theme(fig, y_title=y_title, height=height, hovermode="x unified")
    fig.add_hline(y=0, line_width=1.2, line_color=COLORS.border)
    fig.update_layout(barmode="group", bargap=0.28, bargroupgap=0.12)
    fig.update_xaxes(dtick=1, tickformat="d")
    return fig


def build_growth_comparison_chart(
    growth_df: pd.DataFrame,
    *,
    height: int = 320,
) -> go.Figure:
    """Compare annual YoY growth between physical production and nominal VBP."""

    fig = go.Figure()
    valid_df = growth_df.dropna(
        subset=["production_quantity_yoy_pct", "production_value_yoy_pct"],
        how="all",
    ).sort_values("reference_year")

    if valid_df.empty:
        return apply_agro_theme(fig, y_title="Variação anual (%)", height=height)

    qty_fmt = [
        format_percent(float(v), signed=True) if not pd.isna(v) else "—"
        for v in valid_df["production_quantity_yoy_pct"]
    ]
    val_fmt = [
        format_percent(float(v), signed=True) if not pd.isna(v) else "—"
        for v in valid_df["production_value_yoy_pct"]
    ]

    fig.add_trace(
        go.Bar(
            x=valid_df["reference_year"],
            y=valid_df["production_quantity_yoy_pct"],
            name="Produção física (%)",
            marker=dict(color=COLORS.primary, line=dict(width=0)),
            customdata=qty_fmt,
            hovertemplate="Produção física: <b>%{customdata}</b><extra></extra>",
        )
    )
    fig.add_trace(
        go.Bar(
            x=valid_df["reference_year"],
            y=valid_df["production_value_yoy_pct"],
            name="Valor nominal (%)",
            marker=dict(
                color=COLORS.accent,
                line=dict(width=0),
                pattern=dict(
                    shape="/",
                    solidity=0.82,
                    fgcolor="rgba(16, 23, 19, 0.34)",
                ),
            ),
            customdata=val_fmt,
            hovertemplate="Valor nominal: <b>%{customdata}</b><extra></extra>",
        )
    )

    apply_agro_theme(
        fig,
        y_title="Variação anual (%)",
        height=height,
        hovermode="x unified",
    )
    fig.add_hline(y=0, line_width=1.2, line_color=COLORS.border)
    fig.update_layout(barmode="group", bargap=0.28, bargroupgap=0.12)
    fig.update_xaxes(dtick=1, tickformat="d")
    return fig


def render_plotly_chart(fig: go.Figure, *, key: str) -> None:
    """Render a themed Plotly figure responsively inside Streamlit."""

    st.plotly_chart(
        fig,
        width="stretch",
        theme=None,
        config=PLOTLY_CONFIG,
        key=key,
    )
