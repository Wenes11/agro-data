"""Produção Agrícola page implementation with agronomic spotlight layout."""

from __future__ import annotations

import html

import pandas as pd
import streamlit as st

from dashboard.components.charts import (
    build_grouped_comparison_chart,
    build_line_evolution_chart,
    build_planted_vs_harvested_chart,
    build_yoy_bar_chart,
    render_plotly_chart,
)
from dashboard.components.filters import render_global_filters
from dashboard.components.kpi_card import render_insights_row
from dashboard.components.layout import (
    render_card_header,
    render_empty_state,
    render_methodology_notice,
    render_page_header,
    render_section_header,
    render_source_footer,
)
from dashboard.components.tables import render_production_table
from dashboard.config import COLORS, CROP_COLOR_BY_NAME
from dashboard.services.data_repository import DatasetMetadata
from dashboard.services.formatters import (
    format_hectares,
    format_percent,
    format_tons,
    format_yield_kg_ha,
    format_yield_tons_ha,
)
from dashboard.services.metrics import (
    KpiSummary,
    apply_focus_filters,
    apply_historical_filters,
    compute_kpi_summary,
    generate_production_insights,
)


def _render_agronomic_spotlight(summary: KpiSummary) -> None:
    """Render distinctive top spotlight: productivity per crop + land utilization."""

    yield_rows: list[str] = []
    for item in summary.crop_yields:
        color = html.escape(CROP_COLOR_BY_NAME.get(item.product_name, COLORS.primary))
        swatch_cls = (
            "ag-swatch-diamond" if item.short_name == "Milho" else "ag-swatch-circle"
        )
        t_ha = html.escape(format_yield_tons_ha(item.yield_tons_per_hectare))
        kg_ha = html.escape(format_yield_kg_ha(item.average_yield_kg_ha))
        yoy = (
            f" · {html.escape(format_percent(item.yield_yoy_pct, signed=True))}"
            if item.yield_yoy_pct is not None
            else ""
        )
        yield_rows.append(
            '<div class="ag-yield-row">'
            '<span class="ag-yield-crop">'
            f'<span class="{swatch_cls}" style="background:{color};"></span>'
            f"{html.escape(item.short_name)}"
            "</span>"
            '<span class="ag-delta-group">'
            f'<span class="ag-yield-val">{t_ha}</span>'
            f'<span class="ag-delta-ref">({kg_ha}{yoy})</span>'
            "</span>"
            "</div>"
        )

    qty_val = html.escape(format_tons(summary.production_quantity_tons, compact=True))
    planted_val = html.escape(format_hectares(summary.planted_area_ha, compact=True))
    harvested_val = html.escape(
        format_hectares(summary.harvested_area_ha, compact=True)
    )
    unharv_val = html.escape(format_hectares(summary.unharvested_area_ha))
    pct_val = html.escape(format_percent(summary.harvested_area_pct))

    st.html(
        (
            '<div class="ag-spotlight-grid">'
            '<div class="ag-spotlight-card">'
            '<div class="ag-spotlight-title">Produtividade ponderada por cultura</div>'
            f'<div class="ag-yield-split">{"".join(yield_rows)}</div>'
            '<div class="ag-kpi-footer">'
            '<span class="ag-kpi-context">'
            "Calculada pela soma das toneladas sobre a área colhida de cada cultura"
            "</span>"
            "</div>"
            "</div>"
            '<div class="ag-spotlight-card">'
            '<div class="ag-spotlight-title">Volume e aproveitamento da área</div>'
            '<div class="ag-spotlight-metrics">'
            f'<div class="ag-spotlight-item"><span>Produção total</span>'
            f"<strong>{qty_val}</strong></div>"
            f'<div class="ag-spotlight-item"><span>Área colhida ({pct_val})</span>'
            f"<strong>{harvested_val}</strong></div>"
            f'<div class="ag-spotlight-item"><span>Área plantada</span>'
            f"<strong>{planted_val}</strong></div>"
            f'<div class="ag-spotlight-item"><span>Área não colhida</span>'
            f"<strong>{unharv_val}</strong></div>"
            "</div>"
            "</div>"
            "</div>"
        ),
        width="stretch",
        unsafe_allow_javascript=False,
    )


def render_production_page(df: pd.DataFrame, metadata: DatasetMetadata) -> None:
    """Render the Produção Agrícola page with agronomic focus."""

    render_page_header(
        title="Produção agrícola em Goiás",
        subtitle=(
            "Volume físico colhido, área plantada e colhida, perdas de área "
            "e evolução do rendimento por hectare entre safras."
        ),
        metadata=metadata,
        breadcrumb="Produção agrícola",
    )

    filters = render_global_filters(
        df,
        page_key="production",
        show_historical_range=True,
    )

    if not filters.selected_crops:
        render_empty_state(
            title="Nenhuma cultura selecionada",
            description=(
                "Selecione ao menos uma cultura nos filtros acima ou clique em "
                "Restaurar para retomar a análise produtiva."
            ),
        )
        render_source_footer(metadata)
        return

    historical_df = apply_historical_filters(df, filters)
    focus_df = apply_focus_filters(df, filters)

    if historical_df.empty or focus_df.empty:
        render_empty_state(
            title="Sem registros para o recorte selecionado",
            description=(
                "O ano de referência escolhido está fora do período histórico "
                "definido. Ajuste os filtros ou clique em Restaurar."
            ),
        )
        render_source_footer(metadata)
        return

    summary = compute_kpi_summary(df, filters)
    _render_agronomic_spotlight(summary)

    render_methodology_notice(
        "A produtividade agregada de múltiplos anos usa ponderação pela área "
        "colhida (toneladas ÷ hectares). Rendimentos de soja e milho não são "
        "somados nem misturados em uma média única."
    )

    # Row 1: Production & productivity trajectories
    col_prod, col_yield = st.columns(2, gap="medium")

    with col_prod:
        with st.container(border=True):
            render_card_header(
                "Evolução da produção física",
                "Volume colhido anual em toneladas por cultura.",
            )
            prod_fig = build_line_evolution_chart(
                historical_df,
                metric_col="production_quantity_tons",
                y_title="Produção (t)",
                value_formatter=lambda v: format_tons(v, compact=True),
                focus_year=filters.reference_year,
                height=320,
            )
            render_plotly_chart(prod_fig, key="prod_evo_qty_chart")

    with col_yield:
        with st.container(border=True):
            render_card_header(
                "Evolução do rendimento por hectare",
                "Produtividade média anual em toneladas por hectare colhido.",
            )
            yield_fig = build_line_evolution_chart(
                historical_df,
                metric_col="yield_tons_per_hectare",
                y_title="Produtividade (t/ha)",
                value_formatter=format_yield_tons_ha,
                focus_year=filters.reference_year,
                height=320,
            )
            render_plotly_chart(yield_fig, key="prod_evo_yield_chart")

    # Row 2: Planted vs harvested area & crop comparison
    render_section_header(
        "Uso da terra e escala por cultura",
        "Comparação entre área plantada, área efetivamente colhida e volume.",
    )
    col_area, col_comp = st.columns(2, gap="medium")

    with col_area:
        with st.container(border=True):
            render_card_header(
                "Área plantada frente à área colhida",
                "Soma anual das culturas selecionadas no período.",
            )
            area_fig = build_planted_vs_harvested_chart(
                historical_df,
                height=360,
            )
            render_plotly_chart(area_fig, key="prod_planted_harvested_chart")

    with col_comp:
        with st.container(border=True):
            render_card_header(
                "Soja e milho lado a lado",
                "Escolha o indicador físico para comparar por safra.",
            )
            comp_metric = st.segmented_control(
                "Dimensão da comparação",
                options=["Produção (t)", "Área plantada (ha)", "Área colhida (ha)"],
                default="Produção (t)",
                label_visibility="collapsed",
                key="prod_comp_metric",
            )
            if comp_metric == "Área plantada (ha)":
                comp_fig = build_grouped_comparison_chart(
                    historical_df,
                    metric_col="planted_area_ha",
                    y_title="Área plantada (ha)",
                    value_formatter=lambda v: format_hectares(v, compact=True),
                    height=320,
                )
            elif comp_metric == "Área colhida (ha)":
                comp_fig = build_grouped_comparison_chart(
                    historical_df,
                    metric_col="harvested_area_ha",
                    y_title="Área colhida (ha)",
                    value_formatter=lambda v: format_hectares(v, compact=True),
                    height=320,
                )
            else:
                comp_fig = build_grouped_comparison_chart(
                    historical_df,
                    metric_col="production_quantity_tons",
                    y_title="Produção (t)",
                    value_formatter=lambda v: format_tons(v, compact=True),
                    height=320,
                )
            render_plotly_chart(comp_fig, key="prod_comp_chart")

    # Row 3: Annual variations
    render_section_header(
        "Variação anual entre safras",
        "Comparação ano a ano; 2020 não possui safra anterior no recorte.",
    )
    col_yoy_prod, col_yoy_yield = st.columns(2, gap="medium")

    with col_yoy_prod:
        with st.container(border=True):
            render_card_header(
                "Variação anual da produção (%)",
                "Oscilação percentual no volume colhido.",
            )
            yoy_prod_fig = build_yoy_bar_chart(
                historical_df,
                metric_col="production_quantity_yoy_pct",
                y_title="Variação da produção (%)",
                height=310,
            )
            render_plotly_chart(yoy_prod_fig, key="prod_yoy_qty_chart")

    with col_yoy_yield:
        with st.container(border=True):
            render_card_header(
                "Variação anual da produtividade (%)",
                "Oscilação percentual no rendimento por hectare.",
            )
            yoy_yield_fig = build_yoy_bar_chart(
                historical_df,
                metric_col="yield_yoy_pct",
                y_title="Variação da produtividade (%)",
                height=310,
            )
            render_plotly_chart(yoy_yield_fig, key="prod_yoy_yield_chart")

    # Row 4: Observations
    render_section_header(
        "O que os dados mostram",
        "Síntese objetiva da série produtiva selecionada.",
    )
    render_insights_row(generate_production_insights(df, filters))

    # Row 5: Detailed table
    render_section_header(
        "Tabela detalhada de produção",
        "Números anuais completos de volume, área e rendimento por cultura.",
    )
    render_production_table(historical_df)

    render_source_footer(metadata)
