"""Visão Geral (Overview) page implementation."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from dashboard.components.charts import (
    build_crop_share_donut_chart,
    build_grouped_comparison_chart,
    build_line_evolution_chart,
    render_plotly_chart,
)
from dashboard.components.filters import render_global_filters
from dashboard.components.kpi_card import (
    render_insights_row,
    render_kpi_strip,
    render_share_breakdown,
)
from dashboard.components.layout import (
    render_card_header,
    render_empty_state,
    render_methodology_notice,
    render_page_header,
    render_section_header,
    render_source_footer,
)
from dashboard.components.tables import render_analytical_table
from dashboard.services.data_repository import DatasetMetadata
from dashboard.services.formatters import (
    format_currency_brl,
    format_tons,
    format_yield_tons_ha,
)
from dashboard.services.metrics import (
    apply_focus_filters,
    apply_historical_filters,
    compute_crop_share,
    compute_kpi_summary,
    generate_real_insights,
)


def _format_compact_tons(value: float) -> str:
    return format_tons(value, compact=True)


def _format_compact_brl(value: float) -> str:
    return format_currency_brl(value, compact=True)


def render_overview_page(df: pd.DataFrame, metadata: DatasetMetadata) -> None:
    """Render the executive Visão Geral page."""

    render_page_header(
        title="Panorama agrícola de Goiás",
        subtitle=(
            "Produção física, área cultivada e valor bruto da produção de soja "
            "e milho em Goiás com base nos levantamentos anuais do IBGE."
        ),
        metadata=metadata,
        breadcrumb="Visão geral",
    )

    filters = render_global_filters(
        df,
        page_key="overview",
        show_historical_range=True,
    )

    if not filters.selected_crops:
        render_empty_state(
            title="Nenhuma cultura selecionada",
            description=(
                "Selecione ao menos uma cultura nos filtros acima ou clique em "
                "Restaurar para retomar a visualização."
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
    render_kpi_strip(summary)

    render_methodology_notice(
        "Os valores monetários representam o Valor Bruto da Produção (VBP) nominal "
        "em reais correntes (sem ajuste inflacionário), não correspondem a lucro "
        "líquido e o valor médio por tonelada não substitui a cotação de mercado."
    )

    focus_label = (
        f"Safra {filters.reference_year}"
        if filters.reference_year is not None
        else f"Acumulado {filters.year_range[0]}–{filters.year_range[1]}"
    )

    # Row 1: Historical evolution & crop share
    col_evo, col_share = st.columns([7, 5], gap="medium")

    with col_evo:
        with st.container(border=True):
            render_card_header(
                "Evolução histórica por cultura",
                (
                    f"Série anual ({filters.year_range[0]}–"
                    f"{filters.year_range[1]}) em Goiás."
                ),
            )
            evo_metric = st.segmented_control(
                "Indicador da evolução",
                options=["Produção (t)", "Valor da produção (R$)"],
                default="Produção (t)",
                label_visibility="collapsed",
                key="overview_evo_metric",
            )
            if evo_metric == "Valor da produção (R$)":
                evo_fig = build_line_evolution_chart(
                    historical_df,
                    metric_col="production_value_brl",
                    y_title="VBP nominal (R$)",
                    value_formatter=lambda v: format_currency_brl(v, compact=True),
                    focus_year=filters.reference_year,
                    height=356,
                )
            else:
                evo_fig = build_line_evolution_chart(
                    historical_df,
                    metric_col="production_quantity_tons",
                    y_title="Produção (t)",
                    value_formatter=lambda v: format_tons(v, compact=True),
                    focus_year=filters.reference_year,
                    height=356,
                )
            render_plotly_chart(evo_fig, key="overview_evo_chart")

    with col_share:
        with st.container(border=True):
            render_card_header(
                "Participação entre culturas",
                f"Distribuição no recorte selecionado ({focus_label}).",
            )
            share_metric = st.segmented_control(
                "Indicador da participação",
                options=["Valor da produção", "Quantidade produzida"],
                default="Valor da produção",
                label_visibility="collapsed",
                key="overview_share_metric",
            )
            if share_metric == "Quantidade produzida":
                share_df = compute_crop_share(focus_df, "production_quantity_tons")
                share_fmt = _format_compact_tons
                center_title = "Volume"
            else:
                share_df = compute_crop_share(focus_df, "production_value_brl")
                share_fmt = _format_compact_brl
                center_title = "VBP nominal"

            donut_fig = build_crop_share_donut_chart(
                share_df,
                value_formatter=share_fmt,
                center_label=center_title,
                height=216,
            )
            render_plotly_chart(donut_fig, key="overview_share_chart")
            render_share_breakdown(share_df, share_fmt)

    # Row 2: Editorial observations right after primary story
    render_section_header(
        "O que os dados mostram",
        "Leitura objetiva calculada sobre os registros filtrados da série.",
    )
    render_insights_row(generate_real_insights(df, filters))

    # Row 3: Crop comparison & productivity
    render_section_header(
        "Comparativo entre soja e milho",
        "Escala anual de produção, rendimento físico e valores médios nominais.",
    )
    col_comp, col_yield = st.columns(2, gap="medium")

    with col_comp:
        with st.container(border=True):
            render_card_header(
                "Comparativo anual de escala",
                "Volume colhido ou VBP nominal por safra.",
            )
            comp_metric = st.segmented_control(
                "Métrica do comparativo",
                options=["Valor da produção (R$)", "Produção (t)"],
                default="Valor da produção (R$)",
                label_visibility="collapsed",
                key="overview_comp_metric",
            )
            if comp_metric == "Produção (t)":
                comp_fig = build_grouped_comparison_chart(
                    historical_df,
                    metric_col="production_quantity_tons",
                    y_title="Produção (t)",
                    value_formatter=lambda v: format_tons(v, compact=True),
                )
            else:
                comp_fig = build_grouped_comparison_chart(
                    historical_df,
                    metric_col="production_value_brl",
                    y_title="VBP nominal (R$)",
                    value_formatter=lambda v: format_currency_brl(v, compact=True),
                )
            render_plotly_chart(comp_fig, key="overview_comp_chart")

    with col_yield:
        with st.container(border=True):
            render_card_header(
                "Produtividade por hectare (t/ha)",
                "Rendimento físico anual por cultura.",
            )
            yield_fig = build_line_evolution_chart(
                historical_df,
                metric_col="yield_tons_per_hectare",
                y_title="Produtividade (t/ha)",
                value_formatter=format_yield_tons_ha,
                focus_year=filters.reference_year,
                height=360,
            )
            render_plotly_chart(yield_fig, key="overview_yield_chart")

    # Row 4: Unit production value (per ton & per hectare)
    col_ton, col_ha = st.columns(2, gap="medium")

    with col_ton:
        with st.container(border=True):
            render_card_header(
                "Valor médio por tonelada (R$/t nominal)",
                "Razão entre VBP nominal e quantidade produzida.",
            )
            ton_fig = build_line_evolution_chart(
                historical_df,
                metric_col="production_value_per_ton_brl",
                y_title="Valor / tonelada (R$)",
                value_formatter=format_currency_brl,
                focus_year=filters.reference_year,
            )
            render_plotly_chart(ton_fig, key="overview_vbp_ton_chart")

    with col_ha:
        with st.container(border=True):
            render_card_header(
                "Valor médio por hectare colhido (R$/ha nominal)",
                "Razão entre VBP nominal e área colhida.",
            )
            ha_fig = build_line_evolution_chart(
                historical_df,
                metric_col="production_value_per_hectare_brl",
                y_title="Valor / hectare (R$)",
                value_formatter=format_currency_brl,
                focus_year=filters.reference_year,
            )
            render_plotly_chart(ha_fig, key="overview_vbp_ha_chart")

    # Row 5: Analytical table
    render_section_header(
        "Detalhamento por safra e cultura",
        "Registros oficiais consolidados com formatação brasileira.",
    )
    render_analytical_table(historical_df)

    render_source_footer(metadata)
