"""Inteligência Econômica page implementation."""

from __future__ import annotations

import html

import pandas as pd
import streamlit as st

from dashboard.components.charts import (
    build_crop_share_donut_chart,
    build_growth_comparison_chart,
    build_line_evolution_chart,
    build_yoy_bar_chart,
    render_plotly_chart,
)
from dashboard.components.filters import render_global_filters
from dashboard.components.kpi_card import (
    build_kpi_card_html,
    render_insights_row,
    render_kpi_cards_grid,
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
from dashboard.components.tables import render_economics_table
from dashboard.services.data_repository import DatasetMetadata
from dashboard.services.formatters import format_currency_brl, format_percent
from dashboard.services.metrics import (
    apply_focus_filters,
    apply_historical_filters,
    compute_crop_share,
    compute_economic_ranking,
    compute_kpi_summary,
    compute_physical_vs_value_growth,
    generate_economic_insights,
)


def _format_compact_brl(value: float) -> str:
    return format_currency_brl(value, compact=True)


def _render_economic_ranking_cards(ranking_df: pd.DataFrame) -> None:
    """Render sanitized nominal economic ranking cards via st.html."""

    if ranking_df.empty:
        return

    items: list[str] = []
    for _, row in ranking_df.iterrows():
        color = html.escape(str(row["color"]))
        name = html.escape(str(row["short_name"]))
        swatch_cls = (
            "ag-swatch-diamond"
            if str(row["short_name"]) == "Milho"
            else "ag-swatch-circle"
        )
        rank_num = int(row["rank"])
        vbp_fmt = html.escape(
            format_currency_brl(row["production_value_brl"], compact=True)
        )
        share_fmt = html.escape(format_percent(row["share_pct"]))
        vbp_ton_fmt = html.escape(
            format_currency_brl(row["production_value_per_ton_brl"])
        )
        vbp_ha_fmt = html.escape(
            format_currency_brl(row["production_value_per_hectare_brl"])
        )

        items.append(
            '<div class="ag-rank-card">'
            '<div class="ag-rank-head">'
            '<span class="ag-rank-title">'
            f'<span class="{swatch_cls}" style="background:{color};"></span>'
            f"{name}"
            "</span>"
            f'<span class="ag-rank-badge">{rank_num}º · {share_fmt}</span>'
            "</div>"
            '<div class="ag-rank-metrics">'
            f"<div><span>VBP nominal</span><strong>{vbp_fmt}</strong></div>"
            f"<div><span>Valor / tonelada</span><strong>{vbp_ton_fmt}</strong></div>"
            f"<div><span>Valor / hectare</span><strong>{vbp_ha_fmt}</strong></div>"
            "</div>"
            "</div>"
        )

    st.html(
        f'<div class="ag-rank-list">{"".join(items)}</div>',
        width="stretch",
        unsafe_allow_javascript=False,
    )


def render_economics_page(df: pd.DataFrame, metadata: DatasetMetadata) -> None:
    """Render the Inteligência Econômica page strictly with nominal Gold metrics."""

    render_page_header(
        title="Valor da produção e indicadores econômicos",
        subtitle=(
            "Valor Bruto da Produção (VBP nominal), valor médio por tonelada "
            "e por hectare colhido para soja e milho em Goiás."
        ),
        metadata=metadata,
        breadcrumb="Inteligência econômica",
    )

    filters = render_global_filters(
        df,
        page_key="economics",
        show_historical_range=True,
    )

    if not filters.selected_crops:
        render_empty_state(
            title="Nenhuma cultura selecionada",
            description=(
                "Selecione ao menos uma cultura nos filtros acima ou clique em "
                "Restaurar para visualizar os indicadores econômicos."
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
    ranking_df = compute_economic_ranking(focus_df)
    leader_row = ranking_df.iloc[0] if not ranking_df.empty else None

    vbp_ton_yoy = None
    if len(focus_df) == 1:
        raw_ton_yoy = focus_df.iloc[0]["production_value_per_ton_yoy_pct"]
        if not pd.isna(raw_ton_yoy):
            vbp_ton_yoy = float(raw_ton_yoy)

    leader_value = str(leader_row["short_name"]) if leader_row is not None else "—"
    leader_context = (
        f"{format_percent(leader_row['share_pct'])} do VBP nominal no recorte"
        if leader_row is not None
        else "Sem dados no recorte"
    )

    kpi_cards = [
        build_kpi_card_html(
            label="Valor nominal da produção (VBP)",
            value=format_currency_brl(summary.production_value_brl, compact=True),
            context="Em R$ correntes, sem ajuste de inflação",
            delta_value=summary.production_value_yoy_pct,
            delta_reference=summary.yoy_reference_label,
            hero=True,
        ),
        build_kpi_card_html(
            label="Valor médio por tonelada",
            value=format_currency_brl(summary.production_value_per_ton_brl),
            context="VBP ÷ toneladas (não equivale à cotação)",
            delta_value=vbp_ton_yoy,
            delta_reference=(
                summary.yoy_reference_label if vbp_ton_yoy is not None else None
            ),
            show_delta=vbp_ton_yoy is not None,
        ),
        build_kpi_card_html(
            label="Valor médio por hectare",
            value=format_currency_brl(summary.production_value_per_hectare_brl),
            context="VBP ÷ área colhida (valor nominal)",
            show_delta=False,
        ),
        build_kpi_card_html(
            label="Maior participação no VBP",
            value=leader_value,
            context=leader_context,
            show_delta=False,
        ),
    ]
    render_kpi_cards_grid(kpi_cards)

    render_methodology_notice(
        "Os valores monetários estão em reais nominais (R$ correntes do IBGE PAM). "
        "O VBP não representa receita líquida, lucro ou margem por não deduzir "
        "custos de produção, e o valor médio por tonelada não é cotação diária."
    )

    focus_label = (
        f"Safra {filters.reference_year}"
        if filters.reference_year is not None
        else f"Acumulado {filters.year_range[0]}–{filters.year_range[1]}"
    )

    # Row 1: Historical economic evolution & share
    col_evo, col_share = st.columns([7, 5], gap="medium")

    with col_evo:
        with st.container(border=True):
            render_card_header(
                "Trajetória do valor da produção",
                "Série anual em reais correntes por cultura.",
            )
            econ_metric = st.segmented_control(
                "Indicador econômico",
                options=[
                    "VBP nominal (R$)",
                    "Valor / tonelada (R$/t)",
                    "Valor / hectare (R$/ha)",
                ],
                default="VBP nominal (R$)",
                label_visibility="collapsed",
                key="econ_evo_metric",
            )
            if econ_metric == "Valor / tonelada (R$/t)":
                evo_fig = build_line_evolution_chart(
                    historical_df,
                    metric_col="production_value_per_ton_brl",
                    y_title="Valor / tonelada (R$)",
                    value_formatter=format_currency_brl,
                    focus_year=filters.reference_year,
                    height=356,
                )
            elif econ_metric == "Valor / hectare (R$/ha)":
                evo_fig = build_line_evolution_chart(
                    historical_df,
                    metric_col="production_value_per_hectare_brl",
                    y_title="Valor / hectare (R$)",
                    value_formatter=format_currency_brl,
                    focus_year=filters.reference_year,
                    height=356,
                )
            else:
                evo_fig = build_line_evolution_chart(
                    historical_df,
                    metric_col="production_value_brl",
                    y_title="VBP nominal (R$)",
                    value_formatter=lambda v: format_currency_brl(v, compact=True),
                    focus_year=filters.reference_year,
                    height=356,
                )
            render_plotly_chart(evo_fig, key="econ_evo_chart")

    with col_share:
        with st.container(border=True):
            render_card_header(
                "Participação no valor da produção",
                f"Distribuição do VBP nominal ({focus_label}).",
            )
            share_df = compute_crop_share(focus_df, "production_value_brl")
            donut_fig = build_crop_share_donut_chart(
                share_df,
                value_formatter=_format_compact_brl,
                center_label="VBP nominal",
                height=248,
            )
            render_plotly_chart(donut_fig, key="econ_share_chart")
            render_share_breakdown(share_df, _format_compact_brl)

    # Row 2: Ranking & annual variations
    render_section_header(
        "Ranking e variações anuais",
        "Ordenação pelo valor nominal no foco e variações ano a ano da série.",
    )
    col_rank, col_yoy = st.columns([5, 7], gap="medium")

    with col_rank:
        with st.container(border=True):
            render_card_header(
                "Ranking por cultura",
                f"Valores ponderados ({focus_label}).",
            )
            _render_economic_ranking_cards(ranking_df)

    with col_yoy:
        with st.container(border=True):
            render_card_header(
                "Variação anual do valor nominal (%)",
                "Comparação ano contra ano (2020 sem base anterior).",
            )
            yoy_metric = st.segmented_control(
                "Métrica de variação",
                options=["VBP nominal (%)", "Valor por tonelada (%)"],
                default="VBP nominal (%)",
                label_visibility="collapsed",
                key="econ_yoy_metric",
            )
            col_name = (
                "production_value_per_ton_yoy_pct"
                if yoy_metric == "Valor por tonelada (%)"
                else "production_value_yoy_pct"
            )
            yoy_fig = build_yoy_bar_chart(
                historical_df,
                metric_col=col_name,
                y_title="Variação anual (%)",
                height=300,
            )
            render_plotly_chart(yoy_fig, key="econ_yoy_chart")

    # Row 3: Physical production vs nominal VBP growth
    render_section_header(
        "Produção física comparada ao valor nominal",
        (
            "Variação percentual anual do volume colhido e do VBP nominal "
            "(leitura descritiva, sem atribuir causalidade entre preços e oferta)."
        ),
    )
    with st.container(border=True):
        growth_df = compute_physical_vs_value_growth(df, filters)
        growth_fig = build_growth_comparison_chart(growth_df, height=320)
        render_plotly_chart(growth_fig, key="econ_growth_comparison_chart")

    # Row 4: Observations
    render_section_header(
        "O que os dados mostram",
        "Síntese objetiva dos indicadores nominais no período selecionado.",
    )
    render_insights_row(generate_economic_insights(df, filters))

    # Row 5: Economic table
    render_section_header(
        "Tabela detalhada de valores nominais",
        "Valores brutos e médias por tonelada e por hectare em R$ correntes.",
    )
    render_economics_table(historical_df)

    render_source_footer(metadata)
