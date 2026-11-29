"""Governança de Dados page implementation."""

from __future__ import annotations

import html

import pandas as pd
import streamlit as st

from dashboard.components.kpi_card import build_kpi_card_html, render_kpi_cards_grid
from dashboard.components.layout import (
    render_methodology_notice,
    render_page_header,
    render_section_header,
    render_source_footer,
)
from dashboard.config import OFFICIAL_SOURCE_LABEL
from dashboard.services.data_repository import DatasetMetadata
from dashboard.services.formatters import format_brasilia_timestamp
from dashboard.services.metrics import compute_gold_quality_checks

_MEDALLION_STAGES: tuple[tuple[str, str, str, str, bool], ...] = (
    (
        "01 · Fonte oficial",
        "IBGE SIDRA API",
        "Extração da tabela PAM 5457 (Goiás, soja e milho, 2020–2024) em JSON "
        "com validação de schema.",
        "Python · HTTP Client",
        False,
    ),
    (
        "02 · Camada Bronze",
        "Ingestão bruta",
        "Persistência estruturada e versionada com metadados de ingestão, "
        "checksum e chave de negócio.",
        "agro_data.bronze.ibge_production",
        False,
    ),
    (
        "03 · Camada Silver",
        "Limpeza e contrato",
        "Tipagem decimal, padronização de dimensões, deduplicação determinística "
        "e gate de qualidade.",
        "agro_data.silver.ibge_production",
        False,
    ),
    (
        "04 · Camada Gold",
        "Modelo analítico",
        "Pivot por grão único, conversão Mil R$ → R$, KPIs ponderados, YoY e "
        "linhagem SHA-256 via MERGE.",
        "agro_data.gold.fact_agricultural_production",
        False,
    ),
    (
        "05 · Camada de Consumo",
        "Aplicação analítica",
        "Leitura estrita via Databricks SQL com cache em memória e validação "
        "de contrato na entrada.",
        "Streamlit · Plotly · Pandas",
        True,
    ),
)

_GOVERNANCE_PILLARS: tuple[tuple[str, str], ...] = (
    (
        "Fonte oficial (IBGE SIDRA)",
        "Os dados provêm exclusivamente da Pesquisa Agrícola Municipal (PAM, "
        "tabela 5457) do IBGE, sem mistura com estimativas sintéticas.",
    ),
    (
        "Unity Catalog e menor privilégio",
        "Catálogo governado em agro_data (bronze, silver, gold). A aplicação "
        "possui permissão restrita apenas à leitura da tabela Gold.",
    ),
    (
        "Delta Lake e processamento incremental",
        "Persistência ACID com MERGE condicional orientado à detecção de "
        "mudanças, evitando commits vazios e preservando o histórico Delta.",
    ),
    (
        "Idempotência e orquestração",
        "Pipelines determinísticos orquestrados em Databricks Jobs (Bronze → "
        "Silver → Gold) com controle de versão upstream e suporte a dry-run.",
    ),
    (
        "Rastreabilidade e qualidade",
        "Cada linha Gold registra _gold_business_key (SHA-256), _source_table, "
        "_silver_version e _gold_loaded_at após validação de qualidade.",
    ),
    (
        "Versionamento e segurança",
        "Código versionado em Git/GitHub (branch feature/analytics-dashboard), "
        "credenciais isoladas do repositório e aderência aos princípios da LGPD.",
    ),
)

_HISTORICAL_EVIDENCE: tuple[dict[str, str], ...] = (
    {
        "Camada / Etapa": "Bronze (agro_data.bronze.ibge_production)",
        "Evidência validada": "200 registros · 4 execuções de ingestão · Delta v6",
        "Observação": "Registro histórico da validação do pipeline",
    },
    {
        "Camada / Etapa": "Silver (agro_data.silver.ibge_production)",
        "Evidência validada": "50 registros · Delta v4",
        "Observação": "Registro histórico após limpeza e deduplicação",
    },
    {
        "Camada / Etapa": "Gold (agro_data.gold.fact_agricultural_production)",
        "Evidência validada": "10 registros · 27 colunas · Delta v3",
        "Observação": "Grão único território × ano × cultura",
    },
    {
        "Camada / Etapa": "Orquestração Databricks Jobs",
        "Evidência validada": "Fluxo Bronze → Silver → Gold validado",
        "Observação": "Validação de execução encadeada",
    },
    {
        "Camada / Etapa": "Teste de Idempotência",
        "Evidência validada": "Concluído com sucesso (sem duplicidades)",
        "Observação": "Reprocessamento controlado sem alteração indevida",
    },
)


def _render_medallion_flow_html() -> str:
    """Build sanitized HTML flow cards for the Medallion pipeline."""

    cards: list[str] = []
    for step_num, title, desc, tech, is_accent in _MEDALLION_STAGES:
        cls = (
            "ag-pipeline-step ag-pipeline-step-accent"
            if is_accent
            else "ag-pipeline-step"
        )
        cards.append(
            f'<div class="{cls}">'
            f'<div class="ag-pipeline-num">{html.escape(step_num)}</div>'
            f'<div class="ag-pipeline-title">{html.escape(title)}</div>'
            f'<div class="ag-pipeline-desc">{html.escape(desc)}</div>'
            f'<div class="ag-pipeline-tech">{html.escape(tech)}</div>'
            "</div>"
        )
    return f'<div class="ag-pipeline-grid">{"".join(cards)}</div>'


def _render_pillars_html() -> str:
    """Build sanitized HTML cards for data engineering & governance pillars."""

    cards = [
        (
            '<div class="ag-info-card">'
            f'<div class="ag-info-title">{html.escape(title)}</div>'
            f'<div class="ag-info-body">{html.escape(body)}</div>'
            "</div>"
        )
        for title, body in _GOVERNANCE_PILLARS
    ]
    return f'<div class="ag-info-grid">{"".join(cards)}</div>'


def render_governance_page(df: pd.DataFrame, metadata: DatasetMetadata) -> None:
    """Render Governança de Dados distinguishing live Gold metadata vs static docs."""

    render_page_header(
        title="Governança e engenharia de dados",
        subtitle=(
            "Arquitetura Medallion, linhagem, regras de qualidade e separação "
            "entre metadados dinâmicos da Gold e documentação técnica."
        ),
        metadata=metadata,
        breadcrumb="Governança de dados",
    )

    # 1. Dynamic metadata read directly from Gold
    st.html(
        '<div class="ag-tag-row">'
        '<span class="ag-tag-dynamic">Metadados dinâmicos · Leitura da Gold</span>'
        "</div>",
        width="stretch",
        unsafe_allow_javascript=False,
    )
    render_section_header(
        "Estado atual da camada Gold consultada",
        (
            f"Metadados lidos diretamente de {metadata.table_name} "
            f"(fonte {OFFICIAL_SOURCE_LABEL})."
        ),
    )

    silver_str = (
        f"Versão {metadata.latest_silver_version}"
        if metadata.latest_silver_version is not None
        else "—"
    )
    kpi_cards = [
        build_kpi_card_html(
            label="Contrato Gold ativo",
            value=f"{metadata.row_count} registros",
            context=f"{metadata.column_count} colunas validadas",
            show_delta=False,
        ),
        build_kpi_card_html(
            label="Linhagem Silver (Gold)",
            value=silver_str,
            context=metadata.source_table or "agro_data.silver.ibge_production",
            show_delta=False,
        ),
        build_kpi_card_html(
            label="Atualização dos dados",
            value=format_brasilia_timestamp(metadata.latest_gold_loaded_at),
            context="Campo _gold_loaded_at (UTC armazenado)",
            show_delta=False,
        ),
        build_kpi_card_html(
            label="Acesso e cache da tela",
            value=f"TTL {metadata.cache_ttl_seconds}s",
            context=f"Leitura: {format_brasilia_timestamp(metadata.fetched_at_utc)}",
            show_delta=False,
        ),
    ]
    render_kpi_cards_grid(kpi_cards)

    quality_rows = compute_gold_quality_checks(df)
    with st.container(border=True):
        st.markdown("##### Verificações de qualidade em leitura (camada Gold)")
        st.dataframe(
            pd.DataFrame(quality_rows),
            width="stretch",
            hide_index=True,
        )

    # 2. Static Medallion architecture & engineering documentation
    st.html(
        '<div class="ag-tag-row" style="margin-top: 18px;">'
        '<span class="ag-tag-static">Documentação estática da arquitetura</span>'
        "</div>",
        width="stretch",
        unsafe_allow_javascript=False,
    )
    render_section_header(
        "Arquitetura Medallion e fluxo de dados",
        "Da ingestão oficial no IBGE SIDRA até a camada de consumo analítico.",
    )
    st.html(
        _render_medallion_flow_html(),
        width="stretch",
        unsafe_allow_javascript=False,
    )
    st.html(
        _render_pillars_html(),
        width="stretch",
        unsafe_allow_javascript=False,
    )

    # 3. Static historical validation evidence (explicitly NOT live monitoring)
    st.html(
        '<div class="ag-tag-row" style="margin-top: 18px;">'
        '<span class="ag-tag-static">Evidências históricas de validação</span>'
        "</div>",
        width="stretch",
        unsafe_allow_javascript=False,
    )
    render_section_header(
        "Histórico consolidado das validações de engenharia",
        "Resultados registrados durante a homologação dos pipelines.",
    )
    render_methodology_notice(
        "Os números abaixo registram evidências históricas da validação dos "
        "pipelines e não representam monitoramento em tempo real de Bronze, "
        "Silver ou Databricks Jobs. A aplicação consulta exclusivamente a Gold."
    )
    with st.container(border=True):
        st.dataframe(
            pd.DataFrame(_HISTORICAL_EVIDENCE),
            width="stretch",
            hide_index=True,
        )

    render_source_footer(metadata)
