"""Sobre o Projeto page implementation."""

from __future__ import annotations

import html

import pandas as pd
import streamlit as st

from dashboard.components.layout import (
    render_page_header,
    render_section_header,
    render_source_footer,
)
from dashboard.config import OFFICIAL_SOURCE_LABEL, ROADMAP_MODULES
from dashboard.services.data_repository import DatasetMetadata

_OVERVIEW_CARDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "Objetivo e problema de negócio",
        (
            "Organizar estatísticas públicas da produção agrícola em uma base "
            "única, auditável e pronta para consulta analítica.",
            "Reunir séries históricas de volume colhido, área plantada, área "
            "colhida e valor bruto da produção (VBP) sem consolidações manuais.",
            "Estruturar um fluxo completo de engenharia de dados com camadas "
            "governadas até a entrega ao usuário final.",
        ),
    ),
    (
        "Escopo geográfico, temporal e fontes",
        (
            "Território coberto: Estado de Goiás (UF 52).",
            "Culturas analisadas: Soja (em grão) [40124] e Milho (em grão) [40122].",
            "Período histórico validado: safras de 2020 a 2024 (grão anual).",
            f"Fonte oficial ativa: {OFFICIAL_SOURCE_LABEL}.",
        ),
    ),
    (
        "Arquitetura e metodologia",
        (
            "Pipelines em arquitetura Medallion (Bronze → Silver → Gold) sobre "
            "Delta Lake, orquestrados via Databricks Jobs.",
            "Conversão de unidades na Gold (Mil R$ → R$ correntes) e chave "
            "determinística em SHA-256 para cada registro.",
            "Produtividade e valores médios agregados calculados sempre de forma "
            "ponderada pela área colhida ou pelo volume produzido.",
        ),
    ),
    (
        "Tecnologias utilizadas",
        (
            "Ingestão e processamento: Python 3.13, Requests, PySpark e Delta Lake.",
            "Plataforma e governança: Databricks Free Edition, Unity Catalog e Jobs.",
            "Visualização e consultas: Streamlit, Plotly, Pandas e Databricks SQL.",
            "Qualidade e versionamento: Pytest, Ruff, Git e GitHub.",
        ),
    ),
)

_LIMITATIONS_LIST: tuple[str, ...] = (
    "Recorte atual limitado ao estado de Goiás, culturas soja e milho, no "
    "período de 2020 a 2024.",
    "Valores monetários do VBP em reais nominais correntes, sem correção "
    "inflacionária por IPCA ou IGP.",
    "Valor Bruto da Produção (VBP) não equivale a lucro líquido nem margem, "
    "pois não contempla custos operacionais, insumos ou frete.",
    "Valor médio por tonelada resulta da divisão do VBP pelo volume anual e "
    "não substitui cotações diárias de mercado físico ou futuro.",
    "Dados em nível estadual não capturam variações entre municípios ou regiões.",
)


def _render_cards_grid(cards: tuple[tuple[str, tuple[str, ...]], ...]) -> str:
    """Build sanitized HTML card grid for project documentation."""

    blocks: list[str] = []
    for title, bullets in cards:
        lis = "".join(f"<li>{html.escape(item)}</li>" for item in bullets)
        blocks.append(
            '<div class="ag-info-card">'
            f'<div class="ag-info-title">{html.escape(title)}</div>'
            f'<ul class="ag-info-list">{lis}</ul>'
            "</div>"
        )
    return f'<div class="ag-info-grid">{"".join(blocks)}</div>'


def render_about_page(
    df: pd.DataFrame | None,
    metadata: DatasetMetadata | None,
) -> None:
    """Render Sobre o Projeto page cleanly even if data source is offline."""

    del df
    render_page_header(
        title="Sobre o AgroData Intelligence",
        subtitle=(
            "Contexto de negócio, metodologia de cálculo, arquitetura de dados "
            "e limites do escopo atual para soja e milho em Goiás."
        ),
        metadata=metadata,
        breadcrumb="Sobre o projeto",
    )

    st.html(
        _render_cards_grid(_OVERVIEW_CARDS),
        width="stretch",
        unsafe_allow_javascript=False,
    )

    render_section_header(
        "Limitações atuais e critérios de leitura",
        "Pontos essenciais para interpretar corretamente os números apresentados.",
    )
    lim_items = "".join(f"<li>{html.escape(item)}</li>" for item in _LIMITATIONS_LIST)
    st.html(
        (
            '<div class="ag-info-card">'
            '<div class="ag-info-title">Limites do escopo atual</div>'
            f'<ul class="ag-info-list">{lim_items}</ul>'
            "</div>"
        ),
        width="stretch",
        unsafe_allow_javascript=False,
    )

    render_section_header(
        "Próximas funcionalidades",
        "Frentes previstas após novas integrações (ainda sem dados conectados).",
    )
    roadmap_cards = []
    for title, planned_source, desc in ROADMAP_MODULES:
        roadmap_cards.append(
            '<div class="ag-info-card">'
            '<div class="ag-rank-head" style="margin-bottom:6px;">'
            f'<span class="ag-info-title" style="margin:0;">{html.escape(title)}</span>'
            '<span class="ag-roadmap-badge">Planejado</span>'
            "</div>"
            f'<div class="ag-info-body"><strong>Fonte prevista:</strong> '
            f"{html.escape(planned_source)}<br>{html.escape(desc)}</div>"
            "</div>"
        )
    st.html(
        f'<div class="ag-info-grid">{"".join(roadmap_cards)}</div>',
        width="stretch",
        unsafe_allow_javascript=False,
    )

    render_source_footer(metadata)
