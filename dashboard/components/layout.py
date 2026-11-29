"""Layout, branding, headers, feedback states, and source attribution components."""

from __future__ import annotations

import html
from collections.abc import Callable
from pathlib import Path

import streamlit as st

from dashboard.config import (
    APP_TITLE,
    OFFICIAL_SOURCE_LABEL,
    ROADMAP_MODULES,
)
from dashboard.services.data_repository import DatasetMetadata
from dashboard.services.formatters import format_brasilia_timestamp

ASSETS_DIR = Path(__file__).resolve().parents[1] / "assets"
STYLES_PATH = ASSETS_DIR / "styles.css"
LOGO_PATH = ASSETS_DIR / "logo.svg"


def inject_styles() -> None:
    """Inject custom design system stylesheet safely."""

    if STYLES_PATH.is_file():
        css = STYLES_PATH.read_text(encoding="utf-8")
        st.markdown(f"<style>{css}</style>", unsafe_allow_html=True)


def render_sidebar_logo() -> None:
    """Place the vector brand mark at the top of the sidebar above navigation."""

    if LOGO_PATH.is_file():
        st.logo(str(LOGO_PATH), size="medium")


def render_sidebar_footer(
    metadata: DatasetMetadata | None,
    *,
    on_refresh: Callable[[], None] | None = None,
) -> None:
    """Render concise official source attribution and collapsible secondary info."""

    with st.sidebar:
        st.markdown(
            '<div class="ag-sidebar-section-label">Fonte oficial</div>',
            unsafe_allow_html=True,
        )

        if metadata is not None:
            period_label = f"{metadata.min_year}–{metadata.max_year}"
            summary_html = (
                f"<strong>{html.escape(OFFICIAL_SOURCE_LABEL)}</strong><br>"
                f"{html.escape(metadata.territory_name)} · {period_label}"
            )
        else:
            summary_html = (
                f"<strong>{html.escape(OFFICIAL_SOURCE_LABEL)}</strong><br>"
                "Base de dados indisponível no momento."
            )

        st.markdown(
            f'<div class="ag-sidebar-card">{summary_html}</div>',
            unsafe_allow_html=True,
        )

        if on_refresh is not None:
            if st.button(
                "Atualizar dados",
                icon=":material/refresh:",
                width="stretch",
                key="sidebar_refresh_gold",
            ):
                on_refresh()

        if metadata is not None:
            with st.expander("Detalhes da fonte", expanded=False):
                silver_label = (
                    f"v{metadata.latest_silver_version}"
                    if metadata.latest_silver_version is not None
                    else "—"
                )
                data_updated = format_brasilia_timestamp(
                    metadata.latest_gold_loaded_at
                )
                ui_loaded = format_brasilia_timestamp(metadata.fetched_at_utc)
                st.markdown(
                    (
                        '<div class="ag-tech-meta">'
                        "<strong>Camada:</strong> Gold "
                        f"(Silver {html.escape(silver_label)})<br>"
                        f"<strong>Atualização dos dados:</strong> "
                        f"{html.escape(data_updated)}<br>"
                        f"<strong>Leitura da tela:</strong> "
                        f"{html.escape(ui_loaded)}<br>"
                        f"<strong>Cache:</strong> {metadata.cache_ttl_seconds}s "
                        "em memória (somente leitura)"
                        "</div>"
                    ),
                    unsafe_allow_html=True,
                )

        with st.expander("Próximas funcionalidades", expanded=False):
            roadmap_items = "".join(
                (
                    '<div class="ag-roadmap-item">'
                    f"<span>{html.escape(title)}</span>"
                    '<span class="ag-roadmap-badge">Planejado</span>'
                    "</div>"
                )
                for title, _, _ in ROADMAP_MODULES
            )
            st.markdown(
                f'<div class="ag-roadmap-list">{roadmap_items}</div>',
                unsafe_allow_html=True,
            )


def render_page_header(
    title: str,
    subtitle: str,
    metadata: DatasetMetadata | None,
    *,
    breadcrumb: str | None = None,
) -> None:
    """Render editorial page header with breadcrumb, scope tag, and metadata line."""

    crumb_label = breadcrumb or title

    if metadata is not None:
        scope_text = (
            f"{metadata.territory_name} · {metadata.min_year}–{metadata.max_year}"
        )
        data_updated_str = format_brasilia_timestamp(metadata.latest_gold_loaded_at)
        ui_loaded_str = format_brasilia_timestamp(metadata.fetched_at_utc)
        origin_esc = html.escape(OFFICIAL_SOURCE_LABEL)
        meta_line_html = (
            f"<span><strong>Fonte:</strong> {origin_esc}</span>"
            '<span class="ag-meta-sep">•</span>'
            f"<span><strong>Dados atualizados:</strong> "
            f"{html.escape(data_updated_str)}</span>"
            '<span class="ag-meta-sep">•</span>'
            f"<span><strong>Tela carregada:</strong> "
            f"{html.escape(ui_loaded_str)}</span>"
        )
    else:
        scope_text = "Goiás (UF 52)"
        origin_esc = html.escape(OFFICIAL_SOURCE_LABEL)
        meta_line_html = (
            f"<span><strong>Fonte:</strong> {origin_esc}</span>"
            '<span class="ag-meta-sep">•</span>'
            "<span>Base analítica indisponível no momento</span>"
        )

    st.html(
        (
            '<div class="ag-header-wrap">'
            '<div class="ag-breadcrumb">'
            f"<span>{html.escape(APP_TITLE)}</span>"
            '<span class="ag-breadcrumb-sep">/</span>'
            f'<span class="ag-breadcrumb-current">{html.escape(crumb_label)}</span>'
            "</div>"
            '<div class="ag-header">'
            "<div>"
            f'<h1 class="ag-header-title">{html.escape(title)}</h1>'
            f'<div class="ag-header-subtitle">{html.escape(subtitle)}</div>'
            "</div>"
            f'<span class="ag-scope-badge">{html.escape(scope_text)}</span>'
            "</div>"
            f'<div class="ag-meta-line">{meta_line_html}</div>'
            "</div>"
        ),
        width="stretch",
        unsafe_allow_javascript=False,
    )


def render_section_header(title: str, subtitle: str | None = None) -> None:
    """Render a consistent section header."""

    sub_html = (
        f'<div class="ag-section-subtitle">{html.escape(subtitle)}</div>'
        if subtitle
        else ""
    )
    st.html(
        (
            '<div class="ag-section-header">'
            f'<h2 class="ag-section-title">{html.escape(title)}</h2>'
            f"{sub_html}"
            "</div>"
        ),
        width="stretch",
        unsafe_allow_javascript=False,
    )


def render_card_header(title: str, subtitle: str | None = None) -> None:
    """Render compact title and subtitle inside a bordered card container."""

    sub_html = (
        f'<div class="ag-card-subtitle">{html.escape(subtitle)}</div>'
        if subtitle
        else ""
    )
    st.html(
        f'<div class="ag-card-title">{html.escape(title)}</div>{sub_html}',
        width="stretch",
        unsafe_allow_javascript=False,
    )


def render_methodology_notice(text: str) -> None:
    """Render an understated editorial methodology footnote."""

    st.html(
        f'<div class="ag-footnote"><strong>Nota metodológica:</strong> '
        f"{html.escape(text)}</div>",
        width="stretch",
        unsafe_allow_javascript=False,
    )


def render_empty_state(title: str, description: str) -> None:
    """Render a clear empty state when filters return no records."""

    st.html(
        (
            '<div class="ag-state-box">'
            f'<div class="ag-state-title">{html.escape(title)}</div>'
            f'<div class="ag-state-body">{html.escape(description)}</div>'
            "</div>"
        ),
        width="stretch",
        unsafe_allow_javascript=False,
    )


def render_error_state(
    title: str,
    message: str,
    *,
    on_retry: Callable[[], None] | None = None,
) -> None:
    """Render a sanitized error panel without exposing secrets or stack traces."""

    st.html(
        (
            '<div class="ag-state-box ag-state-error">'
            f'<div class="ag-state-title">{html.escape(title)}</div>'
            f'<div class="ag-state-body">{html.escape(message)}</div>'
            "</div>"
        ),
        width="stretch",
        unsafe_allow_javascript=False,
    )
    if on_retry is not None:
        if st.button(
            "Tentar novamente",
            icon=":material/refresh:",
            key="error_retry_gold",
        ):
            on_retry()


def render_source_footer(metadata: DatasetMetadata | None) -> None:
    """Render standardized footer identifying official data source and scope."""

    if metadata is not None:
        left = (
            f"<strong>Fonte oficial:</strong> {html.escape(OFFICIAL_SOURCE_LABEL)} · "
            f"<strong>Base Gold:</strong> <code>{html.escape(metadata.table_name)}"
            f"</code> · "
            f"<strong>Registros:</strong> {metadata.row_count} "
            f"({metadata.min_year}–{metadata.max_year})"
        )
        data_ts = html.escape(
            format_brasilia_timestamp(metadata.latest_gold_loaded_at)
        )
        ui_ts = html.escape(format_brasilia_timestamp(metadata.fetched_at_utc))
        right = (
            f"<strong>Dados atualizados:</strong> {data_ts} · "
            f"<strong>Tela carregada:</strong> {ui_ts} · "
            "Valores nominais (R$ correntes)"
        )
    else:
        left = (
            f"<strong>Fonte oficial:</strong> {html.escape(OFFICIAL_SOURCE_LABEL)}"
        )
        right = "Valores monetários nominais (R$ correntes)"

    st.html(
        f'<div class="ag-footer"><div>{left}</div><div>{right}</div></div>',
        width="stretch",
        unsafe_allow_javascript=False,
    )
