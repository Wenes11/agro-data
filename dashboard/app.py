"""AgroData Intelligence — Streamlit entrypoint."""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dashboard.components.layout import (  # noqa: E402
    inject_styles,
    render_error_state,
    render_sidebar_footer,
    render_sidebar_logo,
)
from dashboard.config import APP_TITLE  # noqa: E402
from dashboard.services.data_repository import (  # noqa: E402
    DatasetMetadata,
    clear_gold_cache,
    load_gold_dataset,
)
from dashboard.services.databricks_client import DataSourceError  # noqa: E402
from dashboard.views.about import render_about_page  # noqa: E402
from dashboard.views.economics import render_economics_page  # noqa: E402
from dashboard.views.governance import render_governance_page  # noqa: E402
from dashboard.views.overview import render_overview_page  # noqa: E402
from dashboard.views.production import render_production_page  # noqa: E402

logger = logging.getLogger(__name__)


def _refresh_gold_data() -> None:
    """Clear cached Gold query and trigger clean rerun."""

    clear_gold_cache()
    st.rerun()


def _load_data_safely():
    """Load Gold dataset once per cache window with sanitized error handling."""

    with st.spinner("Consultando base analítica (camada Gold)..."):
        try:
            df, metadata = load_gold_dataset()
            return df, metadata, None
        except DataSourceError as exc:
            return None, None, str(exc)
        except Exception as exc:
            logger.warning(
                "Unexpected load failure: category=%s",
                type(exc).__name__,
            )
            return (
                None,
                None,
                "Não foi possível carregar os dados analíticos no momento.",
            )


def _render_guarded(render_callable) -> None:
    """Execute a page renderer behind a sanitized error boundary."""

    try:
        render_callable()
    except Exception as exc:
        logger.warning(
            "View render failed: category=%s",
            type(exc).__name__,
        )
        render_error_state(
            title="Não foi possível exibir esta visualização",
            message=(
                "Ocorreu uma inconsistência ao montar os componentes da página. "
                "Tente atualizar os dados ou restaurar os filtros."
            ),
            on_retry=_refresh_gold_data,
        )


def _render_data_page(
    renderer,
    df,
    metadata: DatasetMetadata | None,
    error_message: str | None,
) -> None:
    """Dispatch data-dependent view or render sanitized unavailability state."""

    if error_message is not None or df is None or metadata is None:
        render_error_state(
            title="Base analítica temporariamente indisponível",
            message=(
                error_message
                or "Não foi possível consultar a camada Gold no momento."
            ),
            on_retry=_refresh_gold_data,
        )
        return

    _render_guarded(lambda: renderer(df, metadata))


def main() -> None:
    """Configure page, navigation, shared chrome, and active route."""

    st.set_page_config(
        page_title=APP_TITLE,
        page_icon=":material/monitoring:",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    inject_styles()
    render_sidebar_logo()

    df, metadata, error_message = _load_data_safely()

    overview_page = st.Page(
        lambda: _render_data_page(
            render_overview_page, df, metadata, error_message
        ),
        title="Visão geral",
        icon=":material/monitoring:",
        url_path="visao-geral",
        default=True,
    )
    production_page = st.Page(
        lambda: _render_data_page(
            render_production_page, df, metadata, error_message
        ),
        title="Produção agrícola",
        icon=":material/agriculture:",
        url_path="producao-agricola",
    )
    economics_page = st.Page(
        lambda: _render_data_page(
            render_economics_page, df, metadata, error_message
        ),
        title="Inteligência econômica",
        icon=":material/payments:",
        url_path="inteligencia-economica",
    )
    governance_page = st.Page(
        lambda: _render_data_page(
            render_governance_page, df, metadata, error_message
        ),
        title="Governança de dados",
        icon=":material/verified_user:",
        url_path="governanca-dados",
    )
    about_page = st.Page(
        lambda: _render_guarded(lambda: render_about_page(df, metadata)),
        title="Sobre o projeto",
        icon=":material/info:",
        url_path="sobre-projeto",
    )

    selected_page = st.navigation(
        {
            "Análises": [overview_page, production_page, economics_page],
            "Sobre e metodologia": [governance_page, about_page],
        }
    )
    render_sidebar_footer(metadata, on_refresh=_refresh_gold_data)
    selected_page.run()


if __name__ == "__main__":
    main()
