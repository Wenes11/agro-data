"""Synchronized global filter bar decoupling canonical state from widget keys."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from dashboard.services.metrics import (
    FilterState,
    get_default_filter_state,
    sort_crop_names,
)

CANONICAL_YEAR_KEY = "agro_canonical_reference_year"
CANONICAL_CROPS_KEY = "agro_canonical_selected_crops"
CANONICAL_RANGE_KEY = "agro_canonical_year_range"
ACTIVE_PAGE_KEY = "agro_filters_active_page"


def _widget_keys(page_key: str) -> tuple[str, str, str]:
    """Return page-scoped Streamlit widget keys."""

    return (
        f"agro_w_{page_key}_year",
        f"agro_w_{page_key}_crops",
        f"agro_w_{page_key}_range",
    )


def validate_canonical_filter_state(
    df: pd.DataFrame,
    current: FilterState | None,
) -> tuple[FilterState, bool]:
    """Validate and normalize filter state against current dataset bounds."""

    if df.empty:
        empty_state = FilterState(
            reference_year=None,
            selected_crops=(),
            year_range=(0, 0),
        )
        return empty_state, current != empty_state

    ascending_years = sorted(int(y) for y in df["reference_year"].dropna().unique())
    if not ascending_years:
        empty_state = FilterState(
            reference_year=None,
            selected_crops=(),
            year_range=(0, 0),
        )
        return empty_state, current != empty_state

    defaults = get_default_filter_state(df)
    if current is None:
        return defaults, True

    adjusted = False

    valid_year_options: list[int | None] = [*ascending_years, None]
    ref_year = current.reference_year
    if ref_year not in valid_year_options:
        ref_year = defaults.reference_year
        adjusted = True

    available_crops = set(defaults.selected_crops)
    valid_crops = sort_crop_names(
        [c for c in current.selected_crops if c in available_crops]
    )
    if valid_crops != current.selected_crops:
        adjusted = True

    if len(ascending_years) == 1:
        only_year = ascending_years[0]
        valid_range = (only_year, only_year)
        if current.year_range != valid_range:
            adjusted = True
    else:
        raw_range = current.year_range
        if (
            isinstance(raw_range, (tuple, list))
            and len(raw_range) == 2
            and isinstance(raw_range[0], int)
            and not isinstance(raw_range[0], bool)
            and isinstance(raw_range[1], int)
            and not isinstance(raw_range[1], bool)
            and raw_range[0] in ascending_years
            and raw_range[1] in ascending_years
        ):
            start_y, end_y = sorted((raw_range[0], raw_range[1]))
            valid_range = (start_y, end_y)
            if valid_range != tuple(raw_range):
                adjusted = True
        else:
            valid_range = defaults.year_range
            adjusted = True

    validated = FilterState(
        reference_year=ref_year,
        selected_crops=valid_crops,
        year_range=valid_range,
    )
    return validated, adjusted


def _read_canonical_state() -> FilterState | None:
    """Read canonical filter state from session_state if initialized."""

    if (
        CANONICAL_YEAR_KEY not in st.session_state
        or CANONICAL_CROPS_KEY not in st.session_state
        or CANONICAL_RANGE_KEY not in st.session_state
    ):
        return None

    return FilterState(
        reference_year=st.session_state[CANONICAL_YEAR_KEY],
        selected_crops=tuple(st.session_state[CANONICAL_CROPS_KEY]),
        year_range=st.session_state[CANONICAL_RANGE_KEY],
    )


def _write_canonical_state(state: FilterState) -> None:
    """Persist validated canonical filter state outside widget keys."""

    st.session_state[CANONICAL_YEAR_KEY] = state.reference_year
    st.session_state[CANONICAL_CROPS_KEY] = list(state.selected_crops)
    st.session_state[CANONICAL_RANGE_KEY] = state.year_range


def _clear_widget_keys(widget_keys: tuple[str, str, str]) -> None:
    """Remove page widget keys so newly mounted widgets bind cleanly to canonical."""

    for key in widget_keys:
        st.session_state.pop(key, None)


def _sync_year_from_widget(widget_key: str) -> None:
    if widget_key in st.session_state:
        st.session_state[CANONICAL_YEAR_KEY] = st.session_state[widget_key]


def _sync_crops_from_widget(widget_key: str) -> None:
    if widget_key in st.session_state:
        st.session_state[CANONICAL_CROPS_KEY] = list(st.session_state[widget_key])


def _sync_range_from_widget(widget_key: str) -> None:
    raw = st.session_state.get(widget_key)
    if isinstance(raw, (tuple, list)) and len(raw) == 2:
        st.session_state[CANONICAL_RANGE_KEY] = (int(raw[0]), int(raw[1]))


def _reset_filters(
    defaults: FilterState,
    widget_keys: tuple[str, str, str],
) -> None:
    """Restore canonical defaults and clear active page widgets."""

    _write_canonical_state(defaults)
    _clear_widget_keys(widget_keys)


def render_global_filters(
    df: pd.DataFrame,
    *,
    page_key: str = "default",
    show_historical_range: bool = True,
) -> FilterState:
    """Render synchronized filters preserving canonical state across pages."""

    if df.empty:
        return FilterState(reference_year=None, selected_crops=(), year_range=(0, 0))

    defaults = get_default_filter_state(df)
    current = _read_canonical_state()
    canonical, was_adjusted = validate_canonical_filter_state(df, current)
    _write_canonical_state(canonical)

    w_keys = _widget_keys(page_key)
    w_year, w_crops, w_range = w_keys

    # On page switch or dataset bounds change, reset widget keys before mount
    # so canonical selections are reflected cleanly without default/state clashes.
    if st.session_state.get(ACTIVE_PAGE_KEY) != page_key or was_adjusted:
        _clear_widget_keys(w_keys)
        st.session_state[ACTIVE_PAGE_KEY] = page_key

    ascending_years = sorted(int(y) for y in df["reference_year"].dropna().unique())
    available_years = list(reversed(ascending_years))
    year_options: list[int | None] = [*available_years, None]
    available_crops = list(defaults.selected_crops)

    with st.container(border=True):
        if show_historical_range:
            col_year, col_crops, col_range, col_reset = st.columns(
                [1.3, 2.2, 1.8, 0.9],
                gap="medium",
                vertical_alignment="bottom",
            )
        else:
            col_year, col_crops, col_reset = st.columns(
                [1.4, 2.6, 1.0],
                gap="medium",
                vertical_alignment="bottom",
            )
            col_range = None

        with col_year:
            selected_year = st.selectbox(
                "Ano de referência",
                options=year_options,
                index=year_options.index(canonical.reference_year),
                key=w_year,
                on_change=_sync_year_from_widget,
                args=(w_year,),
                format_func=lambda opt: (
                    "Todos os anos (acumulado)" if opt is None else str(opt)
                ),
                help="Define o ano em foco para os indicadores e participação.",
            )

        with col_crops:
            selected_crops_list = st.multiselect(
                "Culturas",
                options=available_crops,
                default=list(canonical.selected_crops),
                key=w_crops,
                on_change=_sync_crops_from_widget,
                args=(w_crops,),
                placeholder="Selecione uma ou mais culturas...",
                help="Filtre entre soja e milho em grão.",
            )

        if col_range is not None:
            with col_range:
                if len(ascending_years) >= 2:
                    selected_range = st.select_slider(
                        "Período histórico",
                        options=ascending_years,
                        value=canonical.year_range,
                        key=w_range,
                        on_change=_sync_range_from_widget,
                        args=(w_range,),
                        help="Define o intervalo de anos exibido nas séries e tabela.",
                    )
                    if (
                        not isinstance(selected_range, tuple)
                        or len(selected_range) != 2
                    ):
                        raise ValueError(
                            "Contrato inválido para o intervalo histórico."
                        )
                    resolved_range = (
                        int(selected_range[0]),
                        int(selected_range[1]),
                    )
                else:
                    only_year = ascending_years[0]
                    st.caption(f"Período disponível: {only_year}")
                    resolved_range = (only_year, only_year)
        else:
            resolved_range = canonical.year_range

        with col_reset:
            st.button(
                "Restaurar",
                icon=":material/restart_alt:",
                width="stretch",
                key=f"agro_reset_{page_key}_btn",
                on_click=_reset_filters,
                args=(defaults, w_keys),
                help="Restaura os filtros para a seleção padrão.",
            )

    final_state = FilterState(
        reference_year=selected_year,
        selected_crops=sort_crop_names(selected_crops_list),
        year_range=resolved_range,
    )
    _write_canonical_state(final_state)
    return final_state
