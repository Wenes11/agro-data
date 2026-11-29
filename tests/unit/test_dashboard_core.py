"""Focused unit tests for the AgroData Intelligence dashboard foundation."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfoNotFoundError

import pandas as pd
import pytest

from dashboard.components import filters as filters_module
from dashboard.components.charts import (
    build_crop_share_donut_chart,
    build_grouped_comparison_chart,
    build_growth_comparison_chart,
    build_line_evolution_chart,
    build_planted_vs_harvested_chart,
    build_yoy_bar_chart,
)
from dashboard.components.filters import (
    _reset_filters,
    _widget_keys,
    render_global_filters,
    validate_canonical_filter_state,
)
from dashboard.components.kpi_card import build_share_breakdown_html
from dashboard.components.tables import (
    build_analytical_table_display,
    build_economics_table_display,
    build_production_table_display,
)
from dashboard.config import COLORS
from dashboard.services import data_repository, formatters
from dashboard.services.data_repository import (
    clear_gold_cache,
    extract_dataset_metadata,
    load_gold_dataset,
    normalize_gold_dataframe,
)
from dashboard.services.databricks_client import (
    GOLD_EXPECTED_COLUMNS,
    DatabricksConnectionConfig,
    DataContractError,
)
from dashboard.services.formatters import (
    format_brasilia_timestamp,
    format_currency_brl,
    format_hectares,
    format_percent,
    format_tons,
    format_utc_timestamp,
    format_yield_tons_ha,
)
from dashboard.services.metrics import (
    FilterState,
    compute_crop_share,
    compute_economic_ranking,
    compute_gold_quality_checks,
    compute_kpi_summary,
    compute_physical_vs_value_growth,
    generate_economic_insights,
    generate_production_insights,
    generate_real_insights,
    get_default_filter_state,
)


def _sample_gold_records() -> tuple[list[str], list[tuple[object, ...]]]:
    """Build synthetic Gold-shaped records with Decimal types matching Databricks."""

    columns = list(GOLD_EXPECTED_COLUMNS)
    ts = datetime(2026, 11, 29, 0, 47, 0, tzinfo=timezone.utc)
    rows = [
        (
            "3",
            "Unidade da Federação",
            "52",
            "Goiás",
            2023,
            "40122",
            "Milho (em grão)",
            Decimal("10000000.000000"),
            Decimal("5000.000000"),
            Decimal("8000000000.000000"),
            Decimal("2000000.000000"),
            Decimal("2000000.000000"),
            Decimal("800.000000"),
            Decimal("4000.000000"),
            Decimal("5.000000"),
            Decimal("100.000000"),
            Decimal("0.000000"),
            None,
            None,
            None,
            None,
            None,
            None,
            "a" * 64,
            "agro_data.silver.ibge_production",
            4,
            ts,
        ),
        (
            "3",
            "Unidade da Federação",
            "52",
            "Goiás",
            2023,
            "40124",
            "Soja (em grão)",
            Decimal("15000000.000000"),
            Decimal("3750.000000"),
            Decimal("30000000000.000000"),
            Decimal("4000000.000000"),
            Decimal("4000000.000000"),
            Decimal("2000.000000"),
            Decimal("7500.000000"),
            Decimal("3.750000"),
            Decimal("100.000000"),
            Decimal("0.000000"),
            None,
            None,
            None,
            None,
            None,
            None,
            "b" * 64,
            "agro_data.silver.ibge_production",
            4,
            ts,
        ),
        (
            "3",
            "Unidade da Federação",
            "52",
            "Goiás",
            2024,
            "40122",
            "Milho (em grão)",
            Decimal("18000000.000000"),
            Decimal("6000.000000"),
            Decimal("14400000000.000000"),
            Decimal("3000000.000000"),
            Decimal("3000000.000000"),
            Decimal("800.000000"),
            Decimal("4800.000000"),
            Decimal("6.000000"),
            Decimal("100.000000"),
            Decimal("0.000000"),
            Decimal("80.000000"),
            Decimal("80.000000"),
            Decimal("20.000000"),
            Decimal("50.000000"),
            Decimal("50.000000"),
            Decimal("0.000000"),
            "c" * 64,
            "agro_data.silver.ibge_production",
            4,
            ts,
        ),
        (
            "3",
            "Unidade da Federação",
            "52",
            "Goiás",
            2024,
            "40124",
            "Soja (em grão)",
            Decimal("16000000.000000"),
            Decimal("3200.000000"),
            Decimal("28800000000.000000"),
            Decimal("5000000.000000"),
            Decimal("5000000.000000"),
            Decimal("1800.000000"),
            Decimal("5760.000000"),
            Decimal("3.200000"),
            Decimal("100.000000"),
            Decimal("0.000000"),
            Decimal("6.666667"),
            Decimal("-4.000000"),
            Decimal("-14.666667"),
            Decimal("25.000000"),
            Decimal("25.000000"),
            Decimal("-10.000000"),
            "d" * 64,
            "agro_data.silver.ibge_production",
            4,
            ts,
        ),
    ]
    return columns, rows


def test_brazilian_formatters(monkeypatch: pytest.MonkeyPatch) -> None:
    assert format_currency_brl(39_745_759_000.0, compact=True) == "R$ 39,75 bi"
    assert format_currency_brl(1_772.13) == "R$ 1.772,13"
    assert format_tons(16_973_882, compact=True) == "16,97 mi t"
    assert format_tons(16_973_882, compact=False) == "16.973.882 t"
    assert format_hectares(4_942_088, compact=True) == "4,94 mi ha"
    assert format_yield_tons_ha(3.436) == "3,44 t/ha"
    assert format_percent(14.39, signed=True) == "+14,39%"
    assert format_percent(-2.48, signed=True) == "-2,48%"
    assert format_percent(None, signed=True) == "—"
    assert format_percent(float("nan")) == "—"
    utc_sample = datetime(2026, 11, 29, 0, 47, tzinfo=timezone.utc)
    assert format_utc_timestamp(utc_sample) == "29/11/2026 00:47 UTC"
    assert format_brasilia_timestamp(utc_sample) == "28/11/2026 21:47 (Brasília)"

    def _missing_tz(_name: str):
        raise ZoneInfoNotFoundError("no tzdata")

    monkeypatch.setattr(formatters, "ZoneInfo", _missing_tz)
    assert format_brasilia_timestamp(utc_sample) == "28/11/2026 21:47 (UTC-03:00 fixo)"


def test_repository_normalization_and_granularity() -> None:
    cols, rows = _sample_gold_records()
    df = normalize_gold_dataframe(cols, rows)

    assert len(df) == 4
    assert list(df.columns) == list(GOLD_EXPECTED_COLUMNS)
    assert df["production_value_brl"].dtype == "float64"
    assert df["reference_year"].dtype == "int64"

    meta = extract_dataset_metadata(df, cache_ttl_seconds=300)
    assert meta.min_year == 2023
    assert meta.max_year == 2024
    assert meta.latest_silver_version == 4
    assert meta.available_crops == ("Soja (em grão)", "Milho (em grão)")

    with pytest.raises(DataContractError):
        normalize_gold_dataframe(cols[:-1], [r[:-1] for r in rows])

    with pytest.raises(DataContractError):
        normalize_gold_dataframe(cols, [rows[0], rows[0]])


def test_mocked_repository_cache_and_dual_timestamps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cols, rows = _sample_gold_records()
    call_count = 0

    def fake_load_config(*, load_env_file: bool = True) -> DatabricksConnectionConfig:
        assert load_env_file is True
        return DatabricksConnectionConfig(
            server_hostname="example.invalid",
            http_path="/sql/1.0/warehouses/mock",
            access_token="mock-token-not-real",
        )

    def fake_fetch_gold(
        config: DatabricksConnectionConfig,
    ) -> tuple[list[str], list[tuple[object, ...]]]:
        nonlocal call_count
        call_count += 1
        assert config.server_hostname == "example.invalid"
        return cols, rows

    monkeypatch.setattr(data_repository, "load_connection_config", fake_load_config)
    monkeypatch.setattr(data_repository, "fetch_gold_table", fake_fetch_gold)

    clear_gold_cache()
    try:
        df_first, meta_first = load_gold_dataset()
        df_second, meta_second = load_gold_dataset()
    finally:
        clear_gold_cache()

    assert call_count == 1
    assert len(df_first) == 4
    assert len(df_second) == 4
    assert meta_first.latest_gold_loaded_at != meta_first.fetched_at_utc
    assert meta_first.fetched_at_utc == meta_second.fetched_at_utc
    assert "mock-token-not-real" not in repr(meta_first)


def test_weighted_productivity_and_missing_value_integrity() -> None:
    cols, rows = _sample_gold_records()
    df = normalize_gold_dataframe(cols, rows)

    # Single crop across 2 years: weighted = (10M + 18M) / (2M + 3M) = 5.6 t/ha
    corn_all = FilterState(
        reference_year=None,
        selected_crops=("Milho (em grão)",),
        year_range=(2023, 2024),
    )
    corn_summary = compute_kpi_summary(df, corn_all)
    assert corn_summary.single_crop_yield_t_ha == pytest.approx(5.6)
    assert corn_summary.yoy_reference_label is None

    # Multiple crops in 2024: no blended hybrid yield; consolidated YoY on totals
    defaults = get_default_filter_state(df)
    both_2024 = compute_kpi_summary(df, defaults)
    assert both_2024.single_crop_yield_t_ha is None
    assert len(both_2024.crop_yields) == 2
    assert both_2024.production_value_yoy_pct == pytest.approx(
        ((43.2e9 - 38.0e9) / 38.0e9) * 100.0
    )
    assert both_2024.yoy_reference_label == "vs. 2023"

    # Duplicate grain in metrics must raise ValueError
    dup_df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError):
        compute_kpi_summary(dup_df, defaults)

    # Missing values must NEVER be silently converted to 0.0
    df_with_na = df.copy()
    df_with_na.loc[df_with_na["reference_year"] == 2024, "production_value_brl"] = (
        float("nan")
    )
    na_summary = compute_kpi_summary(df_with_na, defaults)
    assert na_summary.production_value_brl is None
    assert format_currency_brl(na_summary.production_value_brl) == "—"


def test_insights_charts_and_analytical_table() -> None:
    cols, rows = _sample_gold_records()
    df = normalize_gold_dataframe(cols, rows)
    defaults = get_default_filter_state(df)

    insights = generate_real_insights(df, defaults)
    assert len(insights) == 3
    assert all(item.body and item.title for item in insights)

    line_fig = build_line_evolution_chart(
        df,
        metric_col="production_quantity_tons",
        y_title="Produção (t)",
        value_formatter=lambda v: format_tons(v, compact=True),
        focus_year=2024,
    )
    trace_colors = {trace.name: trace.line.color for trace in line_fig.data}
    assert trace_colors["Soja"] == COLORS.primary
    assert trace_colors["Milho"] == COLORS.accent
    assert line_fig.layout.paper_bgcolor == "rgba(0,0,0,0)"

    bar_fig = build_grouped_comparison_chart(
        df,
        metric_col="production_value_brl",
        y_title="VBP",
        value_formatter=lambda v: format_currency_brl(v, compact=True),
    )
    assert len(bar_fig.data) == 2

    share_df = compute_crop_share(
        df.loc[df["reference_year"] == 2024],
        "production_value_brl",
    )
    donut_fig = build_crop_share_donut_chart(
        share_df,
        value_formatter=lambda v: format_currency_brl(v, compact=True),
    )
    assert len(donut_fig.data) == 1
    assert donut_fig.data[0].textinfo == "text"
    assert "," in donut_fig.data[0].text[0]

    # Share breakdown HTML: both crops rendered cleanly without blank lines/indent
    both_html = build_share_breakdown_html(
        share_df,
        lambda v: format_currency_brl(v, compact=True),
    )
    assert "\n\n" not in both_html
    assert not both_html.startswith("    ")
    assert both_html.count("<div") == both_html.count("</div>")
    assert "Soja" in both_html and "Milho" in both_html
    assert "66,67%" in both_html and "33,33%" in both_html

    # Single crop mode (e.g. quantity) and HTML escaping safety
    single_df = compute_crop_share(
        df.loc[(df["reference_year"] == 2024) & (df["product_code"] == "40122")],
        "production_quantity_tons",
    )
    single_html = build_share_breakdown_html(
        single_df,
        lambda v: format_tons(v, compact=True),
    )
    assert "Milho" in single_html
    assert "100,00%" in single_html
    assert "width:100.00%" in single_html

    xss_df = pd.DataFrame(
        [
            {
                "product_name": "<script>alert(1)</script>",
                "short_name": "<script>alert(1)</script>",
                "value": 100.0,
                "share_pct": 100.0,
                "color": "#EAB308",
            }
        ]
    )
    escaped_html = build_share_breakdown_html(xss_df, lambda v: f"{v}")
    assert "<script>" not in escaped_html
    assert "&lt;script&gt;" in escaped_html

    table_df = build_analytical_table_display(df)
    assert len(table_df) == 4
    assert list(table_df["Ano"]) == [2024, 2024, 2023, 2023]


def test_production_economics_governance_and_views() -> None:
    cols, rows = _sample_gold_records()
    df = normalize_gold_dataframe(cols, rows)
    defaults = get_default_filter_state(df)
    focus_df = df.loc[df["reference_year"] == 2024]

    # Economic ranking: Soybean (28.8B) > Corn (14.4B), shares = 100%
    ranking_df = compute_economic_ranking(focus_df)
    assert list(ranking_df["short_name"]) == ["Soja", "Milho"]
    assert list(ranking_df["rank"]) == [1, 2]
    assert ranking_df["share_pct"].sum() == pytest.approx(100.0)
    assert ranking_df.iloc[0]["production_value_per_ton_brl"] == pytest.approx(
        1800.0
    )

    # Physical vs nominal VBP growth: 2023 is None, 2024 has consolidated YoY
    growth_df = compute_physical_vs_value_growth(df, defaults)
    assert pd.isna(growth_df.iloc[0]["production_quantity_yoy_pct"])
    assert growth_df.iloc[1]["production_quantity_yoy_pct"] == pytest.approx(
        ((34e6 - 25e6) / 25e6) * 100.0
    )

    # Insights and quality checks
    prod_insights = generate_production_insights(df, defaults)
    econ_insights = generate_economic_insights(df, defaults)
    assert len(prod_insights) == 3
    assert len(econ_insights) == 3
    checks = compute_gold_quality_checks(df)
    assert len(checks) == 7
    assert all(row["Status"] == "Aprovado" for row in checks)

    # New charts & specialized tables
    area_fig = build_planted_vs_harvested_chart(df)
    yoy_fig = build_yoy_bar_chart(df, "production_quantity_yoy_pct", "YoY (%)")
    growth_fig = build_growth_comparison_chart(growth_df)
    assert len(area_fig.data) == 2
    assert len(yoy_fig.data) == 2
    assert len(growth_fig.data) == 2

    prod_tbl = build_production_table_display(df)
    econ_tbl = build_economics_table_display(df)
    assert len(prod_tbl) == 4
    assert len(econ_tbl) == 4
    assert "VBP / t" in econ_tbl.columns
    assert "Não colh." in prod_tbl.columns


def test_filter_contract_single_year_and_multipage_navigation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cols, rows = _sample_gold_records()
    df = normalize_gold_dataframe(cols, rows)

    # 1. Pure contract validation: invalid/stale/single-year/empty scenarios
    stale = FilterState(
        reference_year=2019,
        selected_crops=("Soja (em grão)", "Inexistente"),
        year_range=(2019, 2024),
    )
    validated, adjusted = validate_canonical_filter_state(df, stale)
    assert adjusted is True
    assert validated.reference_year == 2024
    assert validated.selected_crops == ("Soja (em grão)",)
    assert validated.year_range == (2023, 2024)

    single_year_df = df.loc[df["reference_year"] == 2024].copy()
    single_state, _ = validate_canonical_filter_state(single_year_df, None)
    assert single_state.year_range == (2024, 2024)

    empty_state, _ = validate_canonical_filter_state(df.iloc[0:0], None)
    assert empty_state.year_range == (0, 0)
    assert _reset_filters is not None and len(_widget_keys("overview")) == 3

    # 2. Deterministic multipage filter persistence, isolation, and reset
    class _DummyCtx:
        def __enter__(self) -> _DummyCtx:
            return self

        def __exit__(self, *_exc: object) -> bool:
            return False

    class _FakeStreamlit:
        def __init__(self) -> None:
            self.session_state: dict[str, object] = {}
            self.callbacks: dict[str, tuple[object, tuple[object, ...]]] = {}
            self.slider_calls: list[tuple[str, tuple[int, int]]] = []
            self.caption_calls: list[str] = []

        def container(self, **_kwargs: object) -> _DummyCtx:
            return _DummyCtx()

        def columns(self, spec: object, **_kwargs: object) -> list[_DummyCtx]:
            count = len(spec) if isinstance(spec, (list, tuple)) else int(spec)
            return [_DummyCtx() for _ in range(count)]

        def caption(self, body: str) -> None:
            self.caption_calls.append(body)

        def selectbox(
            self,
            _label: str,
            *,
            options: list[object],
            index: int = 0,
            key: str,
            on_change: object = None,
            args: tuple[object, ...] = (),
            **_kwargs: object,
        ) -> object:
            if on_change is not None:
                self.callbacks[key] = (on_change, args)
            if key not in self.session_state:
                self.session_state[key] = options[index]
            return self.session_state[key]

        def multiselect(
            self,
            _label: str,
            *,
            options: list[object],
            default: list[object],
            key: str,
            on_change: object = None,
            args: tuple[object, ...] = (),
            **_kwargs: object,
        ) -> list[object]:
            del options
            if on_change is not None:
                self.callbacks[key] = (on_change, args)
            if key not in self.session_state:
                self.session_state[key] = list(default)
            return list(self.session_state[key])  # type: ignore[arg-type]

        def select_slider(
            self,
            _label: str,
            *,
            options: list[int],
            value: object,
            key: str,
            on_change: object = None,
            args: tuple[object, ...] = (),
            **_kwargs: object,
        ) -> tuple[int, int]:
            del options
            assert isinstance(value, tuple) and len(value) == 2
            self.slider_calls.append((key, (int(value[0]), int(value[1]))))
            if on_change is not None:
                self.callbacks[key] = (on_change, args)
            if key not in self.session_state:
                self.session_state[key] = value
            return self.session_state[key]  # type: ignore[return-value]

        def button(
            self,
            _label: str,
            *,
            key: str,
            on_click: object = None,
            args: tuple[object, ...] = (),
            **_kwargs: object,
        ) -> bool:
            if on_click is not None:
                self.callbacks[key] = (on_click, args)
            return False

        def set_widget(self, key: str, new_value: object) -> None:
            self.session_state[key] = new_value
            cb, cb_args = self.callbacks[key]
            cb(*cb_args)  # type: ignore[operator]

        def click_button(self, key: str) -> None:
            cb, cb_args = self.callbacks[key]
            cb(*cb_args)  # type: ignore[operator]

    fake_st = _FakeStreamlit()
    monkeypatch.setattr(filters_module, "st", fake_st)

    # 1) Initial Visão Geral render -> defaults
    initial = render_global_filters(df, page_key="overview", show_historical_range=True)
    assert initial.reference_year == 2024
    assert initial.selected_crops == ("Soja (em grão)", "Milho (em grão)")
    assert initial.year_range == (2023, 2024)

    # 2) Change year on Visão Geral -> 2023 and re-render
    fake_st.set_widget("agro_w_overview_year", 2023)
    overview_updated = render_global_filters(
        df, page_key="overview", show_historical_range=True
    )
    assert overview_updated.reference_year == 2023

    # 3) Navigate to Produção Agrícola -> canonical state persists & 2-handle slider
    prod_state = render_global_filters(
        df, page_key="production", show_historical_range=True
    )
    assert prod_state.reference_year == 2023
    assert prod_state.year_range == (2023, 2024)

    # 4) Navigate to Inteligência Econômica -> persists, then narrow range
    econ_state = render_global_filters(
        df, page_key="economics", show_historical_range=True
    )
    assert econ_state.reference_year == 2023
    assert econ_state.year_range == (2023, 2024)
    fake_st.set_widget("agro_w_economics_range", (2023, 2023))

    # 5) Return to Visão Geral -> stale overview keys cleared; canonical preserved
    overview_return = render_global_filters(
        df, page_key="overview", show_historical_range=True
    )
    assert overview_return.reference_year == 2023
    assert overview_return.year_range == (2023, 2023)

    # 6) Click Restaurar button and re-render -> defaults restored cleanly
    fake_st.click_button("agro_reset_overview_btn")
    overview_reset = render_global_filters(
        df, page_key="overview", show_historical_range=True
    )
    assert overview_reset.reference_year == 2024
    assert overview_reset.selected_crops == ("Soja (em grão)", "Milho (em grão)")
    assert overview_reset.year_range == (2023, 2024)

    # 7) Single-year dataset -> select_slider skipped, caption shown, range=(2024, 2024)
    slider_count_before = len(fake_st.slider_calls)
    single_rendered = render_global_filters(
        single_year_df, page_key="overview", show_historical_range=True
    )
    assert len(fake_st.slider_calls) == slider_count_before
    assert fake_st.caption_calls[-1] == "Período disponível: 2024"
    assert single_rendered.year_range == (2024, 2024)

    # 8) Empty dataset -> safe empty FilterState
    empty_rendered = render_global_filters(
        df.iloc[0:0], page_key="overview", show_historical_range=True
    )
    assert empty_rendered.year_range == (0, 0)
    assert empty_rendered.selected_crops == ()
