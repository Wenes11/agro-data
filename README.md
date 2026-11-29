# AgroData Intelligence

An end-to-end agricultural data engineering and analytics platform built on a Databricks Lakehouse (Medallion Architecture) and served through an interactive, read-only Streamlit dashboard.

## 1. Project Overview

AgroData Intelligence ingests official Brazilian agricultural production statistics from the IBGE SIDRA API, processes them through validated Bronze, Silver, and Gold Delta Lake layers in Databricks Unity Catalog, and exposes analytical views for soybean (*Soja em grão*) and corn (*Milho em grão*) production in the state of Goiás, Brazil (2020–2024).

The repository combines:
- A local Python ingestion module for structured extraction and schema validation of IBGE SIDRA responses.
- Databricks PySpark notebooks implementing idempotent, incremental Medallion pipelines with explicit write-guard controls (`enable_write`).
- A multi-page Streamlit + Plotly analytical dashboard connected via a strictly read-only Databricks SQL client.

## 2. Business Problem

Public agricultural production surveys provide rich historical statistics, but raw API responses are not directly ready for analytical consumption:
- Metrics are returned in long-format records with coded dimensions, heterogeneous units (e.g., monetary values in thousands of BRL), and string-encoded values.
- Analytical comparisons require consistent unit normalization, harvested-area-weighted productivity (avoiding distorted simple averages across crops or years), consecutive-year YoY variations, and explicit lineage tracking.
- Decision-makers and analysts need an auditable interface that clearly distinguishes nominal Gross Production Value (VBP) from net profitability or market prices.

AgroData Intelligence addresses this by enforcing data contracts from landing to Gold and delivering a transparent, verifiable analytics layer.

## 3. Data Sources

### Active Source
- **IBGE — Municipal Agricultural Production (PAM), Table 5457** via the official SIDRA API (`https://apisidra.ibge.gov.br/values`):
  - **Territory:** Goiás (`n3/52`)
  - **Crops (`c782`):** Soybean in grain (`40124`) and Corn in grain (`40122`)
  - **Variables (`v`):** Planted area (`8331`), Harvested area (`216`), Production quantity (`214`), Average yield (`112`), Gross production value (`215`)
  - **Time window (`p`):** `2020`–`2024`

### Planned Sources (Future Roadmap)
- **CONAB** (agricultural market & regional price series)
- **SoilGrids** (soil physical-chemical indicators)
- **Open-Meteo** (historical rainfall, temperature, and climate indicators)

## 4. System Architecture

```text
IBGE SIDRA API (Table 5457)
        │
        ▼
Local Python Ingestion (src/ingestion/ibge_api.py)
  • HTTP client with retry/timeout (requests + urllib3)
  • Raw schema validation & JSON persistence
        │
        ▼
Databricks Unity Catalog Landing Volume
(/Volumes/agro_data/landing/raw_files/ibge/agricultural_production)
        │
        ▼
Databricks Jobs — Medallion Pipelines (PySpark + Delta Lake)
  1. Bronze: agro_data.bronze.ibge_production
  2. Silver: agro_data.silver.ibge_production
  3. Gold:   agro_data.gold.fact_agricultural_production
        │
        ▼  (Read-only SELECT via databricks-sql-connector)
Streamlit Analytics Dashboard (dashboard/app.py)
  • In-memory cache (configurable TTL, default 300s)
  • 5 pages: Overview, Production, Economics, Governance, About
```

## 5. Medallion Architecture

All managed tables live under the Unity Catalog `agro_data` namespace:

| Layer | Table | Responsibility | Validated Snapshot |
|---|---|---|---|
| **Bronze** | `agro_data.bronze.ibge_production` | Raw ingestion from Landing Volume with schema contract checks (`NC`, `NN`, `MC`, `MN`, `V`, `D1C`–`D4N`) and ingestion metadata. | 200 records, 4 runs, Delta v6 |
| **Silver** | `agro_data.silver.ibge_production` | Cleansing, type casting, business-key deduplication, standardization, and quality checks. | 50 records, Delta v4 |
| **Gold** | `agro_data.gold.fact_agricultural_production` | Wide analytical fact table at grain `(territorial_level_code, territory_code, reference_year, product_code)` with 27 columns. | 10 records, 27 columns, Delta v3 |

### Gold Table Contract (`agro_data.gold.fact_agricultural_production` — 27 Columns)
- **Dimensions (7):** `territorial_level_code`, `territorial_level_name`, `territory_code`, `territory_name`, `reference_year`, `product_code`, `product_name`
- **Base Metrics (5):** `production_quantity_tons`, `average_yield_kg_ha`, `production_value_brl` (converted from thousands of BRL to nominal BRL), `harvested_area_ha`, `planted_area_ha`
- **Derived Gold KPIs (5):** `production_value_per_ton_brl`, `production_value_per_hectare_brl`, `yield_tons_per_hectare`, `harvested_area_pct`, `unharvested_area_ha`
- **Year-over-Year Metrics (6):** `production_quantity_yoy_pct`, `production_value_yoy_pct`, `yield_yoy_pct`, `planted_area_yoy_pct`, `harvested_area_yoy_pct`, `production_value_per_ton_yoy_pct` (`NULL` in the first series year, 2020)
- **Lineage & Governance (4):** `_gold_business_key` (SHA-256), `_source_table`, `_silver_version`, `_gold_loaded_at`

## 6. Data Ingestion

Local ingestion lives under `src/`:
- `src/ingestion/ibge_api.py`: queries IBGE SIDRA Table 5457 for Goiás (2020–2024, Soybean and Corn).
- `src/utils/http_client.py`: manages HTTP GET calls with configurable timeouts and retry policies.
- `src/utils/validation.py`: validates the raw JSON payload contract before saving.
- `src/utils/storage.py`: persists raw files locally under `data/raw/` (gitignored) prior to uploading to the Databricks Landing Volume.

## 7. Incremental Processing

- **Safe-by-default execution:** Bronze, Silver, and Gold notebooks expose an `enable_write` Databricks widget defaulting to `"false"` (`DRY_RUN`), requiring explicit authorization (`"true"`) to persist changes.
- **Idempotent Delta `MERGE`:** Silver and Gold pipelines perform incremental `MERGE` operations keyed on deterministic business keys (`_gold_business_key` using SHA-256 in Gold), preventing duplicate rows on re-runs.
- **Validated idempotency:** Re-running the orchestrated pipeline on unchanged inputs preserves row counts and table integrity.

## 8. Data Quality and Governance

- **Pipeline-level gates:** Schema contract enforcement, null checks, numeric/type coercion, business-key deduplication, and domain checks run before Delta writes.
- **Lineage traceability:** Every Gold record tracks `_source_table`, `_silver_version`, `_gold_loaded_at`, and `_gold_business_key`.
- **Dashboard-level read-only validation:** On load, `dashboard/services/data_repository.py` verifies all 27 expected Gold columns and validates grain uniqueness (`territorial_level_code`, `territory_code`, `reference_year`, `product_code`), raising a sanitized `DataContractError` on any violation.
- **Governance page:** The dashboard includes a dedicated **Governança de dados** page displaying the 27-column dictionary, live read-only quality checks over the loaded Gold snapshot, and lineage timestamps (clearly separating Gold load time from UI query time).

## 9. Databricks Orchestration

The Bronze (`notebooks/bronze/01_bronze_ibge_production.py`), Silver (`notebooks/silver/02_silver_ibge_production.py`), and Gold (`notebooks/gold/03_gold_ibge_production.ipynb`) notebooks are designed to run sequentially in **Databricks Jobs** (`Bronze -> Silver -> Gold`).

Downstream notebooks accept orchestration widgets (`execution_context`, `enable_write`, `bronze_version`, `bronze_quality_status`, `bronze_status`, `bronze_execution_mode`, `bronze_pipeline_id`) to validate upstream status before executing writes.

## 10. Streamlit Dashboard

Entrypoint: `dashboard/app.py` (with custom theme and security flags in `.streamlit/config.toml`).

### Implemented Pages
1. **Visão geral (`overview.py`):** Executive summary with asymmetric hero KPI cards, nominal VBP vs. production evolution, crop share donut and proportion bars, deterministic data-driven observations, scale and productivity comparisons, unit value charts (`R$/t`, `R$/ha`), and a formatted analytical table.
2. **Produção agrícola (`production.py`):** Production volume, planted vs. harvested area, unharvested area, harvested area percentage, harvested-area-weighted productivity (`t/ha` and `kg/ha`), and YoY physical variations.
3. **Inteligência econômica (`economics.py`):** Nominal VBP, economic ranking by crop, unit production value (`R$/t` and `R$/ha`), physical vs. nominal VBP growth comparison, crop share, and economic breakdown table.
4. **Governança de dados (`governance.py`):** Medallion architecture traceability, live read-only quality checks on the Gold snapshot, lineage metadata, and 27-column data dictionary.
5. **Sobre o projeto (`about.py`):** Scope, methodological notes, data sources, and planned roadmap (clearly marked as future modules).

### Dashboard Engineering Highlights
- **Canonical filter state:** Global filters (reference year, crops, and 2-handle historical year range) are stored in canonical `st.session_state` keys decoupled from page-scoped widget keys, preserving selections reliably across multi-page navigation.
- **Analytical integrity:** Productivity is always weighted by harvested area and never averaged blindly across different crops; YoY comparisons only occur between consecutive years; missing values are preserved as `None`/`NaN` (rendered as `—`).
- **Brazilian formatting (`pt-BR`):** OS-locale-independent formatters (`R$`, thousands dots, decimal commas, and Brasília timestamps with explicit `UTC-03:00` fallback).

## 11. Technology Stack

- **Lakehouse & Data Engineering:** Databricks Free Edition, PySpark, Delta Lake, Unity Catalog, Databricks Jobs
- **Backend & Ingestion:** Python 3.13, `requests`, `urllib3`, `python-dotenv`
- **Analytics & Visualization:** `streamlit` (1.67.0), `plotly` (7.2.0), `pandas` (3.1.1), `databricks-sql-connector` (4.10.0)
- **Quality & Testing:** `pytest`, `ruff`, `pyproject.toml`

## 12. Local Setup Instructions

### Prerequisites
- Python 3.11+ (project validated on Python 3.13)
- A Databricks SQL Warehouse with read-only (`SELECT`) access to `agro_data.gold.fact_agricultural_production`

### 1. Clone and create a virtual environment
```bash
git clone <repository-url>
cd agro-data
python -m venv .venv
```

Activate the environment:
- **Windows (PowerShell):**
  ```powershell
  .\.venv\Scripts\Activate.ps1
  ```
- **Linux / macOS:**
  ```bash
  source .venv/bin/activate
  ```

### 2. Install dependencies
```bash
pip install -r requirements.txt
```

### 3. Configure local environment variables
Copy `.env.example` to `.env` and fill in your read-only Databricks SQL credentials (never commit `.env`):
```bash
cp .env.example .env
```

Required variables for the dashboard:
- `DATABRICKS_HOST` — Databricks workspace hostname (or `https://...` URL)
- `DATABRICKS_HTTP_PATH` — SQL Warehouse HTTP path (must start with `/`)
- `DATABRICKS_TOKEN` — Read-only personal access token with `SELECT` privilege on the Gold table
- `DASHBOARD_CACHE_TTL_SECONDS` — Optional in-memory cache TTL in seconds (default: `300`)

### 4. Validate connectivity (optional)
Run a local dry-run (no `.env` read, no network calls):
```bash
python -m dashboard.services.databricks_client --dry-run
```

Run a live read-only check against the Gold table:
```bash
python -m dashboard.services.databricks_client
```

### 5. Launch the Streamlit dashboard
```bash
streamlit run dashboard/app.py
```

### 6. Run code checks and unit tests
```bash
ruff check dashboard tests
pytest tests/unit/test_dashboard_core.py -v
```

## 13. Security Considerations

- **Secret isolation:** `.env`, `.env.*` (except `.env.example`), `.streamlit/secrets.toml`, `.databrickscfg`, `*.pem`, and `*.key` are excluded via `.gitignore`.
- **Safe config loading:** `dashboard/services/databricks_client.py` reads `.env` via `dotenv_values(..., encoding="utf-8-sig", interpolate=False)` without mutating `os.environ`, prioritizing non-empty process environment variables.
- **Least privilege & read-only enforcement:** The SQL client only executes a hardcoded `SELECT` query against `agro_data.gold.fact_agricultural_production` and validates the returned 27-column contract.
- **Sanitized error handling:** Connection, authentication, contract, and rendering failures display sanitized user-facing messages and log only exception categories—never tokens, hostnames, or stack traces.
- **Web security defaults:** `.streamlit/config.toml` keeps `enableCORS = true`, `enableXsrfProtection = true`, `headless = true`, and `gatherUsageStats = false`. Dynamic HTML fragments use `html.escape()` with `unsafe_allow_javascript=False`.
- **LGPD compliance:** The platform processes exclusively public, aggregated statistical datasets from IBGE, with no personal data (PII).

## 14. Current Limitations

- **Geographic and crop scope:** Currently limited to Goiás (state level), Soybean and Corn, covering 2020–2024 (10 Gold records).
- **Economic methodology:** Monetary metrics represent **nominal Gross Production Value (VBP)** in current BRL—not inflation-adjusted, not net profit, and average value per ton (`VBP / tons`) does not replace spot market quotations.
- **Batch-only updates:** Data refreshes depend on manual/scheduled Databricks batch pipeline runs; there is no streaming ingestion.
- **Compute cold-start latency:** On Databricks Free Edition, the first SQL query after warehouse inactivity incurs cold-start latency (mitigated during sessions by the 300-second in-memory cache).
- **Local dashboard access:** The Streamlit app is configured for local/controlled execution and does not include an application-level authentication layer.

## 15. Future Roadmap

The following modules are **planned** and not yet implemented:
- **Agricultural market intelligence:** Integration with CONAB and historical price series for regional quotations.
- **Crop profitability:** Cost-of-production and price datasets to estimate operational margins and return per hectare.
- **Soil analytics:** Integration with SoilGrids for physical-chemical soil indicators.
- **Climate analytics:** Integration with Open-Meteo for rainfall, temperature, and climate-risk series by harvest.
- **Scope expansion:** Additional Brazilian states, municipal granularity, and extended historical years.
