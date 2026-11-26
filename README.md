
# AgroData Intelligence

## Overview

AgroData Intelligence is a Data Engineering project
focused on agricultural market intelligence, soil
analysis and crop profitability.

The project implements a Lakehouse architecture
using Databricks, Python, PySpark and Delta Lake.

## Objectives

- Collect agricultural data from public APIs.
- Analyze historical agricultural prices.
- Estimate crop profitability per hectare.
- Process soil and weather information.
- Implement Medallion Architecture.
- Ensure data quality and governance.
- Automate data pipelines.

## Architecture

The project follows the Medallion Architecture:

- Bronze: Raw data ingestion.
- Silver: Data cleaning and standardization.
- Gold: Business metrics and analytical models.

## Technology Stack

- Python
- PySpark
- Databricks Free Edition
- Delta Lake
- SQL
- Unity Catalog
- Git and GitHub
- Pytest
- Ruff

## Data Sources (Planned)

- IBGE SIDRA
- CONAB
- SoilGrids
- Open-Meteo

## Initial Scope

- Region: Goias, Brazil
- Crops: Soybean and Corn
- Processing: Batch
- Infrastructure budget: BRL 0.00

## Security

- Environment variables
- Credential protection
- Data access control
- LGPD principles
- Data quality validation

## Project Status

Under development.
