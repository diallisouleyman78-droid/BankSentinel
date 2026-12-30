# BankSentinel

**Bank Resilience & Macro Stress Intelligence** — an end-to-end financial data platform on Databricks that monitors the health of US banks under macroeconomic stress.

## What it does

Ingests public financial data, builds a governed lakehouse (bronze → silver → gold), and produces bank-level health metrics, a transparent **Bank Deterioration Score**, and macro-stress context — ending in dashboards for analysts.

> Descriptive analytics only. The score is a transparent rule-based indicator, **not** a failure-prediction model.

## Data sources

* **FDIC** — quarterly bank financial reports
* **FRED (St. Louis Fed)** — macroeconomic time series
* **US Treasury** — daily yield curves
* **FDIC** — historical bank failure records

## Architecture

```
Ingestion (Python)  →  Bronze (raw, Auto Loader)  →  Silver (standardized, versioned)  →  Gold (metrics, score, cohorts)  →  Dashboards
```

## Engineering practices

* Idempotent, manifest-tracked ingestion
* Databricks Workflows orchestration
* Declarative Automation Bundle with `dev` and `prod` targets
* CI/CD via GitHub Actions: lint, unit tests, bundle validation, approval-gated production deploys
*also we will have the feature branch to add the features

## Status

🚧 Early setup — see the roadmap in `docs/`.
