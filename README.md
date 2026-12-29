# Crypto Data Pipeline — Dagster, CoinGecko and BigQuery

A Python ELT project that ingests cryptocurrency market data from the CoinGecko API, applies medallion-style transformations and makes enriched data available in BigQuery for analytics.

## Architecture

```text
CoinGecko API
  ├── raw coin prices (Bronze)
  └── raw trending coins (Bronze)
         ↓
      typed and flattened tables (Silver)
         ↓
      time-aligned trending / BTC price enrichment (Gold)
         ↓
      asset check and BI consumption
```

| Layer | Tables | Write strategy |
| --- | --- | --- |
| Bronze | coin_data, trending_data | Append raw observations |
| Silver | coins, trending | Replace transformed snapshots |
| Gold | trending_prices | Replace enriched results and run asset check |

The Gold transform uses a time-based join (`merge_asof`, with one-hour tolerance) and computes an estimated USD price for trending coins. Bronze is append-only; reprocessing Silver and Gold does not append duplicate snapshots. The project is a learning/portfolio implementation, not a financial trading or production service.

## Stack

Python 3.11+, Dagster, pandas, CoinGecko SDK, BigQuery, Docker, pytest, Ruff, GitHub Actions.

## Getting started

Requires a Google Cloud project with BigQuery enabled, permission to create datasets and load/query tables, and a CoinGecko demo API key. Cloud usage and API limits may apply. Use a dedicated sandbox project.

```bash
git clone https://github.com/thallyssoares/financial-pipeline.git
cd financial-pipeline
python -m venv .venv
source .venv/bin/activate # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
cp .env.example .env
```

Set `BQ_PROJECT_ID` and `GECKO_API_KEY` in your local `.env`. Do not commit credentials. For local development, authenticate Application Default Credentials (ADC) with `gcloud auth application-default login`.

```bash
dagster dev
```

Open the Dagster UI at the URL printed in the terminal. Review the five assets, then materialize them in dependency order (live API and BigQuery calls). The `daily_refresh` job defines an 08:00 UTC schedule; it must be enabled in a running Dagster deployment to execute automatically.

```bash
pytest tests/ -v
ruff check .
```

The unit-test suite covers transform and edge-case behavior, including missing BTC data. GitHub Actions runs lint and tests. This documentation review did not run a live BigQuery or CoinGecko pipeline.

## Example analytics query

After a successful materialization:

```sql
SELECT coin_id, name, trending_rank,
       ROUND(price_usd_estimated, 2) AS price_usd,
       extracted_at
FROM gold.trending_prices
ORDER BY trending_rank;
```

## Project structure

- `assets/`: raw, silver and gold Dagster assets and asset check.
- `definitions.py`: asset graph, job, schedule and resources.
- `resources.py`: BigQuery and CoinGecko resources.
- `tests/`: unit tests.
- `.github/workflows/`: continuous integration.
- `Dockerfile` and `docker-compose.yml`: containerization; ensure ADC is available within the container without embedding secrets.

## License

MIT. See [LICENSE](LICENSE).
