# Duka Scraper

Duka Scraper is a distributed crawling and analytics pipeline for Amharic and English web content. The current implementation is centered on Kafka-driven worker execution, recursive crawling, Amharic-aware parsing, and hosted Groq-based intelligence classification.

<p align="center">
	<a href="https://dukascraper.github.io">Visit the Duka Scraper site</a>
	·
	<a href="docs/README.md">Documentation</a>
</p>

## Screenshots

| Dashboard | New crawl |
|:--:|:--:|
| <img src="docs/screenshots/Screenshot%202026-10-11%20233831.png" alt="Duka Scraper dashboard with job and threat summaries" width="720"> | <img src="docs/screenshots/Screenshot%202026-10-11%20234051.png" alt="New crawl form with URL and crawl settings" width="720"> |

| Search | Threat analytics |
|:--:|:--:|
| <img src="docs/screenshots/Screenshot%202026-10-11%20234340.png" alt="Keyword search results in Duka Scraper" width="720"> | <img src="docs/screenshots/Screenshot%202026-10-11%20234809.png" alt="Threat analytics dashboard with severity summaries" width="720"> |

See the [complete screenshot gallery](docs/screenshots/README.md) for all available interface captures.

## Repository layout

```text
.github/workflows/  CI checks and Docker build jobs
app/                API, agents, shared services, language and pipeline code
configs/            Search engine and domain configuration
database/           PostgreSQL and ClickHouse schemas/bootstrap SQL
docs/               Architecture, setup, operations, pipeline and screenshots
monitoring/          Prometheus, Alertmanager and Grafana configuration
scripts/             Setup and monitoring utilities
tests/               unit/, integration/, system/ and performance/ tests
ui/                  React and TypeScript web interface
workers/             Kafka-driven crawler, parser and exporter workers
```

## Setup and verification

- Start the stack: [docs/setup/quickstart.md](docs/setup/quickstart.md)
- Run tests and checks: [CONTRIBUTING.md](CONTRIBUTING.md)
- Browse architecture and feature guides: [docs/README.md](docs/README.md)

Copy `.env.example` to `.env` for local setup. Keep `.env` and production secrets out of Git; change all development credentials before exposing services publicly.
