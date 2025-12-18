# Contributing

Thanks for considering a contribution! This project aims to be a clean, production-ready Shopify ETL runner with clear onboarding. Please follow these guidelines to keep the repo healthy.

## Quick start
1. Clone and create a virtualenv.
2. Install deps: `pip install -e .[dev]`
3. Run checks locally before opening a PR:
   - Lint: `ruff check .`
   - Format: `black --check .`
   - Types: `mypy .`
   - Tests: `pytest`

## Making changes
- Keep code formatted with Black and lint-clean with Ruff.
- Prefer small, focused PRs with clear descriptions.
- Add tests for new behavior or bug fixes when feasible.
- Avoid committing secrets; use `.env` (ignored) and keep `.env.example` updated if new vars are needed.
- For Mongo-dependent changes, prefer adding mocks/fakes in tests rather than requiring a live DB.

## Reporting issues
Include:
- What you expected vs. what happened
 - Steps to reproduce (commands, sample input)
 - Environment (OS, Python version)
 - Logs or stack traces, if available
