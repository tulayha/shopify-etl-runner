# ETL Pipeline Runner Commands

This document provides a quick reference for running the ETL pipeline using the new runner script.

## Basic Syntax
```bash
python -m shopify_etl_runner.runner [options]
```

## Single Client Operations

### Run a Single Step
```bash
python -m shopify_etl_runner.runner --client client_db_name --step fetch_inventory
```

### Run a Custom Sequence of Steps
```bash
python -m shopify_etl_runner.runner --client client_db_name --steps fetch_inventory,fetch_locations,generate_inventory_report
```

### Run Fetch Steps in Parallel
```bash
python -m shopify_etl_runner.runner --client client_db_name --fetches
```

### Run Report Steps in Sequence
```bash
python -m shopify_etl_runner.runner --client client_db_name --reports
```

### Run Full Pipeline (Fetches then Reports)
```bash
python -m shopify_etl_runner.runner --client client_db_name --full
```

### Run First-Time Data Fetch
```bash
python -m shopify_etl_runner.runner --client client_db_name --first-time-fetch
```

## All-Clients Operations

### Run a Single Step for All Clients
```bash
python -m shopify_etl_runner.runner --all-clients --step fetch_inventory
```

### Run a Custom Sequence for All Clients
```bash
python -m shopify_etl_runner.runner --all-clients --steps fetch_inventory,fetch_locations,generate_inventory_report
```

### Run Fetch Steps for All Clients
```bash
python -m shopify_etl_runner.runner --all-clients --fetches
```

### Run Report Steps for All Clients
```bash
python -m shopify_etl_runner.runner --all-clients --reports
```

### Run Full Pipeline for All Clients
```bash
python -m shopify_etl_runner.runner --all-clients --full
```

### Run First-Time Data Fetch for All Clients
```bash
python -m shopify_etl_runner.runner --all-clients --first-time-fetch
```

## Additional Options

### Specify Date Range
```bash
python -m shopify_etl_runner.runner --client client_db_name --fetches --start-date 2023-01-01 --end-date 2023-01-31
```

### Custom MongoDB URI
```bash
python -m shopify_etl_runner.runner --client client_db_name --full --mongo-uri mongodb://custom-host:27017/
```

## Implementation Notes

The runner script (`runner.py`) has been completely redesigned with a more composable and maintainable architecture. Key improvements include:

1. Consistent parameter passing across all pipeline steps
2. Better exception handling and resource management
3. Explicit dependency management for pipeline steps
4. Support for first-time data fetches
5. Cleaner separation of concerns between single-client and all-clients operations

The migration from the original runner script to this new implementation is now complete.
