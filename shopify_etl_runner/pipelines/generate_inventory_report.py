import argparse

from shopify_etl_runner.core.inventory_report import aggregate_inventory_values
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_client_db,
)

logger = get_logger("generate_inventory_report")


def main_override(client_db_name, mongo_uri, start_date=None, end_date=None):
    logger.info(f"Starting inventory report aggregation for DB: {client_db_name}")
    db = get_client_db(client_db_name, mongo_uri)
    if db is None:
        logger.error("Failed to connect to client DB.")
        return False

    config = fetch_client_config(db)
    if config is None:
        logger.error("Failed to fetch client config.")
        return False
    try:
        count = aggregate_inventory_values(db, logger=logger)
        if count is None:  # None indicates an error occurred
            logger.error(f"Inventory report aggregation failed for DB: {client_db_name}")
            return False
        logger.info(
            f"Completed inventory report aggregation for DB: {client_db_name}. Documents aggregated: {count}"
        )
        return True
    except Exception as e:
        logger.error(f"Exception during inventory report aggregation for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Generate inventory report for a client DB.")
    parser.add_argument(
        "--client-db-name", required=True, help="MongoDB database name for the client"
    )
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")
    parser.add_argument("--start-date", help="Start date for report (format: YYYY-MM-DD)")
    parser.add_argument("--end-date", help="End date for report (format: YYYY-MM-DD)")
    args = parser.parse_args()
    main_override(
        args.client_db_name, args.mongo_uri, start_date=args.start_date, end_date=args.end_date
    )


if __name__ == "__main__":
    main()
