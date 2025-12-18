import argparse

from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_client_db,
)
from shopify_etl_runner.core.purchase_orders import fetch_and_store_purchase_orders

logger = get_logger("fetch_purchase_orders")


def main_override(
    client_db_name, mongo_uri, first_time_fetch=False, start_date=None, end_date=None
):
    logger.info(f"Starting purchase orders fetch for DB: {client_db_name}")
    db = get_client_db(client_db_name, mongo_uri)
    if db is None:
        logger.error("Failed to connect to client DB.")
        return False

    config = fetch_client_config(db)
    if config is None:
        logger.error("Failed to fetch client config.")
        return False

    # Check Stocky API key at pipeline level
    STOCKY_API_KEY = config.get("StockyApiKey")
    if not STOCKY_API_KEY or str(STOCKY_API_KEY).strip().upper() == "NA":
        logger.warning("Stocky API key is missing or set to 'NA'; skipping purchase order fetch.")
        # This is not an error condition, just a configuration choice
        return True

    try:
        count = fetch_and_store_purchase_orders(db, config, logger=logger)
        if count is None:  # None indicates an error occurred
            logger.error(f"Purchase orders fetch failed for DB: {client_db_name}")
            return False
        logger.info(
            f"Completed purchase orders fetch for DB: {client_db_name}. Purchase items saved: {count}"
        )
        return True
    except Exception as e:
        logger.error(f"Exception during purchase orders fetch for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Fetch purchase orders for a client DB.")
    parser.add_argument(
        "--client-db-name", required=True, help="MongoDB database name for the client"
    )
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")
    parser.add_argument(
        "--first-time-fetch",
        action="store_true",
        help="Perform a full fetch of all inventory regardless of date",
    )
    parser.add_argument(
        "--start-date", help="Start date for fetching purchase orders (format: YYYY-MM-DD)"
    )
    parser.add_argument(
        "--end-date", help="End date for fetching purchase orders (format: YYYY-MM-DD)"
    )
    args = parser.parse_args()
    success = main_override(
        args.client_db_name,
        args.mongo_uri,
        first_time_fetch=args.first_time_fetch,
        start_date=args.start_date,
        end_date=args.end_date,
    )
    if not success:
        import sys

        sys.exit(1)


if __name__ == "__main__":
    main()
