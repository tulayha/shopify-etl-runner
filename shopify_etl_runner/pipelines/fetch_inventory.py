import argparse

from shopify_etl_runner.core.inventory_fetch import fetch_and_store_inventory
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_client_db,
)

logger = get_logger("fetch_inventory")


def main_override(
    client_db_name, mongo_uri, first_time_fetch=False, start_date=None, end_date=None
):
    """
    Main entry point for the fetch_inventory pipeline step.

    Args:
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI
        first_time_fetch: If True, performs a full fetch of all inventory regardless of date

    Returns:
        bool: True if fetch was successful, False otherwise
    """
    fetch_type = "first-time full" if first_time_fetch else "incremental"
    logger.info(f"Starting {fetch_type} inventory fetch for DB: {client_db_name}")

    db = get_client_db(client_db_name, mongo_uri)
    if db is None:
        logger.error("Failed to connect to client DB.")
        return False

    config = fetch_client_config(db)
    if config is None:
        logger.error("Failed to fetch client config.")
        return False

    try:
        count = fetch_and_store_inventory(
            db, config, logger=logger, first_time_fetch=first_time_fetch
        )
        if count is None:  # None indicates an error occurred in fetch_and_store_inventory
            logger.error(
                f"{fetch_type.capitalize()} inventory fetch failed for DB: {client_db_name}"
            )
            return False

        logger.info(
            f"Completed {fetch_type} inventory fetch for DB: {client_db_name}. Inventory records upserted: {count}"
        )
        return True
    except Exception as e:
        logger.error(f"Exception during {fetch_type} inventory fetch for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Fetch inventory for a client DB.")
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
        "--start-date", help="Start date for fetching inventory (format: YYYY-MM-DD)"
    )
    parser.add_argument("--end-date", help="End date for fetching inventory (format: YYYY-MM-DD)")
    args = parser.parse_args()
    main_override(
        args.client_db_name,
        args.mongo_uri,
        first_time_fetch=args.first_time_fetch,
        start_date=args.start_date,
        end_date=args.end_date,
    )


if __name__ == "__main__":
    main()
