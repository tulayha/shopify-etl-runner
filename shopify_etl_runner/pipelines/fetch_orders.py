import argparse

from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_client_db,
)
from shopify_etl_runner.core.orders import sync_orders

logger = get_logger("sync_orders")


def main_override(
    client_db_name, mongo_uri, first_time_fetch=False, start_date=None, end_date=None
):
    """
    Main entry point for the fetch_orders pipeline step.

    Args:
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI
        first_time_fetch: If True, performs a fetch using the provided date range
        start_date: Optional start date for fetching orders (format: YYYY-MM-DD)
        end_date: Optional end date for fetching orders (format: YYYY-MM-DD)

    Returns:
        bool: True if fetch was successful, False otherwise
    """

    db = get_client_db(client_db_name, mongo_uri)
    if db is None:
        logger.error("Failed to connect to client DB.")
        return False

    config = fetch_client_config(db)
    if config is None:
        logger.error("Failed to fetch client config.")
        return False

    try:
        count = sync_orders(
            db,
            config,
            logger=logger,
            first_time_fetch=first_time_fetch,
            start_date=start_date,
            end_date=end_date,
        )
        if count is None:  # None indicates an error occurred
            # logger.error(f"{fetch_type.capitalize()} order sync failed for DB: {client_db_name}")
            return False

        # logger.info(f"Completed {fetch_type} order sync for DB: {client_db_name}{date_range_str}. Orders processed: {count}")
        return True
    except Exception as e:
        logger.error(f"Exception during order sync for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Sync orders for a client DB.")
    parser.add_argument(
        "--client-db-name", required=True, help="MongoDB database name for the client"
    )
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")
    parser.add_argument(
        "--first-time-fetch",
        action="store_true",
        help="Perform a fetch using the provided date range",
    )
    parser.add_argument("--start-date", help="Start date for fetching orders (format: YYYY-MM-DD)")
    parser.add_argument("--end-date", help="End date for fetching orders (format: YYYY-MM-DD)")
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
