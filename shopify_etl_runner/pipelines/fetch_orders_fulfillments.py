import argparse

from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_client_db,
)
from shopify_etl_runner.core.orders_fulfillments import fetch_and_save_orders_fulfillments


def main_override(
    client_db_name, mongo_uri, first_time_fetch=False, start_date=None, end_date=None
):
    logger = get_logger("fetch_orders_fulfillments")
    try:
        db = get_client_db(client_db_name, mongo_uri)
        if db is None:
            logger.error("Failed to connect to client DB.")
            return False

        config = fetch_client_config(db)
        if not config:
            logger.error("No configuration found for client")
            return False

        fetch_type = "first-time" if first_time_fetch else "incremental"
        date_range_str = ""
        if start_date and end_date:
            date_range_str = f" for date range {start_date} to {end_date}"
        elif start_date:
            date_range_str = f" from {start_date} onwards"
        elif end_date:
            date_range_str = f" up to {end_date}"

        logger.info(
            f"Starting {fetch_type} orders fulfillments sync for DB: {client_db_name}{date_range_str}"
        )

        try:
            count = fetch_and_save_orders_fulfillments(
                db,
                config,
                logger=logger,
                first_time_fetch=first_time_fetch,
                start_date=start_date,
                end_date=end_date,
            )
            if count is None:  # None indicates an error occurred
                logger.error(f"Orders fulfillments fetch failed for DB: {client_db_name}")
                return False
            logger.info(
                f"Completed {fetch_type} orders fulfillments fetch for DB: {client_db_name}{date_range_str}. Documents processed: {count}"
            )
            return True
        except Exception as e:
            logger.error(
                f"Exception during orders fulfillments fetch for DB: {client_db_name}: {e}"
            )
            return False
    except Exception as e:
        logger.error(f"Failed to establish MongoDB connection for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Fetch orders fulfillments for a client DB.")
    parser.add_argument(
        "--client-db-name", required=True, help="MongoDB database name for the client"
    )
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")
    parser.add_argument(
        "--first-time-fetch", action="store_true", help="Perform a first-time fetch with date range"
    )
    parser.add_argument("--start-date", help="Start date for fetch (format: YYYY-MM-DD)")
    parser.add_argument("--end-date", help="End date for fetch (format: YYYY-MM-DD)")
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
