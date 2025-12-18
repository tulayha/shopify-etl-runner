import argparse

from shopify_etl_runner.core.locations import fetch_and_store_locations
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_client_db,
)

logger = get_logger("fetch_locations")


def main_override(
    client_db_name, mongo_uri, first_time_fetch=False, start_date=None, end_date=None
):
    logger.info(f"Starting locations fetch for DB: {client_db_name}")
    db = get_client_db(client_db_name, mongo_uri)
    if db is None:
        logger.error("Failed to connect to client DB.")
        return False
    config = fetch_client_config(db)
    if config is None:
        logger.error("Failed to fetch client config.")
        return False
    try:
        count = fetch_and_store_locations(db, config, logger=logger)
        if count is None:  # None indicates an error occurred
            logger.error(f"Locations fetch failed for DB: {client_db_name}")
            return False
        logger.info(f"Completed locations fetch for DB: {client_db_name}. Locations saved: {count}")
        return True
    except Exception as e:
        logger.error(f"Exception during locations fetch for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Fetch locations for a client DB.")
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
        "--start-date", help="Start date for fetching locations (format: YYYY-MM-DD)"
    )
    parser.add_argument("--end-date", help="End date for fetching locations (format: YYYY-MM-DD)")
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
