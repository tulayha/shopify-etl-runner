import argparse

from shopify_etl_runner.core.data_transformers import update_class_codes
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_client_db,
)

logger = get_logger("update_class_codes")


def main_override(client_db_name, mongo_uri, start_date=None, end_date=None):
    logger.info(f"Starting class code update for DB: {client_db_name}")
    db = get_client_db(client_db_name, mongo_uri)
    if db is None:
        logger.error("Failed to connect to client DB.")
        return False

    config = fetch_client_config(db)
    if config is None:
        logger.error("Failed to fetch client config.")
        return False
    try:
        counts = update_class_codes(db, logger=logger)
        # Check if counts is None, which would indicate an error in the update_class_codes function
        if counts is None:
            logger.error(f"Class code update failed for DB: {client_db_name}")
            return False
        logger.info(
            f"Completed class code update for DB: {client_db_name}. Update counts: {counts}"
        )
        return True
    except Exception as e:
        logger.error(f"Exception during class code update for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Update class codes for a client DB.")
    parser.add_argument(
        "--client-db-name", required=True, help="MongoDB database name for the client"
    )
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")
    parser.add_argument(
        "--start-date", help="Start date for updating class codes (format: YYYY-MM-DD)"
    )
    parser.add_argument("--end-date", help="End date for updating class codes (format: YYYY-MM-DD)")
    args = parser.parse_args()
    main_override(
        args.client_db_name, args.mongo_uri, start_date=args.start_date, end_date=args.end_date
    )


if __name__ == "__main__":
    main()
