import argparse

from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_client_db,
)
from shopify_etl_runner.core.purchase_report import generate_purchase_report

logger = get_logger("generate_purchase_report")


def main_override(client_db_name, mongo_uri, start_date=None, end_date=None):
    logger.info(f"Starting purchase report generation for DB: {client_db_name}")
    db = get_client_db(client_db_name, mongo_uri)
    if db is None:
        logger.error("Failed to connect to client DB.")
        return False

    config = fetch_client_config(db)
    if config is None:
        logger.error("Failed to fetch client config.")
        return False

    date_range_str = ""
    if start_date and end_date:
        date_range_str = f" for date range {start_date} to {end_date}"

    try:
        count = generate_purchase_report(
            db, start_date=start_date, end_date=end_date, logger=logger
        )
        if count is None:  # None indicates an error occurred
            logger.error(
                f"Purchase report generation failed for DB: {client_db_name}{date_range_str}"
            )
            return False
        logger.info(
            f"Completed purchase report generation for DB: {client_db_name}{date_range_str}. Report documents generated: {count}"
        )
        return True
    except Exception as e:
        logger.error(f"Exception during purchase report generation for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Generate purchase report for a client DB.")
    parser.add_argument(
        "--client-db-name", required=True, help="MongoDB database name for the client"
    )
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")
    parser.add_argument("--start-date", help="Start date for report (format: YYYY-MM-DD)")
    parser.add_argument("--end-date", help="End date for report (format: YYYY-MM-DD)")
    args = parser.parse_args()
    success = main_override(
        args.client_db_name, args.mongo_uri, start_date=args.start_date, end_date=args.end_date
    )
    if not success:
        import sys

        sys.exit(1)


if __name__ == "__main__":
    main()
