import argparse

from shopify_etl_runner.core.excel_generator import generate_and_export_report_entry
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import (
    DEFAULT_MONGO_URI,
    fetch_client_config,
    get_admin_db,
    get_client_db,
)

logger = get_logger("export_excel")


def main_override(client_db_name, mongo_uri, start_date=None, end_date=None):
    logger.info(f"Starting Excel/CSV export for DB: {client_db_name}")
    db = get_client_db(client_db_name, mongo_uri)
    if db is None:
        logger.error("Failed to connect to client DB.")
        return False
    config = fetch_client_config(db)
    if config is None:
        logger.error("Failed to fetch client config.")
        return False
    # Get AdminDB connection for saving report totals
    admin_db = get_admin_db(mongo_uri)
    if admin_db is None:
        logger.warning("Failed to connect to AdminDB. Report totals will not be saved.")
        # Continue with export even if AdminDB connection fails
    try:
        # Pass start_date and end_date parameters if provided
        if start_date or end_date:
            logger.info(
                f"Using date range for export: start_date={start_date}, end_date={end_date}"
            )

        count = generate_and_export_report_entry(
            db, config, admin_db=admin_db, logger=logger, start_date=start_date, end_date=end_date
        )
        if count is None:  # None indicates an error occurred
            logger.error(f"Excel/CSV export failed for DB: {client_db_name}")
            return False
        logger.info(f"Completed Excel/CSV export for DB: {client_db_name}. Rows exported: {count}")
        return True
    except Exception as e:
        logger.error(f"Exception during Excel/CSV export for DB: {client_db_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Export Excel/CSV for a client DB.")
    parser.add_argument(
        "--client-db-name", required=True, help="MongoDB database name for the client"
    )
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")
    args = parser.parse_args()
    success = main_override(args.client_db_name, args.mongo_uri)
    if not success:
        import sys

        sys.exit(1)


if __name__ == "__main__":
    main()
