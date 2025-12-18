from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import get_client_db
from shopify_etl_runner.core.saleorders_location_updater import update_sale_orders_with_locations


def main_override(
    client_db_name, mongo_uri, first_time_fetch=False, start_date=None, end_date=None
):
    logger = get_logger("update_saleorders_with_locations")
    try:
        db = get_client_db(client_db_name, mongo_uri)
        if db is None:
            logger.error("Failed to connect to client DB.")
            return False
        logger.info(f"Starting update of sale orders with locations for DB: {client_db_name}")
        try:
            # Pass start_date and end_date parameters if provided
            if start_date or end_date:
                logger.info(
                    f"Using date range for update: start_date={start_date}, end_date={end_date}"
                )
                result = update_sale_orders_with_locations(
                    db, logger=logger, start_date=start_date, end_date=end_date
                )
            else:
                result = update_sale_orders_with_locations(db, logger=logger)

            if result is False:  # Explicit False indicates failure
                logger.error(
                    f"Failed to update sale orders with locations for DB: {client_db_name}"
                )
                return False
            return True
        except Exception as e:
            logger.error(
                f"Exception during update of sale orders with locations for DB: {client_db_name}: {e}"
            )
            return False
    except Exception as e:
        logger.error(f"Failed to establish MongoDB connection for DB: {client_db_name}: {e}")
        return False
