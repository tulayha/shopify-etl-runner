from datetime import datetime
from typing import Any

import pytz
from dateutil.relativedelta import relativedelta
from pymongo import UpdateOne
from pymongo.database import Database

from shopify_etl_runner.core.config import get_api_version_from_config
from shopify_etl_runner.core.data_transformers import extract_numeric_id
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import fetch_client_config
from shopify_etl_runner.core.shopify_client import shopify_graphql_request

# MongoDB collection name constants
PURCHASE_ITEMS_COLLECTION = "purchase_items"
INVENTORY_ITEMS_COLLECTION = "inventoryItems"
REPORTS_COLLECTION = "purchase_reports"


def get_store_iana_timezone(db: Database, logger=None):

    # ianaTimezone: The IANA timezone string (e.g., "America/New_York")
    # timezoneAbbreviation: The timezone abbreviation (e.g., "EST")
    # timezoneOffset: The offset from UTC as a string (e.g., "-05:00")
    # timezoneOffsetMinutes: The offset from UTC in minutes (e.g., -300)

    GRAPHQL_TIMEZONE_QUERY = """
    query GetShopTimezoneOffset {
        shop {
            ianaTimezone
            timezoneAbbreviation
            timezoneOffset
            timezoneOffsetMinutes
        }
    }
    """
    if logger is None:
        logger = get_logger("timezone")

    # Extract configuration
    config = fetch_client_config(db)
    SHOP_NAME = config.get("ShopifyStoreName")
    ACCESS_TOKEN = config.get("ShopifyAccessToken")
    API_VERSION = get_api_version_from_config(config)

    # Validate required configuration
    if not SHOP_NAME or not ACCESS_TOKEN:
        error_msg = "Missing Shopify credentials in config"
        logger.error(error_msg)
        raise ValueError(error_msg)

    # Fetch orders from Shopify GraphQL API
    data = shopify_graphql_request(GRAPHQL_TIMEZONE_QUERY, {}, SHOP_NAME, API_VERSION, ACCESS_TOKEN)
    # shopify_graphql_request now raises exceptions on critical errors

    # Validate response data structure
    if not data or not isinstance(data, dict):
        error_msg = f"Invalid response format from Shopify GraphQL API: {data}"
        logger.error(error_msg)
        raise RuntimeError(error_msg)

    if "errors" in data:
        error_msg = f"GraphQL errors: {data.get('errors')}"
        logger.error(error_msg)
        raise RuntimeError(error_msg)

    shop_data = data.get("data", {}).get("shop", {})
    if not shop_data:
        error_msg = "No shop data found in response"
        logger.error(error_msg)
        raise RuntimeError(error_msg)
    logger.info(shop_data)

    return shop_data.get("ianaTimezone")


def get_product_type(db: Database, inventory_item_id):
    """
    Get the product type for a given inventory item ID.

    Args:
        db: MongoDB database connection
        inventory_item_id: The inventory item ID to look up

    Returns:
        str: The product type, or 'BLANK' if not found or on error

    Note: This function handles exceptions internally and returns 'BLANK' on errors
    rather than propagating exceptions, as it's used in contexts where failure
    should not stop processing.
    """

    if not inventory_item_id:
        return "BLANK"

    try:
        inventory_id = inventory_item_id
        # Try to find the inventory item with both raw and formatted IDs
        inventory_item = db[INVENTORY_ITEMS_COLLECTION].find_one(
            {"InventoryId": {"$in": [f"gid://shopify/InventoryItem/{inventory_id}", inventory_id]}}
        )

        return inventory_item.get("ProductType", "BLANK") if inventory_item else "BLANK"
    except Exception:
        # Log the error but continue with default value
        # This is a non-critical lookup function, so we don't want to fail the entire process
        return "BLANK"


def update_purchase_items_product_type(db: Database, logger=None):
    """
    Efficiently update all purchase_items in the collection with the correct ProductType by looking up inventoryItems in bulk.
    Uses extract_numeric_id to normalize IDs for matching.
    Handles multiple ProductTypes for the same inventory id by using the last one found in the inventory collection.

    Args:
        db: MongoDB database connection
        logger: Optional logger instance

    Returns:
        int: Number of purchase items updated

    Raises:
        ValueError: If required parameters are missing
        RuntimeError: If database operations fail
    """
    if logger is None:
        logger = get_logger("update_purchase_items_product_type")

    try:
        # 1. Build a mapping from normalized InventoryId (string) to ProductType
        # logger.info("Building inventory ID to ProductType mapping")
        inventory_cursor = db[INVENTORY_ITEMS_COLLECTION].find(
            {}, {"InventoryId": 1, "ProductType": 1}
        )
        inventory_map = {}
        for inv in inventory_cursor:
            inv_id = inv.get("InventoryId")
            if inv_id:
                norm_id = extract_numeric_id(inv_id)  # This will be a string
                # If multiple ProductTypes exist for the same inventory id, the last one in the cursor will be used
                inventory_map[norm_id] = inv.get("ProductType", "BLANK")

        # logger.info(f"Built mapping with {len(inventory_map)} inventory items")
    except Exception as e:
        error_msg = f"Failed to build inventory mapping: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    try:
        # 2. Prepare bulk update operations
        # logger.info("Preparing purchase item updates")
        purchase_cursor = db[PURCHASE_ITEMS_COLLECTION].find({}, {"_id": 1, "inventory_item_id": 1})
        updates = []
        for item in purchase_cursor:
            if "_id" not in item:
                logger.warning("Skipping purchase item without _id")
                continue

            inv_id = item.get("inventory_item_id")
            if inv_id is not None:
                norm_id = str(inv_id)  # Convert int to string for matching
                product_type = inventory_map.get(norm_id, "BLANK")
            else:
                product_type = "BLANK"

            updates.append(UpdateOne({"_id": item["_id"]}, {"$set": {"ProductType": product_type}}))
    except Exception as e:
        error_msg = f"Failed to prepare purchase item updates: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    # 3. Execute bulk update
    if updates:
        try:
            # logger.info(f"Executing bulk update for {len(updates)} purchase items")
            result = db[PURCHASE_ITEMS_COLLECTION].bulk_write(updates)
            updated_count = result.modified_count
            logger.info(f"Updated {updated_count} purchase_items with ProductType")
            return updated_count
        except Exception as e:
            error_msg = f"Failed to execute bulk update: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e
    else:
        logger.info("No purchase_items to update")
        return 0


def generate_purchase_report(
    db: Database, start_date: str | None = None, end_date: str | None = None, logger=None
) -> int:
    """
    Generate reports for received and expected purchase items, store in purchase_reports collection.

    Args:
        db: MongoDB database connection
        start_date: Optional start date for report (format: YYYY-MM-DD)
        end_date: Optional end date for report (format: YYYY-MM-DD)
        logger: Optional logger instance

    Returns:
        int: The total number of report documents generated

    Raises:
        ValueError: If required parameters are missing
        RuntimeError: If critical database operations fail
    """
    if logger is None:
        logger = get_logger("generate_purchase_report")

    # Set up the reports collection and indexes
    try:
        # logger.info("Setting up purchase_reports collection")
        db[REPORTS_COLLECTION].drop()
        db[REPORTS_COLLECTION].create_index(
            [("report_type", 1), ("onOrderForMonth", 1), ("ProductType", 1), ("location_id", 1)],
            unique=True,
        )
        # logger.info("Successfully created purchase_reports collection and indexes")
    except Exception as e:
        error_msg = f"Failed to set up purchase_reports collection and indexes: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    # Get distinct product types
    try:
        # logger.info("Fetching distinct product types")
        product_types = db[INVENTORY_ITEMS_COLLECTION].distinct("ProductType")
        if not product_types:
            logger.warning("No product types found, using default 'BLANK'")
            product_types = ["BLANK"]

        # Normalize product types
        product_types = [str(pt) if pt is not None else "BLANK" for pt in product_types]
        product_types = [pt if pt != "" else "BLANK" for pt in product_types]
        product_types = sorted(set(product_types))

        # Ensure 'BLANK' is included
        if "BLANK" not in product_types:
            product_types.append("BLANK")

        # logger.info(f"Found {len(product_types)} distinct product types")
    except Exception as e:
        logger.error(f"Failed to fetch ProductType values: {e}")
        logger.warning("Using default 'BLANK' product type")
        product_types = ["BLANK"]
    # Set up timezone and date calculations
    try:
        try:
            store_iana_timezone = get_store_iana_timezone(db, logger)
            if store_iana_timezone is None:
                store_iana_timezone = "US/Eastern"
            tz = pytz.timezone(store_iana_timezone)
        except Exception as e:
            logger.error(f"Failed to get store IANA timezone: {e}")
            tz = pytz.timezone("US/Eastern")
        # Get yesterday's date in Eastern timezone
        yesterday = datetime.now(tz).replace(
            hour=0, minute=0, second=0, microsecond=0
        ) - relativedelta(days=1)

        # Use provided date range if both start_date and end_date are available, otherwise default to current month-to-date
        if start_date and end_date:
            # Parse provided date strings (YYYY-MM-DD)
            try:
                # Parse start date and set to beginning of day in Eastern timezone
                parsed_start = datetime.strptime(start_date, "%Y-%m-%d")
                report_start_date = datetime(
                    parsed_start.year, parsed_start.month, parsed_start.day, 0, 0, 0, 0, tzinfo=tz
                )

                # Parse end date and set to end of day in Eastern timezone
                parsed_end = datetime.strptime(end_date, "%Y-%m-%d")
                report_end_date = datetime(
                    parsed_end.year, parsed_end.month, parsed_end.day, 0, 0, 0, 0, tzinfo=tz
                )

                # Validate that start date is before or equal to end date
                if report_start_date > report_end_date:
                    error_msg = (
                        f"Start date {start_date} must be before or equal to end date {end_date}"
                    )
                    logger.error(error_msg)
                    raise ValueError(error_msg)
            except ValueError as e:
                error_msg = f"Invalid date format. Expected YYYY-MM-DD, got start_date={start_date}, end_date={end_date}: {e}"
                logger.error(error_msg)
                raise ValueError(error_msg) from e
        else:
            # Default: current month-to-date (1st of month to yesterday) in Eastern timezone
            report_start_date = datetime(yesterday.year, yesterday.month, 1, 0, 0, 0, 0, tzinfo=tz)
            report_end_date = datetime(
                yesterday.year, yesterday.month, yesterday.day, 0, 0, 0, 0, tzinfo=tz
            )

        # Extract month from start date for reporting purposes
        report_month = report_start_date.strftime("%Y-%m")

        # Log the date range being used
        if start_date and end_date:
            logger.info(
                f"Using custom date range: {report_start_date.strftime('%Y-%m-%d')} to {report_end_date.strftime('%Y-%m-%d')}"
            )
        else:
            logger.info(
                f"Using default month-to-date: {report_start_date.strftime('%Y-%m-%d')} to {report_end_date.strftime('%Y-%m-%d')}"
            )
        logger.info(f"Report month: {report_month}")
    except Exception as e:
        error_msg = f"Failed to initialize date calculations: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    def aggregate_results(results):
        """
        Aggregate results by product type, month, and location.

        Args:
            results: List of result documents to aggregate

        Returns:
            list: Sorted list of aggregated results
        """
        try:
            aggregated_results = {}
            for result in results:
                product_type = result.get("ProductType", "BLANK")
                on_order_for_month = result.get("onOrderForMonth", "N/A")
                location_id = result.get("location_id")
                key = (product_type, on_order_for_month, location_id)

                if key not in aggregated_results:
                    aggregated_results[key] = {
                        "ProductType": product_type,
                        "ReceivedAtRetail": 0.0,
                        "ReceivedAtCost": 0.0,
                        "onOrderForMonth": on_order_for_month,
                        "location_id": location_id,
                    }

                aggregated_results[key]["ReceivedAtRetail"] += result.get("ReceivedAtRetail", 0.0)
                aggregated_results[key]["ReceivedAtCost"] += result.get("ReceivedAtCost", 0.0)

            # Round values for consistency
            for result in aggregated_results.values():
                result["ReceivedAtRetail"] = round(result["ReceivedAtRetail"], 2)
                result["ReceivedAtCost"] = round(result["ReceivedAtCost"], 2)

            return sorted(
                aggregated_results.values(),
                key=lambda x: (str(x["ProductType"]), str(x["location_id"])),
            )
        except Exception as e:
            logger.error(f"Error aggregating results: {e}")
            # This is an internal helper function, so we'll re-raise to be handled by the caller
            raise

    def ensure_all_product_types(results, onOrderForMonth, product_types):
        """
        Ensure all product types and locations are represented in results.

        Args:
            results: List of result documents
            onOrderForMonth: Month string for the report
            product_types: List of all product types to include

        Returns:
            list: Complete results with all product types and locations
        """
        try:
            # Get existing keys and location IDs
            existing_keys = {(r.get("ProductType", "BLANK"), r.get("location_id")) for r in results}
            location_ids = set(r.get("location_id") for r in results)
            complete_results = results.copy()

            # Add missing combinations
            for product_type in product_types:
                for location_id in location_ids or [None]:
                    if (product_type, location_id) not in existing_keys:
                        complete_results.append(
                            {
                                "ProductType": product_type,
                                "ReceivedAtRetail": 0.0,
                                "ReceivedAtCost": 0.0,
                                "onOrderForMonth": onOrderForMonth,
                                "location_id": location_id,
                            }
                        )

            # Normalize product types
            for result in complete_results:
                if result.get("ProductType") is None:
                    result["ProductType"] = "BLANK"

            return sorted(
                complete_results, key=lambda x: (str(x["ProductType"]), str(x["location_id"]))
            )
        except Exception as e:
            logger.error(f"Error ensuring all product types: {e}")
            # This is an internal helper function, so we'll re-raise to be handled by the caller
            raise

    def save_report_to_db(report_type, results, onOrderForMonth):
        """
        Save aggregated report results to the database.

        Args:
            report_type: Type of report ('received' or 'expected')
            results: List of result documents to save
            onOrderForMonth: Month string for the report

        Raises:
            RuntimeError: If database operations fail
        """
        try:
            aggregated_results = {}
            timestamp = datetime.now(pytz.timezone("US/Eastern"))
            # logger.info(f"Saving {report_type} report for {onOrderForMonth} with {len(results)} results")

            # Aggregate by key
            for result in results:
                product_type = result.get("ProductType", "BLANK")
                location_id = result.get("location_id")
                key = (report_type, onOrderForMonth, product_type, location_id)

                if key not in aggregated_results:
                    aggregated_results[key] = {
                        "report_type": report_type,
                        "ProductType": product_type,
                        "ReceivedAtRetail": 0.0,
                        "ReceivedAtCost": 0.0,
                        "onOrderForMonth": onOrderForMonth,
                        "created_at": timestamp,
                        "location_id": location_id,
                    }

                aggregated_results[key]["ReceivedAtRetail"] += result.get("ReceivedAtRetail", 0.0)
                aggregated_results[key]["ReceivedAtCost"] += result.get("ReceivedAtCost", 0.0)

            # Save each document
            bulk_ops = []
            for report_doc in aggregated_results.values():
                report_doc["ReceivedAtRetail"] = round(report_doc["ReceivedAtRetail"], 2)
                report_doc["ReceivedAtCost"] = round(report_doc["ReceivedAtCost"], 2)
                report_doc["created_at"] = timestamp

                # Create update operation
                bulk_ops.append(
                    UpdateOne(
                        {
                            "report_type": report_doc["report_type"],
                            "onOrderForMonth": report_doc["onOrderForMonth"],
                            "ProductType": report_doc["ProductType"],
                            "location_id": report_doc["location_id"],
                        },
                        {"$set": report_doc},
                        upsert=True,
                    )
                )

            # Execute bulk write if we have operations
            if bulk_ops:
                result = db[REPORTS_COLLECTION].bulk_write(bulk_ops)
                # logger.info(f"Saved {len(bulk_ops)} {report_type} report documents for {onOrderForMonth}")
            # else:
            # logger.info(f"No {report_type} report documents to save for {onOrderForMonth}")

        except Exception as e:
            error_msg = f"Failed to save {report_type} report for {onOrderForMonth}: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    # Update ProductType for all purchase_items before running pipelines
    try:
        # logger.info("Updating ProductType for all purchase items")
        update_purchase_items_product_type(db, logger)
    except Exception as e:
        error_msg = f"Failed to update purchase items product types: {e}"
        logger.error(error_msg)
        # Continue with report generation even if product type update fails
        logger.warning("Continuing with report generation despite product type update failure")

    try:
        # Set up date ranges for reports - use the already calculated report_start_date and report_end_date
        # These are already properly set with Eastern timezone
        start_dt = report_start_date
        # For the end date in the pipeline, we need the exclusive upper bound
        # which is the first moment of the next day after report_end_date
        end_dt = report_end_date
        logger.info(f"Using date range for MongoDB pipeline: {start_dt} to {end_dt}")

        # Received pipeline - for items received in the current month
        # logger.info("Building received items pipeline")
        received_pipeline: list[dict[str, Any]] = [
            {"$match": {"received_at": {"$ne": None, "$gte": start_dt, "$lte": end_dt}}},
            {
                "$group": {
                    "_id": {
                        "ProductType": {
                            "$cond": {
                                "if": {
                                    "$or": [
                                        {"$eq": ["$ProductType", None]},
                                        {"$eq": ["$ProductType", ""]},
                                    ]
                                },
                                "then": "BLANK",
                                "else": "$ProductType",
                            }
                        },
                        "location_id": {
                            "$cond": [
                                {
                                    "$or": [
                                        {"$eq": ["$shopify_receive_location_id", None]},
                                        {"$eq": ["$shopify_receive_location_id", ""]},
                                    ]
                                },
                                "BLANK",
                                "$shopify_receive_location_id",
                            ]
                        },
                    },
                    "ReceivedAtRetail": {"$sum": {"$multiply": ["$quantity", "$retail_price"]}},
                    "ReceivedAtCost": {"$sum": {"$multiply": ["$quantity", "$cost_price"]}},
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "ProductType": "$_id.ProductType",
                    "location_id": "$_id.location_id",
                    "ReceivedAtRetail": {"$round": ["$ReceivedAtRetail", 2]},
                    "ReceivedAtCost": {"$round": ["$ReceivedAtCost", 2]},
                    "onOrderForMonth": report_month,
                }
            },
        ]

        # Execute received pipeline
        # logger.info("Executing received items pipeline")
        try:
            received_results = list(db[PURCHASE_ITEMS_COLLECTION].aggregate(received_pipeline))
            # logger.info(f"Found {len(received_results)} raw received results")

            # Process and save received results
            received_results = ensure_all_product_types(
                received_results, report_month, product_types
            )
            received_results = aggregate_results(received_results)
            save_report_to_db("received", received_results, report_month)
            # logger.info(f"Successfully processed and saved received report for {report_month}")
        except Exception as e:
            error_msg = f"Failed to process received items report: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Expected pipeline - for items not yet received but expected
        # logger.info("Building expected items pipeline")
        # Use report_start_date as reference date for month offset calculations
        ref_dt = report_start_date
        end_date_expected = start_dt + relativedelta(months=13)
        expected_pipeline: list[dict[str, Any]] = [
            {
                "$match": {
                    "$or": [{"received_at": {"$eq": None}}, {"received_at": {"$gt": end_dt}}],
                    "expected_on": {"$ne": None, "$gte": start_dt, "$lt": end_date_expected},
                }
            },
            {
                "$addFields": {
                    "monthOffset": {
                        "$add": [
                            {
                                "$multiply": [
                                    {"$subtract": [{"$year": "$expected_on"}, {"$year": ref_dt}]},
                                    12,
                                ]
                            },
                            {"$subtract": [{"$month": "$expected_on"}, {"$month": ref_dt}]},
                        ]
                    }
                }
            },
            {
                "$group": {
                    "_id": {
                        "monthOffset": "$monthOffset",
                        "ProductType": {
                            "$cond": {
                                "if": {
                                    "$or": [
                                        {"$eq": ["$ProductType", None]},
                                        {"$eq": ["$ProductType", ""]},
                                    ]
                                },
                                "then": "BLANK",
                                "else": "$ProductType",
                            }
                        },
                        "location_id": {
                            "$cond": [
                                {
                                    "$or": [
                                        {"$eq": ["$shopify_receive_location_id", None]},
                                        {"$eq": ["$shopify_receive_location_id", ""]},
                                    ]
                                },
                                "BLANK",
                                "$shopify_receive_location_id",
                            ]
                        },
                    },
                    "ReceivedAtRetail": {"$sum": {"$multiply": ["$quantity", "$retail_price"]}},
                    "ReceivedAtCost": {"$sum": {"$multiply": ["$quantity", "$cost_price"]}},
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "ProductType": "$_id.ProductType",
                    "location_id": "$_id.location_id",
                    "ReceivedAtRetail": {"$round": ["$ReceivedAtRetail", 2]},
                    "ReceivedAtCost": {"$round": ["$ReceivedAtCost", 2]},
                    "onOrderForMonth": {
                        "$cond": {
                            "if": {"$eq": ["$_id.monthOffset", 0]},
                            "then": "On Order Current Month",
                            "else": {"$concat": ["On Order +", {"$toString": "$_id.monthOffset"}]},
                        }
                    },
                }
            },
            {"$sort": {"onOrderForMonth": 1, "ProductType": 1, "location_id": 1}},
        ]

        # Execute expected pipeline
        # logger.info("Executing expected items pipeline")
        try:
            expected_results = list(db[PURCHASE_ITEMS_COLLECTION].aggregate(expected_pipeline))
            # logger.info(f"Found {len(expected_results)} raw expected results")

            # Process expected results for each month offset
            success_count = 0
            for i in range(0, 12):
                month_offset = "On Order Current Month" if i == 0 else f"On Order +{i}"
                # logger.info(f"Processing expected items for {month_offset}")

                try:
                    # Filter results for this month offset
                    month_results = [
                        r for r in expected_results if r.get("onOrderForMonth") == month_offset
                    ]

                    # Process and save results for this month
                    month_results = ensure_all_product_types(
                        month_results, month_offset, product_types
                    )
                    month_results = aggregate_results(month_results)
                    save_report_to_db("expected", month_results, month_offset)
                    success_count += 1
                except Exception as e:
                    # Log error but continue with other months
                    logger.error(f"Failed to process expected items for {month_offset}: {e}")

            # logger.info(f"Successfully processed {success_count} out of 12 month offsets")
            if success_count == 0:
                raise RuntimeError("Failed to process any month offsets for expected items")
        except Exception as e:
            if not str(e).startswith("Failed to process any month"):
                error_msg = f"Failed to process expected items report: {e}"
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
            else:
                raise

        # Count total documents and return
        try:
            total_docs = db[REPORTS_COLLECTION].count_documents({})
            logger.info(f"{db.name} - Generated {total_docs} purchase report documents")
            return total_docs
        except Exception as e:
            error_msg = f"Failed to count generated documents: {e}"
            logger.error(error_msg)
            # Not raising here as the reports might have been generated successfully
            return 0
    except Exception as e:
        error_msg = f"Failed to generate purchase reports: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e
