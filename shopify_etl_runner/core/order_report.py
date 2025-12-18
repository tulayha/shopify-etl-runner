from datetime import datetime, timedelta
from typing import Any

import pytz
from pymongo.database import Database

from shopify_etl_runner.core.logger import get_logger

# MongoDB collection name constants
SALE_ORDERS_COLLECTION = "SaleOrders"
SALE_VALUES_COLLECTION = "SaleValues"


def generate_order_report(
    db: Database, start_date: str | None = None, end_date: str | None = None, logger=None
) -> int:
    """
    Aggregate and update SaleValues collection from SaleOrders.
    Returns the number of documents aggregated.
    Raises exceptions on critical errors.
    Args:
        db: MongoDB database connection
        start_date: Optional start date for report (format: YYYY-MM-DD)
        end_date: Optional end date for report (format: YYYY-MM-DD)
        logger: Logger instance (optional)
    """
    if logger is None:
        logger = get_logger("generate_order_report")

    try:
        # Validate collections exist
        sale_values_coll = db[SALE_VALUES_COLLECTION]

        # Clear existing data
        try:
            sale_values_coll.delete_many({})
            logger.info(f"Cleared existing data from {SALE_VALUES_COLLECTION}")
        except Exception as e:
            error_msg = f"Failed to clear existing data from {SALE_VALUES_COLLECTION}: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Create index
        try:
            sale_values_coll.create_index([("productType", 1), ("location_id", 1)], unique=True)
            logger.info(f"Created index on {SALE_VALUES_COLLECTION}")
        except Exception as e:
            error_msg = f"Failed to create index on {SALE_VALUES_COLLECTION}: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Calculate date range for aggregation
        try:
            # Use Eastern timezone consistently
            eastern_tz = pytz.timezone("US/Eastern")
            # Get yesterday's date in Eastern timezone
            yesterday = datetime.now(eastern_tz).replace(
                hour=0, minute=0, second=0, microsecond=0
            ) - timedelta(days=1)

            # Use provided date range if both start_date and end_date are available, otherwise default to current month-to-date
            if start_date and end_date:
                # Parse provided date strings (YYYY-MM-DD)
                try:
                    # Parse start date and set to beginning of day in Eastern timezone
                    parsed_start = datetime.strptime(start_date, "%Y-%m-%d")
                    start_date_obj = datetime(
                        parsed_start.year,
                        parsed_start.month,
                        parsed_start.day,
                        0,
                        0,
                        0,
                        0,
                        tzinfo=eastern_tz,
                    )

                    # Parse end date and set to end of day in Eastern timezone
                    parsed_end = datetime.strptime(end_date, "%Y-%m-%d")
                    end_date_obj = datetime(
                        parsed_end.year,
                        parsed_end.month,
                        parsed_end.day,
                        23,
                        59,
                        59,
                        999999,
                        tzinfo=eastern_tz,
                    )

                    # Validate that start date is before or equal to end date
                    if start_date_obj > end_date_obj:
                        error_msg = f"Start date {start_date} must be before or equal to end date {end_date}"
                        logger.error(error_msg)
                        raise ValueError(error_msg)
                except ValueError as e:
                    error_msg = f"Invalid date format. Expected YYYY-MM-DD, got start_date={start_date}, end_date={end_date}: {e}"
                    logger.error(error_msg)
                    raise ValueError(error_msg) from e
            else:
                # Default: current month-to-date (1st of month to yesterday) in Eastern timezone
                start_date_obj = datetime(
                    yesterday.year, yesterday.month, 1, 0, 0, 0, 0, tzinfo=eastern_tz
                )
                end_date_obj = datetime(
                    yesterday.year,
                    yesterday.month,
                    yesterday.day,
                    23,
                    59,
                    59,
                    999999,
                    tzinfo=eastern_tz,
                )

            start_date_str = start_date_obj.strftime("%Y-%m-%dT%H:%M:%SZ")
            end_date_str = end_date_obj.strftime("%Y-%m-%dT%H:%M:%SZ")

            # Log the date range being used
            if start_date and end_date:
                logger.info(
                    f"Aggregating orders for custom date range: {start_date_str} to {end_date_str}"
                )
            else:
                logger.info(
                    f"Aggregating orders using default month-to-date: {start_date_str} to {end_date_str}"
                )
        except Exception as e:
            error_msg = f"Failed to calculate date range for aggregation: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Define aggregation pipeline
        aggregation_pipeline: list[dict[str, Any]] = [
            {"$unwind": "$agreements"},
            {"$unwind": "$agreements.sales"},
            {
                "$match": {
                    "agreements.sales.lineType": {"$in": ["PRODUCT", "ADJUSTMENT"]},
                    "agreements.happenedAt": {"$gte": start_date_str, "$lte": end_date_str},
                }
            },
            {
                "$group": {
                    "_id": {
                        "productType": {
                            "$cond": [
                                {"$eq": ["$agreements.sales.lineType", "PRODUCT"]},
                                {
                                    "$cond": [
                                        {
                                            "$or": [
                                                {
                                                    "$eq": [
                                                        "$agreements.sales.lineItem.variant.product.productType",
                                                        None,
                                                    ]
                                                },
                                                {
                                                    "$eq": [
                                                        "$agreements.sales.lineItem.variant.product.productType",
                                                        "",
                                                    ]
                                                },
                                            ]
                                        },
                                        "BLANK",
                                        "$agreements.sales.lineItem.variant.product.productType",
                                    ]
                                },
                                "BLANK",
                            ]
                        },
                        "location_id": {
                            "$cond": [
                                {
                                    "$or": [
                                        {"$eq": ["$agreements.sales.location", None]},
                                        {"$eq": ["$agreements.sales.location.location_id", None]},
                                        {"$eq": ["$agreements.sales.location.location_id", ""]},
                                    ]
                                },
                                "BLANK",
                                "$agreements.sales.location.location_id",
                            ]
                        },
                    },
                    "TotalSale": {
                        "$sum": {
                            "$cond": [
                                {"$eq": ["$agreements.sales.lineType", "ADJUSTMENT"]},
                                {"$toDouble": "$agreements.sales.totalAmount"},
                                {
                                    "$multiply": [
                                        {"$toDouble": "$agreements.sales.quantity"},
                                        {
                                            "$toDouble": "$agreements.sales.lineItem.originalUnitPrice.amount"
                                        },
                                    ]
                                },
                            ]
                        }
                    },
                    "NetSale": {
                        "$sum": {
                            "$cond": [
                                {"$eq": ["$agreements.sales.lineType", "ADJUSTMENT"]},
                                {"$toDouble": "$agreements.sales.totalAmount"},
                                {
                                    "$multiply": [
                                        {
                                            "$cond": [
                                                {"$lt": ["$agreements.sales.quantity", 0]},
                                                -1,
                                                1,
                                            ]
                                        },
                                        {
                                            "$subtract": [
                                                {
                                                    "$multiply": [
                                                        {
                                                            "$abs": {
                                                                "$toDouble": "$agreements.sales.quantity"
                                                            }
                                                        },
                                                        {
                                                            "$toDouble": "$agreements.sales.lineItem.originalUnitPrice.amount"
                                                        },
                                                    ]
                                                },
                                                {
                                                    "$reduce": {
                                                        "input": "$agreements.sales.lineItem.discountAllocations",
                                                        "initialValue": 0,
                                                        "in": {
                                                            "$add": [
                                                                "$$value",
                                                                {
                                                                    "$toDouble": "$$this.allocatedAmount.amount"
                                                                },
                                                            ]
                                                        },
                                                    }
                                                },
                                            ]
                                        },
                                    ]
                                },
                            ]
                        }
                    },
                    "SaleCost": {
                        "$sum": {
                            "$cond": [
                                {"$eq": ["$agreements.sales.lineType", "PRODUCT"]},
                                {
                                    "$multiply": [
                                        {"$toDouble": "$agreements.sales.quantity"},
                                        {
                                            "$toDouble": "$agreements.sales.lineItem.variant.inventoryItem.unitCost.amount"
                                        },
                                    ]
                                },
                                0,
                            ]
                        }
                    },
                    "Markdown": {
                        "$sum": {
                            "$cond": [
                                {"$eq": ["$agreements.sales.lineType", "PRODUCT"]},
                                {
                                    "$reduce": {
                                        "input": "$agreements.sales.lineItem.discountAllocations",
                                        "initialValue": 0,
                                        "in": {
                                            "$add": [
                                                "$$value",
                                                {"$toDouble": "$$this.allocatedAmount.amount"},
                                            ]
                                        },
                                    }
                                },
                                0,
                            ]
                        }
                    },
                    "TotalQuantity": {
                        "$sum": {
                            "$cond": [
                                {"$eq": ["$agreements.sales.lineType", "PRODUCT"]},
                                {"$toDouble": "$agreements.sales.quantity"},
                                0,
                            ]
                        }
                    },
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "productType": "$_id.productType",
                    "location_id": "$_id.location_id",
                    "TotalSale": {"$round": ["$TotalSale", 2]},
                    "NetSale": {"$round": ["$NetSale", 2]},
                    "SaleCost": {"$round": ["$SaleCost", 2]},
                    "Markdown": {"$round": ["$Markdown", 2]},
                    "TotalQuantity": 1,
                }
            },
            {
                "$merge": {
                    "into": SALE_VALUES_COLLECTION,
                    "whenMatched": "merge",
                    "whenNotMatched": "insert",
                }
            },
        ]

        # Run aggregation pipeline
        try:
            logger.info(f"Running aggregation pipeline on {SALE_ORDERS_COLLECTION}")
            db[SALE_ORDERS_COLLECTION].aggregate(aggregation_pipeline)
        except Exception as e:
            error_msg = f"Failed to run aggregation pipeline: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Count and return results
        try:
            count = sale_values_coll.count_documents({})
            if count == 0:
                logger.warning(f"No documents were aggregated into {SALE_VALUES_COLLECTION}")
            else:
                logger.info(f"{db.name} - Successfully aggregated {count} sale value documents")
            return count
        except Exception as e:
            error_msg = f"Failed to count aggregated documents: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    except Exception as e:
        if not isinstance(e, ValueError | RuntimeError):
            error_msg = f"Unexpected error in generate_order_report: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e
        raise  # Re-raise the original exception
