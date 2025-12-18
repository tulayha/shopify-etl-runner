from datetime import datetime
from typing import Any

from pymongo import UpdateOne
from pymongo.database import Database

from shopify_etl_runner.core.date_utils import parse_date_string
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import get_fetch_start_date_and_update

ORDERS_FULFILLMENTS_COLLECTION_NAME = "orders_fulfillments"
SALE_ORDERS_COLLECTION_NAME = "SaleOrders"
UPDATE_SALEORDERS_LOCATIONS_KEY = "update_saleorders_with_locations"


def update_sale_orders_with_locations(
    db: Database, logger=None, start_date=None, end_date=None
) -> int:
    """
    Update SaleOrders with location information from fulfillments and fulfillment orders.
    If both start_date and end_date are provided, updates records within that date range.
    Otherwise, uses the last update date from metadata or processes all records if no date exists.

    Args:
        db: MongoDB database connection
        logger: Optional logger instance
        start_date (str, optional): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format

    Returns:
        int: Number of SaleOrder locations updated

    Raises:
        ValueError: If required parameters are missing
        RuntimeError: If database operations fail
    """
    if logger is None:
        logger = get_logger("saleorders_location_updater")

    try:
        # Get collection references
        fulfillments_col = db[ORDERS_FULFILLMENTS_COLLECTION_NAME]
        sale_orders_col = db[SALE_ORDERS_COLLECTION_NAME]

        CLIENT_ID = db.name
        logger.info(f"Updating sale orders with locations for client {CLIENT_ID}")

        # Get date threshold for filtering updates
        try:
            # Parse provided dates if any
            start_date_dt = parse_date_string(start_date) if start_date else None
            end_date_dt = parse_date_string(end_date) if end_date else None

            # Initialize empty date filter
            date_filter = {}
            use_metadata = False

            # Log what dates we're using
            if start_date_dt and end_date_dt:
                logger.info(f"Using provided date range: {start_date} to {end_date}")
                date_filter = {"$gte": start_date_dt, "$lte": end_date_dt}
            elif start_date_dt:
                logger.info(f"Using start date only: {start_date}")
                date_filter = {"$gte": start_date_dt}
            elif end_date_dt:
                logger.info(f"Using end date only: {end_date}")
                date_filter = {"$lte": end_date_dt}
            else:
                # No valid dates provided, use metadata
                use_metadata = True
                if start_date or end_date:
                    logger.warning("Invalid date format(s). Falling back to metadata.")

            # Fall back to metadata if needed
            if use_metadata or not date_filter:
                date_threshold = get_fetch_start_date_and_update(
                    CLIENT_ID, UPDATE_SALEORDERS_LOCATIONS_KEY
                )
                if date_threshold:
                    date_filter = {"$gte": date_threshold}

            logger.info(f"Using date filter: {date_filter}")
        except Exception as e:
            error_msg = f"Failed to get date threshold: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Aggregation pipeline to join fulfillments with SaleOrders
        pipeline: list[dict[str, Any]] = []

        # Add date filter if we have one
        if date_filter:
            pipeline.append({"$match": {"updatedAt": date_filter}})
        else:
            logger.info(f"{db.name} - No date filter applied. Processing all records.")

        # Add lookup and unwind stages
        pipeline.extend(
            [
                {
                    "$lookup": {
                        "from": SALE_ORDERS_COLLECTION_NAME,
                        "localField": "order_id",
                        "foreignField": "order_id",
                        "as": "sale_order_docs",
                    }
                },
                {"$unwind": "$sale_order_docs"},
            ]
        )

        # Process documents and build bulk operations
        bulk_ops: list[UpdateOne] = []
        max_updated_at: datetime | None = None
        processed_count = 0

        try:
            logger.info("Running aggregation pipeline to join fulfillments with SaleOrders")
            cursor = fulfillments_col.aggregate(pipeline)

            for doc in cursor:
                processed_count += 1
                order_id = doc.get("order_id")
                sale_order_doc = doc.get("sale_order_docs")

                if not order_id:
                    logger.warning("Skipping document without order_id")
                    continue

                if not sale_order_doc or "agreements" not in sale_order_doc:
                    logger.debug(f"Skipping order {order_id}: No agreements found")
                    continue

                # Track max updatedAt
                doc_updated_at = doc.get("updatedAt")
                if doc_updated_at:
                    if not max_updated_at or doc_updated_at > max_updated_at:
                        max_updated_at = doc_updated_at

                # Build a lookup for line_item_id -> location from fulfillments
                lineitem_to_location = {}

                # 1. Check fulfillments (legacy logic)
                for fulfillment in doc.get("fulfillments", []):
                    if fulfillment.get("status") != "SUCCESS":
                        continue

                    location = fulfillment.get("location")
                    if not location:
                        continue

                    for fli in fulfillment.get("fulfillmentLineItems", {}).get("nodes", []):
                        line_item_id = fli.get("lineItem", {}).get("line_item_id")
                        if line_item_id:
                            if "location_id" in location:
                                location["location_id"] = str(location["location_id"])
                            lineitem_to_location[line_item_id] = location

                # 2. Check fulfillmentOrders if not found in fulfillments
                for fo in doc.get("fulfillmentOrders", {}).get("nodes", []):
                    assigned_location = None
                    if fo.get("assignedLocation") and fo["assignedLocation"].get("location"):
                        assigned_location = fo["assignedLocation"]["location"]
                        if "location_id" in assigned_location:
                            assigned_location["location_id"] = str(assigned_location["location_id"])

                    for li in fo.get("lineItems", {}).get("nodes", []):
                        line_item_obj = li.get("lineItem")
                        if line_item_obj and isinstance(line_item_obj, dict):
                            line_item_id = line_item_obj.get("line_item_id")
                            if line_item_id and assigned_location:
                                if line_item_id not in lineitem_to_location:
                                    lineitem_to_location[line_item_id] = assigned_location

                # Prepare bulk update for all sales in agreements
                for agreement in sale_order_doc.get("agreements", []):
                    valid_sales = []

                    # First pass: collect valid sales with known locations
                    for sale in agreement.get("sales", []):
                        line_item = sale.get("lineItem", {})
                        line_item_id = line_item.get("line_item_id")
                        if line_item_id and line_item_id in lineitem_to_location:
                            valid_sales.append(
                                {
                                    "line_item_id": line_item_id,
                                    "location": lineitem_to_location[line_item_id],
                                }
                            )

                    # Second pass: update all sales
                    for sale in agreement.get("sales", []):
                        line_item = sale.get("lineItem", {})
                        line_item_id = line_item.get("line_item_id")

                        if line_item_id and line_item_id in lineitem_to_location:
                            # Direct location match
                            location = lineitem_to_location[line_item_id]
                            bulk_ops.append(
                                UpdateOne(
                                    {"order_id": order_id},
                                    {"$set": {"agreements.$[].sales.$[sale].location": location}},
                                    array_filters=[{"sale.lineItem.line_item_id": line_item_id}],
                                )
                            )
                        else:
                            # Infer location from other line items if possible
                            if valid_sales:
                                inferred_location = valid_sales[0]["location"]
                                bulk_ops.append(
                                    UpdateOne(
                                        {"order_id": order_id},
                                        {
                                            "$set": {
                                                "agreements.$[].sales.$[sale].location": inferred_location,
                                                "agreements.$[].sales.$[sale].dirty_location": True,
                                            }
                                        },
                                        array_filters=[
                                            {
                                                "sale.lineItem.line_item_id": (
                                                    line_item_id if line_item_id else None
                                                )
                                            }
                                        ],
                                    )
                                )

            logger.info(f"Processed {processed_count} documents from aggregation pipeline")

        except Exception as e:
            error_msg = f"Failed to process documents from aggregation pipeline: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Execute bulk write if we have operations
        modified_count = 0
        if bulk_ops:
            try:
                logger.info(f"Executing bulk write with {len(bulk_ops)} operations")
                result = sale_orders_col.bulk_write(bulk_ops)
                modified_count = result.modified_count
                logger.info(
                    f"{db.name} - Bulk update: {modified_count} SaleOrder locations updated"
                )
            except Exception as e:
                error_msg = f"Failed to execute bulk write: {e}"
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        else:
            logger.info(f"{db.name} - No SaleOrder line_items needed updating")

        # Update fetch metadata with max_updated_at
        if max_updated_at:
            try:
                logger.info(f"Updating fetch metadata with max_updated_at: {max_updated_at}")
                get_fetch_start_date_and_update(
                    CLIENT_ID, UPDATE_SALEORDERS_LOCATIONS_KEY, last_response_max=max_updated_at
                )
            except Exception as e:
                # Log warning but don't fail the process for metadata update issues
                logger.warning(f"Failed to update fetch metadata: {e}")

        return modified_count

    except Exception as e:
        if not isinstance(e, ValueError | RuntimeError):
            error_msg = f"Unexpected error updating sale orders with locations: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e
        raise
