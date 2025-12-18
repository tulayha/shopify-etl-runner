from typing import Any

import requests
from pymongo import UpdateOne
from pymongo.database import Database

from shopify_etl_runner.core.config import DEFAULT_STOCKY_API_URL
from shopify_etl_runner.core.data_transformers import convert_utc_to_est, str_to_est_datetime
from shopify_etl_runner.core.logger import get_logger

# MongoDB collection name constants
PURCHASE_ITEMS_COLLECTION_DEFAULT = "purchase_items"
INVENTORY_COLLECTION_NAME_DEFAULT = "inventoryItems"


def fetch_and_store_purchase_orders(db: Database, config: dict[str, Any], logger=None) -> int:
    """
    Fetch purchase orders from Stocky/Shopify and store/update in MongoDB.

    Args:
        db: MongoDB database connection
        config: Configuration dictionary containing Shopify/Stocky credentials
        logger: Optional logger instance

    Returns:
        int: Number of purchase items upserted

    Raises:
        ValueError: If required parameters are missing
        RuntimeError: If API requests or database operations fail
    """
    if logger is None:
        logger = get_logger("fetch_purchase_orders")

    API_URL = config.get("STOCKY_API_URL", DEFAULT_STOCKY_API_URL)
    SHOP_NAME = config.get("ShopifyStoreName")
    STOCKY_API_KEY = config.get("StockyApiKey")
    COLLECTION_NAME = config.get("PURCHASE_ITEMS_COLLECTION", PURCHASE_ITEMS_COLLECTION_DEFAULT)

    # Validate required configuration
    if not SHOP_NAME or not STOCKY_API_KEY:
        error_msg = "Missing Stocky/Shopify credentials in config"
        logger.error(error_msg)
        raise ValueError(error_msg)

    HEADERS = {
        "Store-Name": f"{SHOP_NAME}.myshopify.com",
        "Authorization": f"API KEY={STOCKY_API_KEY}",
    }

    # Initialize MongoDB collection
    try:
        purchase_collection = db[COLLECTION_NAME]
        # Create a unique compound index on id and purchase_order_id if it doesn't exist
        purchase_collection.create_index(
            [("id", 1), ("purchase_order_id", 1)], unique=True, background=True
        )
        logger.info(
            f"Ensured unique compound index on id and purchase_order_id for {COLLECTION_NAME}"
        )
    except Exception as e:
        error_msg = f"Failed to access collection {COLLECTION_NAME} or create index: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    # Empty the collection before inserting new data
    try:
        purchase_collection.delete_many({})
        logger.info(f"Successfully emptied {COLLECTION_NAME} collection")
    except Exception as e:
        error_msg = f"Failed to empty {COLLECTION_NAME} collection: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    # Fetch purchase orders from Stocky API
    try:
        logger.info(f"Fetching purchase orders from {API_URL}")
        response = requests.get(API_URL, headers=HEADERS, timeout=30)
        response.raise_for_status()
        response_data = response.json()
    except requests.exceptions.Timeout as e:
        error_msg = "Timeout while fetching purchase orders from Stocky API"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e
    except requests.exceptions.HTTPError as e:
        error_msg = f"HTTP error fetching purchase orders: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e
    except requests.exceptions.RequestException as e:
        error_msg = f"Network error fetching purchase orders: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e
    except ValueError as e:
        error_msg = f"Invalid JSON response from Stocky API: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    # Process response data
    if isinstance(response_data, dict) and "purchase_orders" in response_data:
        purchase_orders = response_data["purchase_orders"]
    elif isinstance(response_data, dict):
        purchase_orders = [response_data]
    elif isinstance(response_data, list):
        purchase_orders = response_data
    else:
        error_msg = f"Unexpected response format from Stocky API: {type(response_data)}"
        logger.error(error_msg)
        raise RuntimeError(error_msg)

    # Process purchase orders
    logger.info(f"Processing {len(purchase_orders)} purchase orders")
    processed_items = []
    invalid_count = 0

    for po in purchase_orders:
        if not isinstance(po, dict):
            logger.warning(f"Invalid purchase order format: {po}")
            invalid_count += 1
            continue

        po_id = po.get("id")
        if not po_id:
            logger.warning("Skipping purchase order with missing ID")
            invalid_count += 1
            continue

        shopify_receive_location_id = (
            str(po.get("shopify_receive_location_id"))
            if po.get("shopify_receive_location_id")
            else ""
        )
        expected_on = (
            str_to_est_datetime(po.get("expected_on", "")) if po.get("expected_on") else None
        )
        purchase_items = po.get("purchase_items", []) or []

        if not isinstance(purchase_items, list):
            logger.warning(f"Invalid purchase_items format for PO {po_id}: {purchase_items}")
            invalid_count += 1
            continue

        # Process each item in the purchase order
        for item in purchase_items:
            if not isinstance(item, dict):
                logger.warning(f"Invalid item format in PO {po_id}: {item}")
                continue

            if not item.get("id"):
                logger.warning(f"Skipping item with missing ID in PO {po_id}")
                continue

            try:
                processed_item = item.copy()
                processed_item["purchase_order_id"] = po_id
                processed_item["shopify_receive_location_id"] = shopify_receive_location_id
                processed_item["expected_on"] = expected_on
                processed_item["updated_at"] = (
                    str_to_est_datetime(item.get("updated_at", ""))
                    if item.get("updated_at")
                    else None
                )
                processed_item["received_at"] = (
                    str_to_est_datetime(item.get("received_at", ""))
                    if item.get("received_at")
                    else None
                )
                processed_item["created_at"] = (
                    convert_utc_to_est(po.get("created_at", "")) if po.get("created_at") else None
                )
                processed_item["ordered_at"] = (
                    convert_utc_to_est(po.get("ordered_at", "")) if po.get("ordered_at") else None
                )

                # Convert numeric fields
                try:
                    processed_item["cost_price"] = (
                        float(processed_item["cost_price"])
                        if processed_item.get("cost_price") is not None
                        else 0.0
                    )
                    processed_item["retail_price"] = (
                        float(processed_item["retail_price"])
                        if processed_item.get("retail_price") is not None
                        else 0.0
                    )
                except (ValueError, TypeError) as e:
                    logger.warning(
                        f"Error converting price values for item {processed_item.get('id')} in PO {po_id}: {e}"
                    )
                    processed_item["cost_price"] = 0.0
                    processed_item["retail_price"] = 0.0

                processed_items.append(processed_item)
            except Exception as e:
                logger.warning(f"Error processing item in PO {po_id}: {e}")

    if invalid_count > 0:
        logger.warning(f"Skipped {invalid_count} invalid purchase orders")

    # Save processed items to MongoDB
    saved_count = 0
    if not processed_items:
        logger.info("No valid purchase items to save")
        return 0

    # logger.info(f"Preparing to save {len(processed_items)} purchase items to MongoDB")
    try:
        operations = [
            UpdateOne(
                {"id": item["id"], "purchase_order_id": item["purchase_order_id"]},
                {"$set": item},
                upsert=True,
            )
            for item in processed_items
            if item.get("id") and item.get("purchase_order_id")
        ]

        if not operations:
            logger.warning("No valid operations to perform after filtering")
            return 0

        result = purchase_collection.bulk_write(operations, ordered=False)
        saved_count = result.upserted_count + result.modified_count
        logger.info(f"{db.name} - Successfully saved {saved_count} purchase items to MongoDB")
    except Exception as e:
        error_msg = f"Failed to write purchase items to MongoDB: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    return saved_count
