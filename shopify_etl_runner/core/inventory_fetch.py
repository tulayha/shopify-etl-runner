import uuid
from datetime import datetime, timedelta
from typing import Any

import pytz
from pymongo import UpdateOne
from pymongo.database import Database

from shopify_etl_runner.core.config import get_api_version_from_config
from shopify_etl_runner.core.data_transformers import convert_utc_to_est, extract_numeric_id
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import get_fetch_start_date_and_update
from shopify_etl_runner.core.shopify_client import shopify_graphql_request

# MongoDB collection name constants
INVENTORY_COLLECTION_NAME_DEFAULT = "inventoryItems"


def fetch_and_store_inventory(
    db: Database, config: dict[str, Any], logger=None, first_time_fetch=False
) -> int:
    """
    Fetch inventory from Shopify and store/update in MongoDB.
    Returns the number of inventory records upserted.
    Raises exceptions on critical errors to ensure proper error propagation.

    Args:
        db: MongoDB database connection
        config: Configuration dictionary
        logger: Optional logger instance
        first_time_fetch: If True, fetches all inventory regardless of date (full fetch)
    """
    if logger is None:
        logger = get_logger("fetch_inventory")

    SHOPIFY_API_TOKEN = config.get("ShopifyAccessToken")
    SHOP_NAME = config.get("ShopifyStoreName")
    API_VERSION = get_api_version_from_config(config)
    if not SHOPIFY_API_TOKEN or not SHOP_NAME:
        error_msg = "Missing Shopify credentials in config."
        logger.error(error_msg)
        raise ValueError(error_msg)

    COLLECTION_NAME = config.get("INVENTORY_COLLECTION_NAME", INVENTORY_COLLECTION_NAME_DEFAULT)

    # Define the query with RELEVANCE sort key
    QUERY = """
    query GetInventoryVariantsWithPricingAndLocations($cursor: String, $query: String) {
      productVariants(first: 10, after: $cursor, query: $query, sortKey: RELEVANCE) {
        edges {
          node {
            id
            title
            sku
            barcode
            createdAt
            updatedAt
            price
            compareAtPrice
            product {
              productType
            }
            inventoryItem {
              id
              sku
              tracked
              unitCost {
                amount
                currencyCode
              }
              createdAt
              updatedAt
              inventoryLevels(first: 10) {
                edges {
                  node {
                    id
                    location {
                      id
                      name
                    }
                    quantities(names: [\"available\"]) {
                      name
                      quantity
                    }
                    updatedAt
                  }
                }
              }
            }
          }
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
    """

    collection = db[COLLECTION_NAME]

    # Create a unique compound index on VariantId and StoreLocation if it doesn't exist
    try:
        collection.create_index(
            [("VariantId", 1), ("StoreLocation", 1)], unique=True, background=True
        )
        logger.info(
            f"Ensured unique compound index on VariantId and StoreLocation for {COLLECTION_NAME}"
        )
    except Exception as e:
        logger.warning(f"Failed to create index: {e}")
    upserted_count = 0
    CLIENT_ID = db.name
    if not CLIENT_ID:
        error_msg = "Missing ClientId in config."
        logger.error(error_msg)
        raise ValueError(error_msg)
    # Get the date threshold from centralized logic
    # For first_time_fetch=True, this will be handled in the function
    # For inventory with no threshold, this will return empty string
    date_threshold = get_fetch_start_date_and_update(
        CLIENT_ID, COLLECTION_NAME, first_time_fetch=first_time_fetch
    )

    # Calculate tomorrow's date for the full fetch query

    # Set up query variables based on threshold
    if not date_threshold or first_time_fetch:
        # Empty threshold or first_time_fetch means full data fetch
        # Use updated_at < tomorrow's date to fetch all inventory
        # Get tomorrow's date in ISO format
        tomorrow = (datetime.now(pytz.UTC) + timedelta(days=2)).strftime("%Y-%m-%dT00:00:00Z")

        logger.info(f"{CLIENT_ID} - Performing full inventory fetch with updated_at < {tomorrow}")
        variables = {"query": f"updated_at:<'{tomorrow}'", "cursor": None}
    else:
        # Normal incremental fetch with date filter
        logger.info(
            f"{CLIENT_ID} - Performing incremental inventory fetch with date filter: updated_at > {date_threshold}"
        )
        variables = {"query": f"updated_at:>'{date_threshold}'", "cursor": None}

    # QUERY is already defined completely
    max_updated_at = None
    # Performance constants
    BATCH_SIZE = 100
    LOG_INTERVAL = 500
    batch_ops: list[UpdateOne] = []
    while True:
        try:
            # QUERY is already set above based on whether it's a full or incremental fetch
            result = shopify_graphql_request(
                QUERY, variables, SHOP_NAME, API_VERSION, SHOPIFY_API_TOKEN
            )
            if result is None:
                error_msg = "Shopify GraphQL request failed after retries."
                logger.error(error_msg)
                raise RuntimeError(error_msg)
        except Exception as e:
            error_msg = f"GraphQL query failed: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e
        product_variants = result.get("data", {}).get("productVariants", {})
        edges = product_variants.get("edges", [])
        page_info = product_variants.get("pageInfo", {})

        for edge in edges:
            variant = edge.get("node", {})
            inventory_item = variant.get("inventoryItem", {})
            inventory_levels = inventory_item.get("inventoryLevels", {}).get("edges", [])
            unit_cost = inventory_item.get("unitCost")
            tracked = inventory_item.get("tracked", False)
            inventory_id = inventory_item.get("id", "")
            for inv_edge in inventory_levels:
                inventory_level = inv_edge.get("node", {})
                location = inventory_level.get("location", {})
                location_id = location.get("id", "")
                numeric_location_id = extract_numeric_id(location_id) if location_id else None
                quantities = inventory_level.get("quantities", [])
                available_quantity = (
                    quantities[0].get("quantity", 0) if quantities and len(quantities) > 0 else 0
                )
                cost = float(unit_cost.get("amount", 0.0)) if unit_cost else 0.0
                product_data = {
                    "Product_Id": str(uuid.uuid4()),
                    "Name": variant.get("title", ""),
                    "AvailableQuantity": available_quantity,
                    "Type": "ProductVariant",
                    "CreatedAt": convert_utc_to_est(variant.get("createdAt", "")),
                    "UpdatedAt": convert_utc_to_est(variant.get("updatedAt", "")),
                    "FullfilmentID": inventory_level.get("id", ""),
                    "RefundID": "",
                    "Sku": variant.get("sku", ""),
                    "Barcode": variant.get("barcode", ""),
                    "ShopifyId": variant.get("id", ""),
                    "VariantId": variant.get("id", ""),
                    "InventoryId": inventory_id,
                    "ClassCode": "",
                    "ProductType": variant.get("product", {}).get("productType", ""),
                    "StoreLocation": location.get("name", ""),
                    "Status": "Active",
                    "Price": float(variant.get("price", 0.0)),
                    "CompareAtPrice": float(variant.get("compareAtPrice") or 0.0),
                    "Cost": cost,
                    "Tracked": tracked,
                    "LocationId": numeric_location_id,
                    "LocationName": location.get("name", ""),
                }
                batch_ops.append(
                    UpdateOne(
                        {
                            "VariantId": product_data["VariantId"],
                            "StoreLocation": product_data["StoreLocation"],
                        },
                        {"$set": product_data},
                        upsert=True,
                    )
                )
                upserted_count += 1
                if len(batch_ops) >= BATCH_SIZE:
                    try:
                        collection.bulk_write(batch_ops, ordered=False)
                        batch_ops.clear()
                    except Exception as e:
                        error_msg = f"Error during bulk write operation: {e}"
                        logger.error(error_msg)
                        raise RuntimeError(error_msg) from e
                    # After batch upsert, update the metadata with the max_updated_at
                    if max_updated_at:
                        try:
                            get_fetch_start_date_and_update(
                                CLIENT_ID, COLLECTION_NAME, last_response_max=max_updated_at
                            )
                            max_updated_at = None
                        except Exception as e:
                            # Log but don't fail the whole operation for metadata update issues
                            logger.warning(f"Failed to update fetch metadata: {e}")
                if upserted_count % LOG_INTERVAL == 0:
                    logger.info(f"{db.name} - Upserted {upserted_count} inventory records.")
            updated_at = variant.get("updatedAt", "")
            if updated_at:
                if not max_updated_at or updated_at > max_updated_at:
                    max_updated_at = updated_at

        if not page_info.get("hasNextPage", False):
            break
        variables["cursor"] = page_info.get("endCursor")
    # Write any remaining batch operations
    if batch_ops:
        try:
            collection.bulk_write(batch_ops, ordered=False)
            batch_ops.clear()
        except Exception as e:
            error_msg = f"Error during final bulk write operation: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e
    # After batch flush, update the metadata with the max_updated_at
    if max_updated_at:
        try:
            get_fetch_start_date_and_update(
                CLIENT_ID, COLLECTION_NAME, last_response_max=max_updated_at
            )
        except Exception as e:
            # Log but don't fail the whole operation for metadata update issues
            logger.warning(f"Failed to update fetch metadata: {e}")
    logger.info(f"{db.name} - Upserted {upserted_count} inventory records.")
    return upserted_count
