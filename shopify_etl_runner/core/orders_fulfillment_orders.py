from pymongo import UpdateOne

from shopify_etl_runner.core.config import get_api_version_from_config
from shopify_etl_runner.core.data_transformers import extract_numeric_id
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import get_fetch_start_date_and_update
from shopify_etl_runner.core.shopify_client import shopify_graphql_request

ORDERS_FULFILLMENTS_COLLECTION_NAME = "orders_fulfillments"
FETCH_THRESHOLD_KEY = "orders_fulfillment_orders"

GRAPHQL_QUERY = """
query OrdersWithFulfillmentOrdersAndLocations($first: Int!, $after: String, $query: String) {
  orders(first: $first, after: $after, query: $query, sortKey: RELEVANCE) {
    edges {
      node {
        id
        updatedAt
        displayFulfillmentStatus
        fulfillable
        fulfillmentOrders(first: 30) {
          nodes {
            id
            status
            assignedLocation {
              location {
                id
                name
              }
            }
            lineItems(first: 30) {
              nodes {
                productTitle
                totalQuantity
                lineItem {
                    id
                    name
                }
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


def add_numeric_ids_to_order(order):
    order["order_id"] = extract_numeric_id(order.get("id"))
    if "fulfillmentOrders" in order and order["fulfillmentOrders"]:
        for fo in order["fulfillmentOrders"].get("nodes", []):
            fo["fulfillment_order_id"] = extract_numeric_id(fo.get("id"))
            if (
                "assignedLocation" in fo
                and fo["assignedLocation"]
                and "location" in fo["assignedLocation"]
            ):
                fo["assignedLocation"]["location"]["location_id"] = extract_numeric_id(
                    fo["assignedLocation"]["location"].get("id")
                )
            if "lineItems" in fo and fo["lineItems"]:
                for li in fo["lineItems"].get("nodes", []):
                    line_item_obj = li.get("lineItem")
                    if line_item_obj and isinstance(line_item_obj, dict):
                        line_item_obj["line_item_id"] = extract_numeric_id(
                            str(line_item_obj.get("id", ""))
                        )
    return order


def fetch_and_save_orders_fulfillment_orders(
    db, config, logger=None, first_time_fetch=False, start_date=None, end_date=None
):
    """
    Fetch and save orders fulfillment orders from Shopify to MongoDB.
    Raises exceptions on critical errors.

    Args:
        db: MongoDB database connection
        config: Configuration dictionary
        logger: Logger instance (optional)
        first_time_fetch: If True, uses provided date range instead of incremental fetch
        start_date: Optional start date for fetching orders (format: YYYY-MM-DD)
        end_date: Optional end date for fetching orders (format: YYYY-MM-DD)

    Returns:
        List of processed orders

    Raises:
        ValueError: If required parameters are missing
        RuntimeError: If API requests or database operations fail
    """
    if logger is None:
        logger = get_logger("orders_fulfillment_orders")

    # Extract configuration
    SHOP_NAME = config.get("ShopifyStoreName")
    ACCESS_TOKEN = config.get("ShopifyAccessToken")
    API_VERSION = get_api_version_from_config(config)

    # Validate required configuration
    if not SHOP_NAME or not ACCESS_TOKEN:
        error_msg = "Missing Shopify credentials in config"
        logger.error(error_msg)
        raise ValueError(error_msg)

    # Initialize MongoDB collection
    try:
        collection = db[ORDERS_FULFILLMENTS_COLLECTION_NAME]
        # Create a unique index on order_id if it doesn't exist
        collection.create_index("order_id", unique=True, background=True)
        logger.info(f"Ensured unique index on order_id for {ORDERS_FULFILLMENTS_COLLECTION_NAME}")
    except Exception as e:
        error_msg = f"Failed to access collection {ORDERS_FULFILLMENTS_COLLECTION_NAME} or create index: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    CLIENT_ID = db.name
    if not CLIENT_ID:
        error_msg = "Missing ClientId in config"
        logger.error(error_msg)
        raise ValueError(error_msg)

    # Determine query based on parameters
    try:
        # Use custom date range if provided
        if start_date and end_date:
            query = f"updated_at:>='{start_date}' AND updated_at:<='{end_date}'"
            logger.info(
                f"{CLIENT_ID} - Fetching orders fulfillment orders between {start_date} and {end_date}"
            )
        elif start_date:
            query = f"updated_at:>='{start_date}'"
            logger.info(
                f"{CLIENT_ID} - Fetching orders fulfillment orders from {start_date} onwards"
            )
        elif end_date:
            query = f"updated_at:<='{end_date}'"
            logger.info(f"{CLIENT_ID} - Fetching orders fulfillment orders up to {end_date}")
        else:
            # Standard incremental fetch using the fetch metadata
            date_threshold = get_fetch_start_date_and_update(CLIENT_ID, FETCH_THRESHOLD_KEY)
            query = f"updated_at:>'{date_threshold}'"
            logger.info(
                f"{CLIENT_ID} - Incremental fetch: Fetching orders fulfillment orders updated after {date_threshold}"
            )
    except Exception as e:
        error_msg = f"Failed to determine query parameters: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    # Initialize variables for pagination and tracking
    variables = {"first": 20, "after": None, "query": query}
    has_next_page = True
    BATCH_SIZE = 200
    batch_orders = []
    batch_max_updated_at = None
    total_processed = 0
    logger.info(f"Fetching orders fulfillment orders batch with variables: {variables}")

    # Main processing loop
    while has_next_page:
        try:
            # Fetch orders from Shopify GraphQL API
            data = shopify_graphql_request(
                GRAPHQL_QUERY, variables, SHOP_NAME, API_VERSION, ACCESS_TOKEN
            )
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

            orders_data = data.get("data", {}).get("orders", {})
            if not orders_data:
                error_msg = "No orders data found in response"
                logger.error(error_msg)
                raise RuntimeError(error_msg)

            edges = orders_data.get("edges", [])
            if not edges:
                # logger.info("No orders found in this batch")
                break

            # Process each order
            for edge in edges:
                order = edge.get("node", {})
                if not order:
                    logger.warning("Skipping empty order node")
                    continue

                # Add numeric IDs to order
                add_numeric_ids_to_order(order)

                # Track max updated date for metadata updates
                if "updatedAt" in order and order["updatedAt"]:
                    if not batch_max_updated_at or order["updatedAt"] > batch_max_updated_at:
                        batch_max_updated_at = order["updatedAt"]

                batch_orders.append(order)

                # If batch is full, flush to DB
                if len(batch_orders) >= BATCH_SIZE:
                    try:
                        bulk_ops = [
                            UpdateOne({"order_id": o.get("order_id")}, {"$set": o}, upsert=True)
                            for o in batch_orders
                            if o.get("order_id")
                        ]

                        if bulk_ops:
                            result = collection.bulk_write(bulk_ops)
                            modified_count = result.modified_count + result.upserted_count
                            total_processed += len(bulk_ops)
                            logger.info(
                                f"{db.name} - Saved {modified_count} orders with fulfillmentOrders (batch)"
                            )

                        # Update fetch metadata for this batch
                        if batch_max_updated_at:
                            try:
                                get_fetch_start_date_and_update(
                                    CLIENT_ID,
                                    FETCH_THRESHOLD_KEY,
                                    last_response_max=batch_max_updated_at,
                                )
                            except Exception as e:
                                # Log but don't fail the entire process for metadata update issues
                                logger.warning(f"Failed to update fetch metadata: {e}")

                        batch_orders = []
                        batch_max_updated_at = None

                    except Exception as e:
                        error_msg = f"Failed to write batch to MongoDB: {e}"
                        logger.error(error_msg)
                        raise RuntimeError(error_msg) from e

            # Get pagination info for next iteration
            page_info = orders_data.get("pageInfo", {})
            has_next_page = page_info.get("hasNextPage", False)
            variables["after"] = page_info.get("endCursor")

        except Exception as e:
            error_msg = f"Error processing orders batch: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    # Flush any remaining orders
    if batch_orders:
        try:
            bulk_ops = [
                UpdateOne({"order_id": o.get("order_id")}, {"$set": o}, upsert=True)
                for o in batch_orders
                if o.get("order_id")
            ]

            if bulk_ops:
                result = collection.bulk_write(bulk_ops)
                modified_count = result.modified_count + result.upserted_count
                total_processed += len(bulk_ops)
                logger.info(
                    f"{db.name} - Saved {modified_count} orders with fulfillmentOrders (final batch)"
                )

            # Update fetch metadata for final batch
            if batch_max_updated_at:
                try:
                    get_fetch_start_date_and_update(
                        CLIENT_ID, FETCH_THRESHOLD_KEY, last_response_max=batch_max_updated_at
                    )
                except Exception as e:
                    # Log but don't fail the entire process for metadata update issues
                    logger.warning(f"Failed to update fetch metadata: {e}")

        except Exception as e:
            error_msg = f"Failed to write final batch to MongoDB: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e
    else:
        logger.info("No orders in final batch to save")

    logger.info(f"Total orders processed: {total_processed}")
    return total_processed
