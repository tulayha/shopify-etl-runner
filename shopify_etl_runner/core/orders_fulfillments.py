from pymongo import UpdateOne

from shopify_etl_runner.core.config import get_api_version_from_config
from shopify_etl_runner.core.data_transformers import convert_utc_to_est, extract_numeric_id
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import get_fetch_start_date_and_update
from shopify_etl_runner.core.shopify_client import shopify_graphql_request

ORDERS_FULFILLMENTS_COLLECTION_NAME = "orders_fulfillments"

GRAPHQL_QUERY = """
query GetOrders($first: Int!, $after: String, $query: String) {
  orders(first: $first, after: $after, query: $query, sortKey: RELEVANCE) {
    nodes {
        id
        updatedAt
        fulfillments(first:30) {
            id
            updatedAt
            status
            totalQuantity
            location {
                id
                name
            }
            fulfillmentLineItems (first:30){
                nodes {
                    id
                    quantity
                    lineItem {
                        id
                        name
                        sku
                        quantity
                        product{
                            productType
                            id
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
    if "fulfillments" in order and order["fulfillments"]:
        for fulfillment in order["fulfillments"]:
            fulfillment["fulfillment_id"] = extract_numeric_id(fulfillment.get("id"))
            if "location" in fulfillment and fulfillment["location"]:
                fulfillment["location"]["location_id"] = extract_numeric_id(
                    fulfillment["location"].get("id")
                )
            if "fulfillmentLineItems" in fulfillment and fulfillment["fulfillmentLineItems"]:
                for fli in fulfillment["fulfillmentLineItems"].get("nodes", []):
                    fli["fulfillment_line_item_id"] = extract_numeric_id(fli.get("id"))
                    if "lineItem" in fli and fli["lineItem"]:
                        fli["lineItem"]["line_item_id"] = extract_numeric_id(
                            fli["lineItem"].get("id")
                        )
                        if "product" in fli["lineItem"] and fli["lineItem"]["product"]:
                            fli["lineItem"]["product"]["product_id"] = extract_numeric_id(
                                fli["lineItem"]["product"].get("id")
                            )
    return order


def fetch_and_save_orders_fulfillments(
    db, config, logger=None, first_time_fetch=False, start_date=None, end_date=None
):
    """
    Fetch and save orders fulfillments from Shopify to MongoDB.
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
        logger = get_logger("orders_fulfillments")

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
                f"{CLIENT_ID} - Fetching orders fulfillments between {start_date} and {end_date}"
            )
        elif start_date:
            query = f"updated_at:>='{start_date}'"
            logger.info(f"{CLIENT_ID} - Fetching orders fulfillments from {start_date} onwards")
        elif end_date:
            query = f"updated_at:<='{end_date}'"
            logger.info(f"{CLIENT_ID} - Fetching orders fulfillments up to {end_date}")
        else:
            # Standard incremental fetch using the fetch metadata
            date_threshold = get_fetch_start_date_and_update(
                CLIENT_ID, ORDERS_FULFILLMENTS_COLLECTION_NAME
            )
            query = f"updated_at:>'{date_threshold}'"
            logger.info(
                f"{CLIENT_ID} - Incremental fetch: Fetching orders fulfillments updated after {date_threshold}"
            )
    except Exception as e:
        error_msg = f"Failed to determine query parameters: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    # Initialize variables for pagination and tracking
    variables = {"first": 10, "after": None, "query": query}
    has_next_page = True
    BATCH_SIZE = 200
    batch_orders = []
    batch_max_updated_at = None
    total_processed = 0
    logger.info(f"Fetching orders fulfillments batch with variables: {variables}")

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

            new_orders = orders_data.get("nodes", [])
            if not new_orders:
                # logger.info("No orders found in this batch")
                break

            # Process each order
            for order in new_orders:
                if not order:
                    logger.warning("Skipping empty order node")
                    continue

                # Add numeric IDs to order
                add_numeric_ids_to_order(order)

                # Track max updated date for metadata updates
                if "updatedAt" in order and order["updatedAt"]:
                    if not batch_max_updated_at or order["updatedAt"] > batch_max_updated_at:
                        batch_max_updated_at = order["updatedAt"]
                    order["updatedAt"] = convert_utc_to_est(order["updatedAt"])

                # Convert fulfillment dates
                if "fulfillments" in order and order["fulfillments"]:
                    for fulfillment in order["fulfillments"]:
                        if "updatedAt" in fulfillment and fulfillment["updatedAt"]:
                            fulfillment["updatedAt"] = convert_utc_to_est(fulfillment["updatedAt"])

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
                                f"{db.name} - Saved {modified_count} orders with fulfillments (batch)"
                            )

                        # Update fetch metadata for this batch
                        if batch_max_updated_at:
                            try:
                                get_fetch_start_date_and_update(
                                    CLIENT_ID,
                                    ORDERS_FULFILLMENTS_COLLECTION_NAME,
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
            variables["after"] = page_info.get("endCursor") if has_next_page else None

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
                    f"{db.name} - Saved {modified_count} orders with fulfillments (final batch)"
                )

            logger.info(f"{batch_max_updated_at}")
            # Update fetch metadata for final batch
            if batch_max_updated_at:
                try:
                    get_fetch_start_date_and_update(
                        CLIENT_ID,
                        ORDERS_FULFILLMENTS_COLLECTION_NAME,
                        last_response_max=batch_max_updated_at,
                    )
                except Exception as e:
                    # Log but don't fail the entire process for metadata update issues
                    logger.warning(f"Failed to update fetch metadata: {e}")

        except Exception as e:
            error_msg = f"Failed to write final batch to MongoDB: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e
    else:
        logger.info(f"{db.name} - No orders in final batch to save")

    logger.info(f"Total orders processed: {total_processed}")
    return total_processed
