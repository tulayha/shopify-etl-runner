import time
from typing import Any

from pymongo import UpdateOne
from pymongo.database import Database

from shopify_etl_runner.core.config import get_api_version_from_config
from shopify_etl_runner.core.data_transformers import convert_utc_to_est, extract_numeric_id
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import get_fetch_start_date_and_update
from shopify_etl_runner.core.shopify_client import shopify_graphql_request

# MongoDB collection name constants
SALE_ORDERS_COLLECTION_DEFAULT = "SaleOrders"


def sync_orders(
    db: Database,
    config: dict[str, Any],
    logger=None,
    first_time_fetch=False,
    start_date=None,
    end_date=None,
) -> int:
    """
    Fetch and sync orders from Shopify and store/update in MongoDB.
    Returns the number of orders processed.
    Raises exceptions on critical errors.

    Args:
        db: MongoDB database connection
        config: Configuration dictionary
        logger: Optional logger instance
        first_time_fetch: If True, uses provided date range instead of incremental fetch
        start_date: Optional start date for fetching orders (format: YYYY-MM-DD)
        end_date: Optional end date for fetching orders (format: YYYY-MM-DD)
    """
    if logger is None:
        logger = get_logger("sync_orders")

    # Extract configuration
    SHOPIFY_API_TOKEN = config.get("ShopifyAccessToken")
    SHOP_NAME = config.get("ShopifyStoreName")
    API_VERSION = get_api_version_from_config(config)
    COLLECTION_NAME = config.get("SALE_ORDERS_COLLECTION", SALE_ORDERS_COLLECTION_DEFAULT)

    # Validate required configuration
    if not SHOPIFY_API_TOKEN or not SHOP_NAME:
        error_msg = "Missing Shopify credentials in config"
        logger.error(error_msg)
        raise ValueError(error_msg)

    CLIENT_ID = db.name
    if not CLIENT_ID:
        error_msg = "Missing ClientId in config"
        logger.error(error_msg)
        raise ValueError(error_msg)

    GET_ORDERS = """
    query ($first: Int!, $after: String, $query: String!) {
      orders(first: $first, after: $after, query: $query, sortKey: RELEVANCE) {
        edges {
          node {
            id
            updatedAt
            agreements(first: 30) {
              edges {
                node {
                  id
                  happenedAt
                  reason
                  sales(first: 30) {
                    edges {
                      node {
                        actionType
                        lineType
                        quantity
                        totalAmount {
                          shopMoney {
                            amount
                          }
                        }
                        ... on ProductSale {
                          lineItem {
                            id
                            name
                            originalUnitPriceSet {
                              shopMoney {
                                amount
                                currencyCode
                              }
                            }
                            discountedUnitPriceSet {
                              shopMoney {
                                amount
                                currencyCode
                              }
                            }
                            discountAllocations {
                              allocatedAmountSet {
                                shopMoney {
                                  amount
                                  currencyCode
                                }
                              }
                              discountApplication {
                                targetType
                                value {
                                  ... on MoneyV2 {
                                    amount
                                    currencyCode
                                  }
                                  ... on PricingPercentageValue {
                                    percentage
                                  }
                                }
                              }
                            }
                            variant {
                              product {
                                productType
                              }
                              inventoryItem {
                                unitCost {
                                  amount
                                  currencyCode
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  }
                }
              }
            }
          }
          cursor
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
    """

    # Initialize MongoDB collection
    try:
        collection = db[COLLECTION_NAME]
        # Create a unique index on order_id if it doesn't exist
        collection.create_index("order_id", unique=True, background=True)
        logger.info(f"Ensured unique index on order_id for {COLLECTION_NAME}")
    except Exception as e:
        error_msg = f"Failed to access collection {COLLECTION_NAME} or create index: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    # Initialize variables for pagination and tracking
    total_orders = 0
    has_next_page = True
    first = 5
    BATCH_SIZE = 50
    batch_orders = []
    batch_max_updated_at = None

    # Determine query based on parameters
    try:
        # Use custom date range for first-time fetch
        if start_date and end_date:
            query = f"updated_at:>='{start_date}' AND updated_at:<='{end_date}'"
            logger.info(
                f"{CLIENT_ID} - First-time fetch: Fetching orders between {start_date} and {end_date}"
            )
        elif start_date:
            query = f"updated_at:>='{start_date}'"
            logger.info(
                f"{CLIENT_ID} - First-time fetch: Fetching orders from {start_date} onwards"
            )
        elif end_date:
            query = f"updated_at:<='{end_date}'"
            logger.info(f"{CLIENT_ID} - First-time fetch: Fetching orders up to {end_date}")
        else:
            # Standard incremental fetch using the fetch metadata
            date_threshold = get_fetch_start_date_and_update(CLIENT_ID, COLLECTION_NAME)
            query = f"updated_at:>'{date_threshold}'"
            logger.info(
                f"{CLIENT_ID} - Incremental fetch: Fetching orders updated after {date_threshold}"
            )
    except Exception as e:
        error_msg = f"Failed to determine query parameters: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    variables = {"first": first, "query": query, "after": None}
    logger.debug(f"{CLIENT_ID} - Variables: {variables}")
    # Main processing loop
    while has_next_page:
        # Fetch orders from Shopify GraphQL API
        try:
            data = shopify_graphql_request(
                GET_ORDERS, variables, SHOP_NAME, API_VERSION, SHOPIFY_API_TOKEN
            )
            # shopify_graphql_request now raises exceptions on critical errors

        except Exception as e:
            error_msg = f"Failed to fetch orders from Shopify: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Validate response data structure
        if (
            not data
            or not isinstance(data, dict)
            or not data.get("data")
            or not data["data"].get("orders")
        ):
            error_msg = f"Invalid response format from Shopify GraphQL API: {data}"
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        # Extract orders data
        orders_data = data["data"]["orders"].get("edges", [])
        if not orders_data:
            # logger.info("No orders found in this batch")
            break

        orders_processed = 0

        # Process each order
        for edge in orders_data:
            if not edge or not isinstance(edge, dict):
                logger.warning(f"Skipping invalid edge: {edge}")
                continue

            node = edge.get("node", {})

            # Build order document
            order = {
                "id": node.get("id", ""),
                "order_id": extract_numeric_id(node.get("id", "")) if node.get("id") else "",
                "updatedAt": convert_utc_to_est(node.get("updatedAt", "")),
                "agreements": [],
            }

            # Process agreements
            for agreement_edge in node.get("agreements", {}).get("edges", []):
                agreement_node = agreement_edge.get("node", {})
                agreement = {
                    "id": agreement_node.get("id", ""),
                    "agreement_id": (
                        extract_numeric_id(agreement_node.get("id", ""))
                        if agreement_node.get("id")
                        else ""
                    ),
                    "happenedAt": convert_utc_to_est(agreement_node.get("happenedAt", "")),
                    "reason": agreement_node.get("reason", "") or "",
                    "sales": [],
                }

                # Process sales
                for sale_edge in agreement_node.get("sales", {}).get("edges", []):
                    sale_node = sale_edge.get("node", {})
                    total_amount = (
                        float(
                            sale_node.get("totalAmount", {})
                            .get("shopMoney", {})
                            .get("amount", "0.0")
                        )
                        or 0.0
                    )
                    sale = {
                        "actionType": sale_node.get("actionType", "") or "",
                        "lineType": sale_node.get("lineType", "") or "",
                        "quantity": sale_node.get("quantity", 0) or 0,
                        "totalAmount": round(total_amount, 2),
                    }

                    # Process line items
                    if "lineItem" in sale_node:
                        line_item = sale_node.get("lineItem", {})
                        if line_item:
                            original_unit_price = float(
                                safe_get(
                                    line_item,
                                    "originalUnitPriceSet",
                                    "shopMoney",
                                    "amount",
                                    default=0.0,
                                )
                            )
                            discounted_unit_price = float(
                                safe_get(
                                    line_item,
                                    "discountedUnitPriceSet",
                                    "shopMoney",
                                    "amount",
                                    default=0.0,
                                )
                            )
                            unit_cost = float(
                                safe_get(
                                    line_item,
                                    "variant",
                                    "inventoryItem",
                                    "unitCost",
                                    "amount",
                                    default=0.0,
                                )
                            )
                            sale["lineItem"] = {
                                "id": safe_get(line_item, "id", default=""),
                                "line_item_id": (
                                    extract_numeric_id(safe_get(line_item, "id", default=""))
                                    if safe_get(line_item, "id")
                                    else ""
                                ),
                                "name": safe_get(line_item, "name", default="") or "",
                                "originalUnitPrice": {
                                    "amount": round(original_unit_price, 2),
                                    "currencyCode": safe_get(
                                        line_item,
                                        "originalUnitPriceSet",
                                        "shopMoney",
                                        "currencyCode",
                                        default="",
                                    ),
                                },
                                "discountedUnitPrice": {
                                    "amount": round(discounted_unit_price, 2),
                                    "currencyCode": safe_get(
                                        line_item,
                                        "discountedUnitPriceSet",
                                        "shopMoney",
                                        "currencyCode",
                                        default="",
                                    ),
                                },
                                "discountAllocations": [],
                                "variant": {
                                    "product": {
                                        "productType": safe_get(
                                            line_item,
                                            "variant",
                                            "product",
                                            "productType",
                                            default="",
                                        ),
                                    },
                                    "inventoryItem": {
                                        "unitCost": (
                                            {
                                                "amount": round(unit_cost, 2),
                                                "currencyCode": safe_get(
                                                    line_item,
                                                    "variant",
                                                    "inventoryItem",
                                                    "unitCost",
                                                    "currencyCode",
                                                    default="",
                                                ),
                                            }
                                            if safe_get(
                                                line_item, "variant", "inventoryItem", "unitCost"
                                            )
                                            else {}
                                        )
                                    },
                                },
                            }

                            # Process discount allocations
                            total_discount = 0.0
                            for alloc in line_item.get("discountAllocations", []):
                                discount_app = alloc.get("discountApplication", {})
                                value = discount_app.get("value", {})
                                discount_value = (
                                    {
                                        "amount": round(float(value.get("amount", 0.0)), 2),
                                        "currencyCode": value.get("currencyCode", ""),
                                    }
                                    if value.get("__typename") == "MoneyV2"
                                    else {
                                        "percentage": round(float(value.get("percentage", 0.0)), 2)
                                    }
                                )
                                allocated_amount = (
                                    float(
                                        alloc.get("allocatedAmountSet", {})
                                        .get("shopMoney", {})
                                        .get("amount", 0.0)
                                    )
                                    or 0.0
                                )
                                total_discount += allocated_amount
                                sale["lineItem"]["discountAllocations"].append(
                                    {
                                        "allocatedAmount": {
                                            "amount": round(allocated_amount, 2),
                                            "currencyCode": alloc.get("allocatedAmountSet", {})
                                            .get("shopMoney", {})
                                            .get("currencyCode", "")
                                            or "",
                                        },
                                        "discountApplication": {
                                            "targetType": discount_app.get("targetType", "") or "",
                                            "value": discount_value,
                                        },
                                    }
                                )

                    agreement["sales"].append(sale)
                order["agreements"].append(agreement)

            # Add to batch
            batch_orders.append(order)
            if not batch_max_updated_at or (
                node.get("updatedAt") and node["updatedAt"] > batch_max_updated_at
            ):
                batch_max_updated_at = node.get("updatedAt")
            orders_processed += 1

            # If batch is full, flush to DB
            if len(batch_orders) >= BATCH_SIZE:
                try:
                    bulk_ops = [
                        {
                            "filter": {"order_id": o["order_id"]},
                            "update": {"$set": o},
                            "upsert": True,
                        }
                        for o in batch_orders
                    ]

                    if bulk_ops:
                        collection.bulk_write(
                            [
                                UpdateOne(op["filter"], op["update"], upsert=op["upsert"])
                                for op in bulk_ops
                            ]
                        )
                        total_orders += len(batch_orders)
                        logger.info(f"Batch upserted {len(batch_orders)} orders")

                    # Update fetch metadata for this batch
                    if batch_max_updated_at:
                        try:
                            get_fetch_start_date_and_update(
                                CLIENT_ID, COLLECTION_NAME, last_response_max=batch_max_updated_at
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

        # End of page: get pagination info for next iteration
        page_info = data.get("data", {}).get("orders", {}).get("pageInfo", {})
        has_next_page = page_info.get("hasNextPage", False)
        variables["after"] = page_info.get("endCursor") if has_next_page else None
        time.sleep(0.5)

    # After all pages, flush any remaining orders
    if batch_orders:
        try:
            bulk_ops = [
                {"filter": {"order_id": o["order_id"]}, "update": {"$set": o}, "upsert": True}
                for o in batch_orders
            ]

            if bulk_ops:
                collection.bulk_write(
                    [UpdateOne(op["filter"], op["update"], upsert=op["upsert"]) for op in bulk_ops]
                )
                total_orders += len(batch_orders)
                logger.info(f"Final batch upserted {len(batch_orders)} orders")

            # Update fetch metadata for final batch
            if batch_max_updated_at:
                try:
                    get_fetch_start_date_and_update(
                        CLIENT_ID, COLLECTION_NAME, last_response_max=batch_max_updated_at
                    )
                except Exception as e:
                    # Log but don't fail the entire process for metadata update issues
                    logger.warning(f"Failed to update fetch metadata: {e}")

        except Exception as e:
            error_msg = f"Failed to write final batch to MongoDB: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    logger.info(f"{db.name} - Successfully processed {total_orders} orders")
    return total_orders


def safe_get(d, *keys, default=None):
    for key in keys:
        if not isinstance(d, dict):
            return default
        d = d.get(key, default)
    return d
