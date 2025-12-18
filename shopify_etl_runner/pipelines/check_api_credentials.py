"""
Module for checking API credentials for Shopify and Stocky.
This module provides functionality to verify that the API credentials for both
Shopify and Stocky are valid and have access to the required resources.
"""

import json
from datetime import datetime
from typing import Any

import requests
from pymongo.database import Database

from shopify_etl_runner.core.config import DEFAULT_STOCKY_API_URL_PING, get_api_version_from_config
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import fetch_client_config, get_client_db
from shopify_etl_runner.core.shopify_client import shopify_graphql_request


def check_shopify_credentials(config: dict[str, Any], logger=None) -> tuple[bool, str]:
    """
    Check if Shopify API credentials are valid by making GraphQL queries to verify
    access to all required resources used by the application.

    Args:
        config: Configuration dictionary containing Shopify credentials
        logger: Optional logger instance

    Returns:
        Tuple[bool, str]: (success, message)
    """
    if logger is None:
        logger = get_logger("check_shopify_credentials")

    try:
        SHOPIFY_API_TOKEN = config.get("ShopifyAccessToken")
        SHOP_NAME = config.get("ShopifyStoreName")
        API_VERSION = get_api_version_from_config(config)

        if not SHOPIFY_API_TOKEN or not SHOP_NAME:
            return False, "Missing Shopify credentials in configuration"

        # Dictionary to track resource access status
        resource_status = {
            "shop": {"success": False, "message": "Not checked"},
            "inventory": {"success": False, "message": "Not checked"},
            "orders_and_fulfillments": {"success": False, "message": "Not checked"},
            "locations": {"success": False, "message": "Not checked"},
            "agreements": {"success": False, "message": "Not checked"},
        }

        # 1. Check basic shop info access
        SHOP_QUERY = """
        query {
          shop {
            name
            myshopifyDomain
            plan {
              displayName
            }
          }
        }
        """

        try:
            result = shopify_graphql_request(
                SHOP_QUERY, {}, SHOP_NAME, API_VERSION, SHOPIFY_API_TOKEN
            )

            if result and "data" in result and "shop" in result["data"]:
                shop_data = result["data"]["shop"]
                shop_name = shop_data.get("name", "Unknown")
                domain = shop_data.get("myshopifyDomain", "Unknown")
                plan = shop_data.get("plan", {}).get("displayName", "Unknown")

                resource_status["shop"] = {
                    "success": True,
                    "message": f"Shop: {shop_name}, Domain: {domain}, Plan: {plan}",
                }
            else:
                resource_status["shop"] = {
                    "success": False,
                    "message": "API responded but returned unexpected data structure",
                }
        except Exception as e:
            resource_status["shop"] = {
                "success": False,
                "message": f"Error accessing shop data: {str(e)}",
            }

        # 2. Check inventory access
        INVENTORY_QUERY = """
        query {
          productVariants(first: 1) {
            edges {
              node {
                id
                title
                sku
                inventoryItem {
                  id
                }
              }
            }
          }
        }
        """

        try:
            result = shopify_graphql_request(
                INVENTORY_QUERY, {}, SHOP_NAME, API_VERSION, SHOPIFY_API_TOKEN
            )

            if result and "data" in result and "productVariants" in result["data"]:
                resource_status["inventory"] = {
                    "success": True,
                    "message": "Access to inventory confirmed",
                }
            else:
                resource_status["inventory"] = {
                    "success": False,
                    "message": "Could not access inventory data",
                }
        except Exception as e:
            resource_status["inventory"] = {
                "success": False,
                "message": f"Error accessing inventory: {str(e)}",
            }

        # 3. Check orders, fulfillments, and fulfillment orders in a single query
        ORDERS_FULFILLMENTS_QUERY = """
        query {
          orders(first: 1, query: "fulfillment_status:shipped") {
            edges {
              node {
                id
                name
                createdAt
                updatedAt
                fulfillments(first: 1) {
                  id
                  status
                }
                fulfillmentOrders(first: 1) {
                  nodes {
                    id
                    status
                  }
                }
              }
            }
          }
        }
        """

        try:
            result = shopify_graphql_request(
                ORDERS_FULFILLMENTS_QUERY, {}, SHOP_NAME, API_VERSION, SHOPIFY_API_TOKEN
            )

            if result and "data" in result and "orders" in result["data"]:
                resource_status["orders_and_fulfillments"] = {
                    "success": True,
                    "message": "Access to orders, fulfillments, and fulfillment orders confirmed",
                }
            else:
                resource_status["orders_and_fulfillments"] = {
                    "success": False,
                    "message": "Could not access orders, fulfillments, or fulfillment orders data",
                }
        except Exception as e:
            resource_status["orders_and_fulfillments"] = {
                "success": False,
                "message": f"Error accessing orders and fulfillments: {str(e)}",
            }

        # 4. Check locations access
        LOCATIONS_QUERY = """
        query {
          locations(first: 1) {
            nodes {
              id
              name
              isActive
            }
          }
        }
        """

        try:
            result = shopify_graphql_request(
                LOCATIONS_QUERY, {}, SHOP_NAME, API_VERSION, SHOPIFY_API_TOKEN
            )

            if result and "data" in result and "locations" in result["data"]:
                resource_status["locations"] = {
                    "success": True,
                    "message": "Access to locations confirmed",
                }
            else:
                resource_status["locations"] = {
                    "success": False,
                    "message": "Could not access locations data",
                }
        except Exception as e:
            resource_status["locations"] = {
                "success": False,
                "message": f"Error accessing locations: {str(e)}",
            }

        # 5. Check agreements access
        AGREEMENTS_QUERY = """
        query {
          orders(first: 1) {
            edges {
              node {
                id
                agreements(first: 1) {
                  edges {
                    node {
                      id
                      happenedAt
                      reason
                      sales(first: 1) {
                        edges {
                          node {
                            actionType
                            lineType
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
        """

        try:
            result = shopify_graphql_request(
                AGREEMENTS_QUERY, {}, SHOP_NAME, API_VERSION, SHOPIFY_API_TOKEN
            )

            if result and "data" in result and "orders" in result["data"]:
                resource_status["agreements"] = {
                    "success": True,
                    "message": "Access to agreements confirmed",
                }
            else:
                resource_status["agreements"] = {
                    "success": False,
                    "message": "Could not access agreements data",
                }
        except Exception as e:
            resource_status["agreements"] = {
                "success": False,
                "message": f"Error accessing agreements: {str(e)}",
            }

        # Determine overall success and build message
        all_success = all(resource["success"] for resource in resource_status.values())

        if all_success:
            message = f"Shopify credentials valid. {resource_status['shop']['message']}"
            logger.info(message)
            return True, message
        else:
            # Find which resources failed
            failed_resources = [
                name for name, status in resource_status.items() if not status["success"]
            ]
            message = f"Shopify API credentials have limited access. Missing access to: {', '.join(failed_resources)}"
            logger.error(message)
            return False, message

    except Exception as e:
        message = f"Shopify API credentials check failed: {str(e)}"
        logger.error(message)
        return False, message


def check_stocky_credentials(config: dict[str, Any], logger=None) -> tuple[bool, str]:
    """
    Check if Stocky API credentials are valid by making a simple API request to fetch purchase orders.
    Handles 'NA' as a valid configuration indicating Stocky is not used.

    Args:
        config: Configuration dictionary containing Stocky credentials
        logger: Optional logger instance

    Returns:
        Tuple[bool, str]: (success, message)
    """
    if logger is None:
        logger = get_logger("check_stocky_credentials")

    STOCKY_API_KEY = config.get("StockyApiKey")
    SHOP_NAME = config.get("ShopifyStoreName")

    # Handle case where Stocky is not used (API key is 'NA')
    if STOCKY_API_KEY == "NA":
        message = "Stocky integration is not enabled for this client (API key is 'NA')"
        logger.info(message)
        return True, message

    if not STOCKY_API_KEY or not SHOP_NAME:
        return False, "Missing Stocky API key or Shopify store name in configuration"

    # Stocky API endpoint for purchase orders with limit=1 to minimize data transfer
    API_URL = config.get("STOCKY_API_URL", DEFAULT_STOCKY_API_URL_PING)

    headers = {
        "Content-Type": "application/json",
        "Authorization": f"API KEY={STOCKY_API_KEY}",
        "Store-Name": f"{SHOP_NAME}.myshopify.com",
    }

    try:
        response = requests.get(API_URL, headers=headers)
        response.raise_for_status()  # Raise exception for 4XX/5XX responses

        data = response.json()
        if "purchase_orders" in data:
            # We don't need to check the count - just that the API responded with the expected structure
            message = "Stocky credentials valid. Successfully accessed purchase orders API."
            logger.info(message)
            return True, message
        else:
            message = "Stocky API responded but returned unexpected data structure"
            logger.error(message)
            return False, message

    except requests.exceptions.HTTPError as e:
        status_code = e.response.status_code if hasattr(e, "response") else "Unknown"
        message = f"Stocky API returned error status code {status_code}: {str(e)}"
        logger.error(message)
        return False, message
    except Exception as e:
        message = f"Stocky API credentials check failed: {str(e)}"
        logger.error(message)
        return False, message


def check_api_credentials(db: Database, config: dict[str, Any], logger=None) -> dict[str, Any]:
    """
    Check both Shopify and Stocky API credentials and return a structured response.

    Args:
        db: MongoDB database connection
        config: Configuration dictionary containing API credentials
        logger: Optional logger instance

    Returns:
        Dict[str, Any]: Structured response with credential check results
    """
    if logger is None:
        logger = get_logger("check_api_credentials")

    # Check Shopify credentials
    shopify_success, shopify_message = check_shopify_credentials(config, logger)

    # Check Stocky credentials
    stocky_success, stocky_message = check_stocky_credentials(config, logger)

    # Prepare structured response
    response = {
        "success": shopify_success and stocky_success,
        "shopify": {"success": shopify_success, "message": shopify_message},
        "stocky": {"success": stocky_success, "message": stocky_message},
    }

    return response


def main_override(client_db_name, mongo_uri):
    """
    Main entry point for the check_api_credentials pipeline step.

    Args:
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI

    Returns:
        bool: True if credentials are valid, False otherwise
    """
    logger = get_logger("check_api_credentials")
    logger.info(f"Checking API credentials for client DB '{client_db_name}'")

    try:
        # Get MongoDB client and database
        db = get_client_db(client_db_name, mongo_uri)
        config_doc = fetch_client_config(db)

        if not config_doc:
            logger.error(f"No client configuration found for '{client_db_name}'")
            return False

        # Check API credentials
        result = check_api_credentials(db, config_doc, logger)

        # Store the result in MongoDB for the Windows Form application to retrieve
        try:
            status_collection = db["api_status"]
            status_collection.update_one(
                {"type": "api_credentials_check"},
                {
                    "$set": {
                        "type": "api_credentials_check",
                        "timestamp": datetime.now(),
                        "result": result,
                    }
                },
                upsert=True,
            )
        except Exception as e:
            logger.warning(f"Failed to store API credentials check result: {e}")

        # Print result as JSON for direct consumption by Windows Form
        # print(json.dumps(result, indent=2))

        return result["success"]

    except Exception as e:
        logger.error(f"Error checking API credentials: {e}")
        error_result = {
            "success": False,
            "error": str(e),
            "shopify": {"success": False, "message": "Check failed due to error"},
            "stocky": {"success": False, "message": "Check failed due to error"},
        }
        print(json.dumps(error_result, indent=2))
        return False


if __name__ == "__main__":
    import sys

    if len(sys.argv) < 3:
        print("Usage: python check_api_credentials.py <client_db_name> <mongo_uri>")
        sys.exit(1)

    success = main_override(sys.argv[1], sys.argv[2])
    sys.exit(0 if success else 1)
