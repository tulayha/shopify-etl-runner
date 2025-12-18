from typing import Any

from pymongo.database import Database
from pymongo.errors import DuplicateKeyError

from shopify_etl_runner.core.config import get_api_version_from_config
from shopify_etl_runner.core.data_transformers import extract_numeric_id
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.shopify_client import shopify_graphql_request

# MongoDB collection name constants
LOCATIONS_COLLECTION_NAME_DEFAULT = "shopify_locations"


def fetch_and_store_locations(db: Database, config: dict[str, Any], logger=None) -> int:
    """
    Fetch all Shopify locations using GraphQL and save to MongoDB.
    Returns the number of locations saved.
    Raises exceptions on critical errors to ensure proper error propagation.
    """
    if logger is None:
        logger = get_logger("fetch_locations")

    SHOPIFY_API_TOKEN = config.get("ShopifyAccessToken")
    SHOP_NAME = config.get("ShopifyStoreName")
    API_VERSION = get_api_version_from_config(config)
    if not SHOPIFY_API_TOKEN or not SHOP_NAME:
        error_msg = "Missing Shopify credentials in config."
        logger.error(error_msg)
        raise ValueError(error_msg)

    LOCATIONS_COLLECTION_NAME = config.get(
        "LOCATIONS_COLLECTION_NAME", LOCATIONS_COLLECTION_NAME_DEFAULT
    )

    # GraphQL query
    GRAPHQL_QUERY = """
    query GetAllLocations($first: Int!, $after: String) {
      locations(first: $first, after: $after) {
        nodes {
          id
          name
          address {
            address1
            city
            province
            countryCode
            zip
          }
          fulfillsOnlineOrders
          isActive
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
    """

    collection = db[LOCATIONS_COLLECTION_NAME]
    try:
        collection.create_index([("id", 1)], unique=True)
    except Exception as e:
        # Index creation failures are not critical, just log and continue
        logger.warning(f"Index creation failed (may already exist): {e}")

    locations = []
    variables = {"first": 50, "after": None}
    has_next_page = True
    saved_count = 0

    while has_next_page:
        try:
            data = shopify_graphql_request(
                GRAPHQL_QUERY, variables, SHOP_NAME, API_VERSION, SHOPIFY_API_TOKEN
            )
            if data is None:
                error_msg = "Shopify GraphQL request failed after retries."
                logger.error(error_msg)
                raise RuntimeError(error_msg)
        except Exception as e:
            error_msg = f"Error fetching locations: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        location_data = data.get("data", {}).get("locations", {})
        new_locations = location_data.get("nodes", [])
        locations.extend(new_locations)

        page_info = location_data.get("pageInfo", {})
        has_next_page = page_info.get("hasNextPage", False)
        variables["after"] = page_info.get("endCursor") if has_next_page else None

    # Save to MongoDB
    if not locations:
        logger.warning(f"{db.name} - No locations to save")
        return 0

    error_count = 0
    for location in locations:
        try:
            location_id = extract_numeric_id(location.get("id", ""))
            try:
                location_id = int(location_id)
            except (ValueError, TypeError):
                error_msg = f"Invalid location id: {location.get('id', '')}"
                logger.error(error_msg)
                error_count += 1
                continue

            location["id"] = location_id
            try:
                collection.update_one({"id": location_id}, {"$set": location}, upsert=True)
                saved_count += 1
            except Exception as e:
                error_msg = f"{db.name} - Error saving location {location.get('id', 'BLANK')}: {e}"
                logger.error(error_msg)
                error_count += 1
        except Exception as e:
            error_msg = f"{db.name} - Unexpected error processing location {location.get('id', 'BLANK')}: {e}"
            logger.error(error_msg)
            error_count += 1

    logger.info(
        f"{db.name} - Successfully saved {saved_count} locations to MongoDB (errors: {error_count})"
    )

    # If location_based_reports is enabled, initialize location mappings
    if config.get("location_based_reports", False):
        try:
            init_location_mappings(db, logger)
        except Exception as e:
            error_msg = f"Failed to initialize location mappings: {e}"
            logger.error(error_msg)
            # Don't raise here as this is a secondary operation

    # If we had errors but saved some locations, we'll still return the count
    # If we had errors and saved nothing, raise an exception
    if error_count > 0 and saved_count == 0:
        raise RuntimeError(f"Failed to save any locations. {error_count} errors occurred.")

    return saved_count


def init_location_mappings(db: Database, logger=None):
    """
    Initialize or update location_mappings collection from shopify_locations.
    Preserves existing report names and only updates when necessary.
    Raises exceptions on critical errors to ensure proper error propagation.
    """
    if logger is None:
        logger = get_logger("init_location_mappings")

    logger.info("Updating location_mappings collection from shopify_locations...")
    try:
        shopify_locations = list(db["shopify_locations"].find({}, {"id": 1, "name": 1, "_id": 0}))
        if not shopify_locations:
            logger.warning("No locations found in shopify_locations. Nothing to update.")
            return

        # Ensure collection and index exist
        try:
            if "location_mappings" not in db.list_collection_names():
                db["location_mappings"].create_index("id", unique=True)
                logger.info("Created location_mappings collection.")
            else:
                # Create index if it doesn't exist
                try:
                    db["location_mappings"].create_index("id", unique=True)
                except Exception as e:
                    # Index might already exist, just log and continue
                    logger.debug(f"Index creation skipped: {e}")

            updated_count = 0
            new_count = 0
            error_count = 0

            for loc in shopify_locations:
                try:
                    location_id = str(loc["id"])
                    location_name = loc["name"]

                    # Check if location already exists in mappings
                    existing_mapping = db["location_mappings"].find_one({"id": location_id})

                    if existing_mapping:
                        # Location exists - only update if name has changed
                        if existing_mapping.get("name") != location_name:
                            db["location_mappings"].update_one(
                                {"id": location_id}, {"$set": {"name": location_name}}
                            )
                            updated_count += 1
                            logger.info(
                                f"Updated location name for id {location_id}: {existing_mapping.get('name')} -> {location_name}"
                            )
                    else:
                        # New location - insert with default report name
                        doc = {
                            "id": location_id,
                            "name": location_name,
                            "reportName": location_name,
                        }
                        try:
                            db["location_mappings"].insert_one(doc)
                            new_count += 1
                            logger.info(
                                f"Added new location mapping for id {location_id}: {location_name}"
                            )
                        except DuplicateKeyError:
                            logger.warning(
                                f"Location id {location_id} already exists in location_mappings (race condition)."
                            )
                except Exception as e:
                    error_msg = f"Error processing location mapping {loc}: {e}"
                    logger.error(error_msg)
                    error_count += 1

            logger.info(
                f"Location mappings update complete. New: {new_count}, Updated: {updated_count}, Errors: {error_count}"
            )

            # If we had errors but updated/added some locations, we'll still consider it a success
            # If we had errors and updated/added nothing, raise an exception
            if error_count > 0 and (new_count == 0 and updated_count == 0):
                raise RuntimeError(
                    f"Failed to update any location mappings. {error_count} errors occurred."
                )

        except Exception as e:
            error_msg = f"Error managing location_mappings collection: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    except Exception as e:
        error_msg = f"Failed to initialize location mappings: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e
