from typing import Any

from pymongo.database import Database

from shopify_etl_runner.core.logger import get_logger

# MongoDB collection name constants
INVENTORY_VALUES_COLLECTION = "InventoryValues"
INVENTORY_ITEMS_COLLECTION = "inventoryItems"


def aggregate_inventory_values(db: Database, logger=None) -> int:
    """
    Aggregate inventory values and store results in InventoryValues collection.
    Returns the number of documents aggregated.
    Raises exceptions on critical errors to ensure proper error propagation.
    """
    if logger is None:
        logger = get_logger("inventory_report")
    try:
        InventoryValues_coll = db[INVENTORY_VALUES_COLLECTION]
        InventoryValues_coll.delete_many({})
        aggregation_pipeline: list[dict[str, Any]] = [
            {"$match": {"Tracked": True, "AvailableQuantity": {"$gt": 0}}},
            {
                "$group": {
                    "_id": {
                        "ProductType": {
                            "$cond": [
                                {
                                    "$or": [
                                        {"$eq": ["$ProductType", None]},
                                        {"$eq": ["$ProductType", ""]},
                                    ]
                                },
                                "BLANK",
                                "$ProductType",
                            ]
                        },
                        "location_id": {
                            "$cond": [
                                {
                                    "$or": [
                                        {"$eq": ["$LocationId", None]},
                                        {"$eq": ["$LocationId", ""]},
                                    ]
                                },
                                "BLANK",
                                "$LocationId",
                            ]
                        },
                    },
                    "ClassCode": {"$first": "$ClassCode"},
                    "OhValueAtCost": {"$sum": {"$multiply": ["$AvailableQuantity", "$Cost"]}},
                    "OhValueAtRetail": {"$sum": {"$multiply": ["$AvailableQuantity", "$Price"]}},
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "ProductType": "$_id.ProductType",
                    "location_id": "$_id.location_id",
                    "ClassCode": 1,
                    "OhValueAtCost": {"$round": ["$OhValueAtCost", 2]},
                    "OhValueAtRetail": {"$round": ["$OhValueAtRetail", 2]},
                }
            },
            {
                "$merge": {
                    "into": INVENTORY_VALUES_COLLECTION,
                    "whenMatched": "merge",
                    "whenNotMatched": "insert",
                }
            },
        ]
        InventoryValues_coll.create_index([("ProductType", 1), ("location_id", 1)], unique=True)
        db[INVENTORY_ITEMS_COLLECTION].aggregate(aggregation_pipeline)
        count = InventoryValues_coll.count_documents({})
        logger.info(f"Aggregated {count} inventory value documents.")
        return count
    except Exception as e:
        error_msg = f"Error executing aggregation pipeline: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e
