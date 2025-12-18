from collections.abc import Iterable
from typing import Any

from pymongo.database import Database

from shopify_etl_runner.core.logger import get_logger

logger = get_logger(__name__)

# MongoDB collection name constants
CLASS_MAPPING_COLLECTION = "class_mapping"
INVENTORY_VALUES_COLLECTION = "InventoryValues"
SALE_VALUES_COLLECTION = "SaleValues"
PURCHASE_REPORTS_COLLECTION = "purchase_reports"


def normalize_class_code(class_code: str | None) -> str:
    """
    Normalize ClassCode: strip, set to 'BLANK' if empty or None.
    """
    if not class_code or not isinstance(class_code, str) or class_code.strip() == "":
        return "BLANK"
    return class_code.strip()


def extract_numeric_id(gid: str) -> str:
    """
    Extracts the numeric ID from a Shopify gid string (e.g., 'gid://shopify/Location/12345' -> '12345').
    Returns the original string if not in gid format.
    """
    if isinstance(gid, str) and "gid://" in gid and "/" in gid:
        return gid.split("/")[-1]
    return gid


def get_mapped_class_code(product_type, class_mapping_dict, blank_class_code):
    """
    Returns the mapped class code for a given product type, or the blank_class_code if not found/null/empty.
    """
    if (
        not product_type
        or not isinstance(product_type, str)
        or product_type.strip() == ""
        or product_type not in class_mapping_dict
    ):
        return normalize_class_code(blank_class_code)
    return normalize_class_code(class_mapping_dict.get(product_type, blank_class_code))


def update_class_codes(db: Database, logger=None) -> dict[str, int]:
    """
    Updates ClassCode in InventoryValues, SaleValues, and purchase_reports collections based on class_mapping.
    If a product type is not found, is null, or is an empty string, defaults to the class code mapped to 'BLANK' in class_mapping_dict (if present), otherwise to the string 'BLANK'.
    Returns a dict with update counts for each collection.
    Raises exceptions on critical errors to ensure proper error propagation.
    """
    if logger is None:
        logger = get_logger("update_class_codes")
    counts = {"InventoryValues": 0, "SaleValues": 0, "purchase_reports": 0}
    try:
        # Fetch class mapping
        try:
            class_mapping_data = list(
                db[CLASS_MAPPING_COLLECTION].find(
                    {}, {"ShopifyProductType": 1, "ClassCode": 1, "_id": 0}
                )
            )
            class_mapping_dict = {
                item["ShopifyProductType"]: item["ClassCode"] for item in class_mapping_data
            }
            blank_class_code = class_mapping_dict.get("BLANK", "BLANK")
            if not class_mapping_dict:
                error_msg = "No class_mapping data found, aborting update"
                logger.error(error_msg)
                raise ValueError(error_msg)
        except Exception as e:
            error_msg = f"Class mapping collection not found or error accessing it: {e}"
            logger.error(error_msg)
            raise ValueError(error_msg) from e
        # InventoryValues
        try:
            inventory_values: Iterable[dict[str, Any]] = db[INVENTORY_VALUES_COLLECTION].find(
                {}, {"ProductType": 1, "ClassCode": 1, "_id": 1}
            )
        except Exception as e:
            logger.warning(f"InventoryValues collection not found or error accessing it: {e}")
            counts["InventoryValues"] = 0
            inventory_values = []
        for item in inventory_values:
            product_type = item.get("ProductType")
            current_class_code = item.get("ClassCode", "")
            new_class_code = get_mapped_class_code(
                product_type, class_mapping_dict, blank_class_code
            )
            if new_class_code != current_class_code:
                result = db[INVENTORY_VALUES_COLLECTION].update_one(
                    {"_id": item["_id"]}, {"$set": {"ClassCode": new_class_code}}
                )
                if result.modified_count > 0:
                    counts["InventoryValues"] += 1
        # SaleValues
        try:
            sale_values: Iterable[dict[str, Any]] = db[SALE_VALUES_COLLECTION].find(
                {}, {"productType": 1, "ClassCode": 1, "_id": 1}
            )
        except Exception as e:
            logger.warning(f"SaleValues collection not found or error accessing it: {e}")
            counts["SaleValues"] = 0
            sale_values = []
        for item in sale_values:
            product_type = item.get("productType")
            current_class_code = item.get("ClassCode", "")
            new_class_code = get_mapped_class_code(
                product_type, class_mapping_dict, blank_class_code
            )
            if new_class_code != current_class_code:
                result = db[SALE_VALUES_COLLECTION].update_one(
                    {"_id": item["_id"]}, {"$set": {"ClassCode": new_class_code}}
                )
                if result.modified_count > 0:
                    counts["SaleValues"] += 1
        # purchase_reports
        try:
            purchase_reports: Iterable[dict[str, Any]] = db[PURCHASE_REPORTS_COLLECTION].find(
                {}, {"ProductType": 1, "ClassCode": 1, "_id": 1}
            )
        except Exception as e:
            logger.warning(f"purchase_reports collection not found or error accessing it: {e}")
            counts["purchase_reports"] = 0
            purchase_reports = []
        for item in purchase_reports:
            product_type = item.get("ProductType")
            current_class_code = item.get("ClassCode", "")
            new_class_code = get_mapped_class_code(
                product_type, class_mapping_dict, blank_class_code
            )
            if new_class_code != current_class_code:
                result = db[PURCHASE_REPORTS_COLLECTION].update_one(
                    {"_id": item["_id"]}, {"$set": {"ClassCode": new_class_code}}
                )
                if result.modified_count > 0:
                    counts["purchase_reports"] += 1
        logger.info(f"ClassCode updates: {counts}")
        return counts
    except Exception as e:
        error_msg = f"Error updating class codes: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e


def convert_utc_to_est(utc_str: str) -> str:
    """
    Converts a UTC datetime string (e.g., '2024-06-01T12:00:00Z' or '2024-06-01T12:00:00.000Z') to US/Eastern timezone ISO string.
    Returns the original string if input is empty.
    Logs a warning but does not raise an exception on conversion failure (non-critical function).
    """
    from datetime import datetime

    import pytz

    if not utc_str:
        logger.warning("Empty date string provided to convert_utc_to_est")
        return ""
    try:
        utc = pytz.timezone("UTC")
        est = pytz.timezone("US/Eastern")

        # Handle milliseconds in the datetime string
        if "." in utc_str:
            utc_dt = datetime.strptime(utc_str, "%Y-%m-%dT%H:%M:%S.%fZ")
        else:
            utc_dt = datetime.strptime(utc_str, "%Y-%m-%dT%H:%M:%SZ")

        utc_dt = utc.localize(utc_dt)
        est_dt = utc_dt.astimezone(est)
        return est_dt.isoformat()
    except Exception as e:
        # This is a utility function where failures are non-critical
        # Log warning but return original string rather than raising exception
        logger.warning(f"Failed to convert time: {utc_str}. Error: {e}")
        return utc_str


def str_to_est_datetime(utc_date_str: str):
    """Convert string date to EST timezone datetime object.
    Returns None if the input is empty or None.
    Raises ValueError if the date string cannot be parsed.
    """
    from datetime import datetime

    import pytz

    if not utc_date_str:
        return None
    try:
        # Try ISO format first
        try:
            utc_date = datetime.fromisoformat(utc_date_str.replace("Z", "+00:00"))
        except ValueError:
            # Try MM/DD/YYYY HH:MM format
            try:
                utc_date = datetime.strptime(utc_date_str, "%m/%d/%Y %H:%M")
            except ValueError:
                # Try MM/DD/YYYY format for date-only
                utc_date = datetime.strptime(utc_date_str, "%m/%d/%Y")
        # Convert to EST
        est_tz = pytz.timezone("America/New_York")
        if utc_date.tzinfo is None:
            utc_date = pytz.utc.localize(utc_date)
        est_date = utc_date.astimezone(est_tz)
        return est_date
    except ValueError as e:
        error_msg = f"Error converting date {utc_date_str}: {e}"
        logger.error(error_msg)
        raise ValueError(error_msg) from e
