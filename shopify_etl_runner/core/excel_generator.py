import os
from typing import Any

import pandas as pd
from pymongo.database import Database

from shopify_etl_runner.core.config import (
    DEFAULT_CSV_OUTPUT_DIR,
    DEFAULT_MONGO_URI,
    DEFAULT_REPORT_OUTPUT_DIR,
)
from shopify_etl_runner.core.date_utils import (
    FORMAT_YYYY_MM_DD,
    format_date_for_filename,
    get_current_eastern_date,
    get_current_month_from_date,
    get_date_through,
    get_yesterday_eastern,
    parse_date_with_timezone,
)
from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import get_admin_db

# MongoDB collection name constants
CONFIGURATIONS_COLLECTION = "Configurations"
INVENTORY_VALUES_COLLECTION = "InventoryValues"
SALE_VALUES_COLLECTION = "SaleValues"
PURCHASE_REPORTS_COLLECTION = "purchase_reports"
REPORT_SUMMARY_COLLECTION = "ReportSummary"
CLIENTS_COLLECTION = "Clients"


def get_client_config_from_admin_db(
    database_name: str, mongo_uri: str = DEFAULT_MONGO_URI
) -> dict[str, Any]:
    """
    Fetch client configuration from AdminDB clients collection by DatabaseName.
    Returns a dict with config values, or empty dict if not found.
    Logs errors but does not raise exceptions (non-critical function).
    """
    logger = get_logger("excel_generator")
    try:
        admin_db = get_admin_db(mongo_uri)
        if admin_db is None:
            logger.warning("AdminDB connection failed, returning empty config")
            return {}

        client_doc = admin_db[CLIENTS_COLLECTION].find_one(
            {"DatabaseName": database_name}, {"_id": 0}
        )
        if client_doc:
            return client_doc
        else:
            logger.warning(f"No client configuration found for database '{database_name}'")
            return {}
    except Exception as e:
        # This is a non-critical function, so we log the error but don't raise an exception
        # to avoid breaking the reporting process if AdminDB is unavailable
        logger.error(f"Failed to fetch client config from AdminDB: {e}")
        return {}


def save_to_excel(
    df: pd.DataFrame,
    client_config: dict[str, Any],
    date_through: str = None,
    logger_name: str = "excel_generator",
) -> bool:
    """
    Save DataFrame to Excel file.

    Args:
        df: DataFrame to save
        client_config: Client configuration dictionary
        date_through: Date string in YYYYMMDD format to use in filename (default: yesterday)
        logger_name: Name for the logger

    Returns:
        bool: True on success, False on failure
    """
    logger = get_logger(logger_name)
    client_code = client_config.get("ClientCode", "client")

    # Use provided date_through or default to yesterday
    if not date_through:
        yesterday = get_yesterday_eastern()
        date_through = format_date_for_filename(yesterday)

    output_dir = client_config.get("REPORT_OUTPUT_DIR") or str(DEFAULT_REPORT_OUTPUT_DIR)

    try:
        os.makedirs(output_dir, exist_ok=True)
        output_file = os.path.join(output_dir, f"{client_code}-{date_through}.xlsx")

        df.to_excel(output_file, index=False, engine="openpyxl")
        logger.info(f"Excel report saved to {output_file}")
        return True
    except Exception as e:
        logger.error(f"Failed to save Excel file: {e}")
        return False


def save_report_totals_to_admin_db(
    df: pd.DataFrame, client_code: str, date_through: str, admin_db: Database, logger
) -> bool:
    """
    Save column totals to AdminDB in ReportSummary collection.
    Excludes columns in exclude_from_zero_check and uses CSV filename as the key.
    Returns True on success, False on failure.
    Logs errors but does not raise exceptions (non-critical function).
    """
    try:

        exclude_from_zero_check = ["Client ID", "Store Location", "Date Through", "Class Code"]

        # Calculate totals for numeric columns only
        numeric_columns = df.select_dtypes(include=["number"]).columns.tolist()
        totals = {}

        for column in numeric_columns:
            if column not in exclude_from_zero_check:
                totals[column] = round(float(df[column].sum()), 2)

        # Create the document to save
        csv_filename = f"{client_code}-{date_through}"
        summary_doc = {
            "_id": csv_filename,
            "client_code": client_code,
            "date_through": date_through,
            "report_date": get_current_eastern_date(),
            "total_rows": len(df),
            "totals": totals,
        }

        # Save to AdminDB ReportSummary collection
        admin_db[REPORT_SUMMARY_COLLECTION].replace_one(
            {"_id": csv_filename}, summary_doc, upsert=True
        )

        logger.info(
            f"Report totals saved to AdminDB ReportSummary collection with key: {csv_filename}"
        )
        return True

    except Exception as e:
        logger.error(f"Failed to save report totals to AdminDB: {e}")
        return False


def _build_and_export_report(
    report_data, config, client_code, date_through, admin_db, logger, db=None
):
    """
    Build and export report to CSV file.
    Returns the number of rows in the report on success, or -1 on critical failure.
    """
    import pandas as pd

    try:
        df = pd.DataFrame(report_data)
        logger.info(f"Generated report with {len(df)} rows")

        # Get client config from admin database
        database_name = db.name if db is not None else ""
        client_config = get_client_config_from_admin_db(database_name)
        output_dir_csv = client_config.get("CSV_OUTPUT_DIR")

        # Use config fallback if admin db value is null or empty
        if not output_dir_csv:
            output_dir_csv = config.get("CSV_OUTPUT_DIR") or str(DEFAULT_CSV_OUTPUT_DIR)

        try:
            os.makedirs(output_dir_csv, exist_ok=True)
            output_file_csv = os.path.join(output_dir_csv, f"{client_code}-{date_through}.csv")

            df.to_csv(output_file_csv, index=False, quoting=1)
            logger.info(f"Report saved to {output_file_csv}")

            # Save report totals to admin DB (non-critical operation)
            if admin_db is not None:
                save_report_totals_to_admin_db(df, client_code, date_through, admin_db, logger)

            return len(df)
        except Exception as e:
            error_msg = f"Failed to save CSV file: {e}"
            logger.error(error_msg)
            # This is a critical error - we couldn't save the report
            raise RuntimeError(error_msg) from e
    except Exception as e:
        logger.error(f"Failed to generate report DataFrame: {e}")
        return -1


def get_logger_safe(logger, name="excel_generator"):
    """
    Safely get a logger instance.
    Returns the provided logger if not None, otherwise creates a new logger with the given name.
    """
    return logger if logger is not None else get_logger(name)


# get_date_through function has been moved to shopify_etl_runner.core.date_utils


def build_report_row(
    class_code,
    location_name,
    date_through,
    sale_vals,
    inventory_vals,
    purchase_dict,
    key,
    mode="standard",
):
    """
    Build a single row for the report.
    Returns a dictionary representing a row in the report.
    """
    row = {
        "Client ID": key.get("client_code"),
        "Store Location": location_name,
        "Date Through": date_through,
        "Class Code": class_code,
        "Net Sales": sale_vals.get("NetSale", 0.0),
        "Sales Cost": sale_vals.get("SaleCost", 0.0),
        "Markdowns": sale_vals.get("Markdown", 0.0),
        "On Hand @ Retail": inventory_vals.get("OhValueAtRetail", 0.0),
        "On Hand @ Cost": inventory_vals.get("OhValueAtCost", 0.0),
        "Receiving @ Retail": purchase_dict["received"]
        .get(key["dict_key"], {})
        .get("ReceivedAtRetail", 0.0),
        "Receiving @ Cost": purchase_dict["received"]
        .get(key["dict_key"], {})
        .get("ReceivedAtCost", 0.0),
        "Transfers In @ Retail": 0.0,
        "Transfers in @ Cost": 0.0,
        "Transfers out @ Retail": 0.0,
        "Transfers out @ Cost": 0.0,
        "RTV @ Retail": 0.0,
        "RTV @ Cost": 0.0,
        "Inventory Adjustment @ Retail": 0.0,
        "Inventory Adjustment @ Cost": 0.0,
        "On Order Current Month @ Retail": purchase_dict["expected_current"]
        .get(key["dict_key"], {})
        .get("ReceivedAtRetail", 0.0),
        "On Order Current Month @ Cost": purchase_dict["expected_current"]
        .get(key["dict_key"], {})
        .get("ReceivedAtCost", 0.0),
        "On Order + 1 @ Retail": purchase_dict["expected"]
        .get("On Order +1", {})
        .get(key["dict_key"], {})
        .get("ReceivedAtRetail", 0.0),
        "On Order + 1 @ Cost": purchase_dict["expected"]
        .get("On Order +1", {})
        .get(key["dict_key"], {})
        .get("ReceivedAtCost", 0.0),
    }
    for i in range(2, 12):
        month_key = f"On Order +{i}"
        row[f"On Order +{i} @ Retail"] = (
            purchase_dict["expected"]
            .get(month_key, {})
            .get(key["dict_key"], {})
            .get("ReceivedAtRetail", 0.0)
        )
        row[f"On Order +{i} @ Cost"] = (
            purchase_dict["expected"]
            .get(month_key, {})
            .get(key["dict_key"], {})
            .get("ReceivedAtCost", 0.0)
        )
    return row


def filter_and_export_report(
    report_data, config, client_code, date_through, admin_db, logger, db=None
):
    """
    Filter out rows with all zeros and export the report.
    Returns the number of rows in the filtered report on success, or raises an exception on critical failure.
    """
    try:
        # Sort by Store Location, then Class Code
        report_data.sort(key=lambda x: (x.get("Store Location", ""), x.get("Class Code", "")))

        exclude_from_zero_check = ["Client ID", "Store Location", "Date Through", "Class Code"]
        filtered_data = []
        for row in report_data:
            columns_to_check = [k for k in row.keys() if k not in exclude_from_zero_check]
            if all(row[field] == 0.0 for field in columns_to_check):
                continue
            filtered_data.append(row)

        logger.info(f"Filtered report data from {len(report_data)} to {len(filtered_data)} rows")
        return _build_and_export_report(
            filtered_data, config, client_code, date_through, admin_db, logger, db=db
        )
    except Exception as e:
        error_msg = f"Failed to filter and export report: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e


# --- Standard report ---
def generate_and_export_report(
    db: Database,
    config: dict[str, Any],
    admin_db: Database | None = None,
    logger=None,
    start_date=None,
    end_date=None,
) -> int:
    """
    Generate and export standard report.
    If both start_date and end_date are provided, generates the report for that date range.
    Otherwise, uses the default date (yesterday).

    Args:
        db (Database): MongoDB database connection
        config (Dict[str, Any]): Configuration dictionary
        admin_db (Database, optional): AdminDB connection
        logger (Logger, optional): Logger instance
        start_date (str, optional): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format

    Returns:
        int: Number of rows in the report on success, or raises an exception on critical failure
    """
    logger = get_logger_safe(logger)

    # Log if using custom date range
    if start_date and end_date:
        logger.info(f"Generating report with custom date range: {start_date} to {end_date}")
    else:
        logger.info("Generating report with default date (yesterday)")

    try:
        client_code = db[CONFIGURATIONS_COLLECTION].find_one({}, {"ClientCode": 1, "_id": 0})
        client_code = client_code.get("ClientCode", "client") if client_code else "client"
    except Exception as e:
        logger.warning(f"Configurations collection not found or error accessing it: {e}")
        client_code = "client"

    try:
        location_doc = db[CONFIGURATIONS_COLLECTION].find_one({}, {"storeLocation": 1, "_id": 0})
        location_name = location_doc.get("storeLocation", "") if location_doc else ""
    except Exception as e:
        logger.warning(f"Configurations collection not found or error accessing it: {e}")
        location_name = ""
    date_through, _ = get_date_through(start_date, end_date)
    # Aggregation and dicts as before
    try:
        inventory_values = list(
            db[INVENTORY_VALUES_COLLECTION].aggregate(
                [
                    {"$addFields": {"ClassCode": {"$ifNull": ["$ClassCode", "BLANK"]}}},
                    {
                        "$group": {
                            "_id": "$ClassCode",
                            "OhValueAtRetail": {"$sum": "$OhValueAtRetail"},
                            "OhValueAtCost": {"$sum": "$OhValueAtCost"},
                        }
                    },
                    {
                        "$project": {
                            "_id": 0,
                            "ClassCode": "$_id",
                            "OhValueAtRetail": {"$round": ["$OhValueAtRetail", 2]},
                            "OhValueAtCost": {"$round": ["$OhValueAtCost", 2]},
                        }
                    },
                ]
            )
        )
    except Exception as e:
        logger.warning(f"InventoryValues collection not found or error accessing it: {e}")
        inventory_values = []

    try:
        sale_values = list(
            db[SALE_VALUES_COLLECTION].aggregate(
                [
                    {"$addFields": {"ClassCode": {"$ifNull": ["$ClassCode", "BLANK"]}}},
                    {
                        "$group": {
                            "_id": "$ClassCode",
                            "NetSale": {"$sum": "$NetSale"},
                            "SaleCost": {"$sum": "$SaleCost"},
                            "Markdown": {"$sum": "$Markdown"},
                        }
                    },
                    {
                        "$project": {
                            "_id": 0,
                            "ClassCode": "$_id",
                            "NetSale": {"$round": ["$NetSale", 2]},
                            "SaleCost": {"$round": ["$SaleCost", 2]},
                            "Markdown": {"$round": ["$Markdown", 2]},
                        }
                    },
                ]
            )
        )
    except Exception as e:
        logger.warning(f"SaleValues collection not found or error accessing it: {e}")
        sale_values = []

    # Use aggregation pipeline for purchase_reports
    try:
        purchase_agg = list(
            db[PURCHASE_REPORTS_COLLECTION].aggregate(
                [
                    {"$addFields": {"ClassCode": {"$ifNull": ["$ClassCode", "BLANK"]}}},
                    {
                        "$group": {
                            "_id": {
                                "onOrderForMonth": "$onOrderForMonth",
                                "ClassCode": "$ClassCode",
                            },
                            "ReceivedAtCost": {"$sum": "$ReceivedAtCost"},
                            "ReceivedAtRetail": {"$sum": "$ReceivedAtRetail"},
                        }
                    },
                    {"$sort": {"_id": 1}},
                    {
                        "$project": {
                            "_id": 0,
                            "ClassCode": "$_id.ClassCode",
                            "onOrderForMonth": "$_id.onOrderForMonth",
                            "ReceivedAtCost": {"$round": ["$ReceivedAtCost", 2]},
                            "ReceivedAtRetail": {"$round": ["$ReceivedAtRetail", 2]},
                        }
                    },
                ]
            )
        )
    except Exception as e:
        logger.warning(f"PurchaseReports collection not found or error accessing it: {e}")
        purchase_agg = []

    # Build purchase_dict from aggregation result
    purchase_dict = {
        "received": {},
        "expected": {f"On Order +{i}": {} for i in range(1, 12)},
        "expected_current": {},
    }
    # Use end_date for current_month calculation if provided, otherwise use yesterday
    if end_date:
        current_date = parse_date_with_timezone(end_date, FORMAT_YYYY_MM_DD)
        if current_date:
            logger.info(f"Using custom end date for current month calculation: {end_date}")
        else:
            logger.warning(f"Invalid date format for end_date: {end_date}. Using default date.")
            current_date = get_yesterday_eastern()
    else:
        current_date = get_yesterday_eastern()

    current_month = get_current_month_from_date(current_date)
    for doc in purchase_agg:
        class_code = doc.get("ClassCode", "BLANK")
        on_order_month = doc.get("onOrderForMonth", "")
        received_at_retail = doc.get("ReceivedAtRetail", 0.0)
        received_at_cost = doc.get("ReceivedAtCost", 0.0)
        if on_order_month == current_month:
            purchase_dict["received"][class_code] = {
                "ReceivedAtRetail": received_at_retail,
                "ReceivedAtCost": received_at_cost,
            }
            purchase_dict["expected_current"][class_code] = {
                "ReceivedAtRetail": received_at_retail,
                "ReceivedAtCost": received_at_cost,
            }
        elif on_order_month == "On Order Current Month":
            purchase_dict["expected_current"][class_code] = {
                "ReceivedAtRetail": received_at_retail,
                "ReceivedAtCost": received_at_cost,
            }
        elif on_order_month.startswith("On Order +"):
            purchase_dict["expected"].setdefault(on_order_month, {})[class_code] = {
                "ReceivedAtRetail": received_at_retail,
                "ReceivedAtCost": received_at_cost,
            }
    inventory_values_dict = {
        item["ClassCode"]: {
            "OhValueAtRetail": item.get("OhValueAtRetail", 0.0),
            "OhValueAtCost": item.get("OhValueAtCost", 0.0),
        }
        for item in inventory_values
        if "ClassCode" in item
    }
    sale_values_dict = {
        item["ClassCode"]: {
            "NetSale": item.get("NetSale", 0.0),
            "SaleCost": item.get("SaleCost", 0.0),
            "Markdown": item.get("Markdown", 0.0),
        }
        for item in sale_values
        if "ClassCode" in item
    }
    class_codes = set()
    class_codes.update(item["ClassCode"] for item in inventory_values if item.get("ClassCode"))
    class_codes.update(item["ClassCode"] for item in sale_values if item.get("ClassCode"))
    class_codes.update(item.get("ClassCode") for item in purchase_agg if item.get("ClassCode"))
    class_codes.add("BLANK")
    report_data = []
    for class_code in sorted(class_codes):
        sale_vals = sale_values_dict.get(class_code, {})
        inventory_vals = inventory_values_dict.get(class_code, {})
        key = {"client_code": client_code, "dict_key": class_code}
        row = build_report_row(
            class_code,
            location_name,
            date_through,
            sale_vals,
            inventory_vals,
            purchase_dict,
            key,
            mode="standard",
        )
        report_data.append(row)

    return filter_and_export_report(
        report_data, config, client_code, date_through, admin_db, logger, db=db
    )


# --- Location-based report ---
def generate_and_export_location_report(
    db: Database,
    config: dict[str, Any],
    admin_db: Database | None = None,
    logger=None,
    start_date=None,
    end_date=None,
) -> int:
    """
    Generate and export location-based report.
    If both start_date and end_date are provided, generates the report for that date range.
    Otherwise, uses the default date (yesterday).

    Args:
        db (Database): MongoDB database connection
        config (Dict[str, Any]): Configuration dictionary
        admin_db (Database, optional): AdminDB connection
        logger (Logger, optional): Logger instance
        start_date (str, optional): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format

    Returns:
        int: Number of rows in the report on success, or raises an exception on critical failure
    """
    logger = get_logger_safe(logger)

    # Log if using custom date range
    if start_date and end_date:
        logger.info(
            f"Generating location report with custom date range: {start_date} to {end_date}"
        )
    else:
        logger.info("Generating location report with default date (yesterday)")

    client_code = db[CONFIGURATIONS_COLLECTION].find_one({}, {"ClientCode": 1, "_id": 0})
    client_code = client_code.get("ClientCode", "client") if client_code else "client"
    date_through, _ = get_date_through(start_date, end_date)
    mappings = list(db["location_mappings"].find({}, {"id": 1, "reportName": 1, "_id": 0}))
    location_id_to_report_name = {str(m["id"]): m["reportName"] for m in mappings}
    first_location_id = str(mappings[0]["id"]) if mappings else "BLANK"
    inventory_values = list(
        db[INVENTORY_VALUES_COLLECTION].aggregate(
            [
                {
                    "$addFields": {
                        "ClassCode": {"$ifNull": ["$ClassCode", "BLANK"]},
                        "location_id": {"$ifNull": ["$location_id", first_location_id]},
                    }
                },
                {"$addFields": {"location_id": {"$toString": "$location_id"}}},
                {
                    "$group": {
                        "_id": {"ClassCode": "$ClassCode", "location_id": "$location_id"},
                        "OhValueAtRetail": {"$sum": "$OhValueAtRetail"},
                        "OhValueAtCost": {"$sum": "$OhValueAtCost"},
                    }
                },
                {
                    "$project": {
                        "_id": 0,
                        "ClassCode": "$_id.ClassCode",
                        "location_id": "$_id.location_id",
                        "OhValueAtRetail": {"$round": ["$OhValueAtRetail", 2]},
                        "OhValueAtCost": {"$round": ["$OhValueAtCost", 2]},
                    }
                },
            ]
        )
    )
    sale_values = list(
        db[SALE_VALUES_COLLECTION].aggregate(
            [
                {
                    "$addFields": {
                        "ClassCode": {"$ifNull": ["$ClassCode", "BLANK"]},
                        "location_id": {"$ifNull": ["$location_id", first_location_id]},
                    }
                },
                {"$addFields": {"location_id": {"$toString": "$location_id"}}},
                {
                    "$group": {
                        "_id": {"ClassCode": "$ClassCode", "location_id": "$location_id"},
                        "NetSale": {"$sum": "$NetSale"},
                        "SaleCost": {"$sum": "$SaleCost"},
                        "Markdown": {"$sum": "$Markdown"},
                    }
                },
                {
                    "$project": {
                        "_id": 0,
                        "ClassCode": "$_id.ClassCode",
                        "location_id": "$_id.location_id",
                        "NetSale": {"$round": ["$NetSale", 2]},
                        "SaleCost": {"$round": ["$SaleCost", 2]},
                        "Markdown": {"$round": ["$Markdown", 2]},
                    }
                },
            ]
        )
    )
    purchase_reports = list(
        db[PURCHASE_REPORTS_COLLECTION].aggregate(
            [
                {
                    "$addFields": {
                        "ClassCode": {"$ifNull": ["$ClassCode", "BLANK"]},
                        "location_id": {"$ifNull": ["$location_id", first_location_id]},
                    }
                },
                {"$addFields": {"location_id": {"$toString": "$location_id"}}},
                {
                    "$group": {
                        "_id": {
                            "ClassCode": "$ClassCode",
                            "location_id": "$location_id",
                            "onOrderForMonth": "$onOrderForMonth",
                            "report_type": "$report_type",
                        },
                        "ReceivedAtRetail": {"$sum": "$ReceivedAtRetail"},
                        "ReceivedAtCost": {"$sum": "$ReceivedAtCost"},
                    }
                },
                {
                    "$project": {
                        "_id": 0,
                        "ClassCode": "$_id.ClassCode",
                        "location_id": "$_id.location_id",
                        "onOrderForMonth": "$_id.onOrderForMonth",
                        "report_type": "$_id.report_type",
                        "ReceivedAtRetail": {"$round": ["$ReceivedAtRetail", 2]},
                        "ReceivedAtCost": {"$round": ["$ReceivedAtCost", 2]},
                    }
                },
            ]
        )
    )
    inventory_values_dict = {
        (str(item["ClassCode"]), str(item["location_id"])): {
            "OhValueAtRetail": item.get("OhValueAtRetail", 0.0),
            "OhValueAtCost": item.get("OhValueAtCost", 0.0),
        }
        for item in inventory_values
        if "ClassCode" in item and "location_id" in item
    }
    sale_values_dict = {
        (str(item["ClassCode"]), str(item["location_id"])): {
            "NetSale": item.get("NetSale", 0.0),
            "SaleCost": item.get("SaleCost", 0.0),
            "Markdown": item.get("Markdown", 0.0),
        }
        for item in sale_values
        if "ClassCode" in item and "location_id" in item
    }
    class_loc_pairs = set()
    for item in inventory_values:
        if item.get("ClassCode") and item.get("location_id"):
            class_loc_pairs.add((str(item["ClassCode"]), str(item["location_id"])))
    for item in sale_values:
        if item.get("ClassCode") and item.get("location_id"):
            class_loc_pairs.add((str(item["ClassCode"]), str(item["location_id"])))
    for item in purchase_reports:
        if item.get("ClassCode") and item.get("location_id"):
            class_loc_pairs.add((str(item["ClassCode"]), str(item["location_id"])))
    class_loc_pairs.add(("BLANK", "BLANK"))
    purchase_dict = {
        "received": {},
        "expected": {f"On Order +{i}": {} for i in range(1, 12)},
        "expected_current": {},
    }
    # Use end_date for current_month calculation if provided, otherwise use yesterday
    if end_date:
        current_date = parse_date_with_timezone(end_date, FORMAT_YYYY_MM_DD)
        if current_date:
            logger.info(f"Using custom end date for current month calculation: {end_date}")
        else:
            logger.warning(f"Invalid date format for end_date: {end_date}. Using default date.")
            current_date = get_yesterday_eastern()
    else:
        current_date = get_yesterday_eastern()

    current_month = get_current_month_from_date(current_date)
    for report in purchase_reports:
        class_code = report.get("ClassCode", "BLANK")
        location_id = str(report.get("location_id", "BLANK"))
        key_tuple = (str(class_code), location_id)
        if (
            report.get("report_type") == "received"
            and report.get("onOrderForMonth") == current_month
        ):
            purchase_dict["received"][key_tuple] = {
                "ReceivedAtRetail": report.get("ReceivedAtRetail", 0.0),
                "ReceivedAtCost": report.get("ReceivedAtCost", 0.0),
            }
        elif report.get("report_type") == "expected" and report.get("onOrderForMonth") in [
            current_month,
            "On Order Current Month",
        ]:
            purchase_dict["expected_current"][key_tuple] = {
                "ReceivedAtRetail": report.get("ReceivedAtRetail", 0.0),
                "ReceivedAtCost": report.get("ReceivedAtCost", 0.0),
            }
        elif report.get("report_type") == "expected":
            purchase_dict["expected"][report["onOrderForMonth"]][key_tuple] = {
                "ReceivedAtRetail": report.get("ReceivedAtRetail", 0.0),
                "ReceivedAtCost": report.get("ReceivedAtCost", 0.0),
            }
    report_data = []
    for class_code, location_id in sorted(class_loc_pairs):
        sale_vals = sale_values_dict.get((class_code, location_id), {})
        inventory_vals = inventory_values_dict.get((class_code, location_id), {})
        if location_id and location_id != "BLANK" and location_id in location_id_to_report_name:
            report_name = location_id_to_report_name[location_id]
        elif location_id_to_report_name:
            report_name = next(iter(location_id_to_report_name.values()))
        else:
            report_name = "BLANK"
        key = {"client_code": client_code, "dict_key": (class_code, location_id)}
        row = build_report_row(
            class_code,
            report_name,
            date_through,
            sale_vals,
            inventory_vals,
            purchase_dict,
            key,
            mode="location",
        )
        report_data.append(row)
    return filter_and_export_report(
        report_data, config, client_code, date_through, admin_db, logger, db=db
    )


def generate_and_export_report_entry(
    db: Database,
    config: dict[str, Any],
    admin_db: Database | None = None,
    logger=None,
    start_date=None,
    end_date=None,
) -> int:
    """
    Entry point: decides which report to generate based on config['location_based_reports'].
    If both start_date and end_date are provided, generates the report for that date range.
    Otherwise, uses the default date (yesterday).

    Args:
        db (Database): MongoDB database connection
        config (Dict[str, Any]): Configuration dictionary
        admin_db (Database, optional): AdminDB connection
        logger (Logger, optional): Logger instance
        start_date (str, optional): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format

    Returns:
        int: Number of rows in the report on success, or raises an exception on critical failure
    """
    logger = get_logger_safe(logger)

    try:
        if not config:
            error_msg = "Configuration is required for report generation"
            logger.error(error_msg)
            raise ValueError(error_msg)

        if config.get("location_based_reports", False):
            return generate_and_export_location_report(
                db, config, admin_db, logger, start_date, end_date
            )
        else:
            return generate_and_export_report(db, config, admin_db, logger, start_date, end_date)
    except Exception as e:
        error_msg = f"Failed to generate and export report: {e}"
        logger.error(error_msg)
        # Re-raise the exception to ensure error propagation
        raise RuntimeError(error_msg) from e
