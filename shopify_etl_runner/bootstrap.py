"""Bootstrap utilities to seed AdminDB and client DBs for the Shopify ETL runner.

This CLI creates/updates AdminDB client metadata and prepares required collections
in a target client database. It is intentionally non-destructive: it uses upserts
and avoids dropping data.
"""

import argparse
import re
from typing import Any

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from shopify_etl_runner.core.config import DEFAULT_MONGO_URI
from shopify_etl_runner.core.logger import get_logger

logger = get_logger("bootstrap")


REQUIRED_CLIENT_COLLECTIONS = [
    "Configurations",
    "FetchMetadata",
    "SaleOrders",
    "SaleValues",
    "InventoryValues",
    "purchase_items",
    "purchase_reports",
    "ReportSummary",
    "shopify_locations",
]


def get_mongo_client(mongo_uri: str) -> MongoClient:
    try:
        client: MongoClient = MongoClient(mongo_uri)
        client.admin.command("ping")
        return client
    except Exception as exc:  # pragma: no cover - connection errors are environment-specific
        logger.error(f"Failed to connect to MongoDB at {mongo_uri}: {exc}")
        raise


def ensure_client_collections(client_db) -> None:
    """Ensure required collections exist by touching them."""

    for name in REQUIRED_CLIENT_COLLECTIONS:
        try:
            client_db[name].insert_one({"_id": "__bootstrap__"})
            client_db[name].delete_one({"_id": "__bootstrap__"})
            logger.info(f"Ensured collection '{name}' exists in DB '{client_db.name}'")
        except PyMongoError as exc:
            logger.warning(f"Could not ensure collection '{name}' in DB '{client_db.name}': {exc}")


def upsert_configuration(client_db, config: dict[str, Any]) -> None:
    if not config:
        return
    try:
        client_db["Configurations"].replace_one({}, config, upsert=True)
        logger.info(f"Upserted Configurations in DB '{client_db.name}'")
    except PyMongoError as exc:
        logger.error(f"Failed to upsert Configurations in DB '{client_db.name}': {exc}")
        raise


def upsert_admin_client(admin_db, client_meta: dict[str, Any]) -> None:
    database_name = client_meta.get("DatabaseName") or client_meta.get("databaseName")
    if not database_name:
        raise ValueError("DatabaseName is required to upsert AdminDB client metadata")
    try:
        admin_db["Clients"].replace_one({"DatabaseName": database_name}, client_meta, upsert=True)
        logger.info(f"Upserted AdminDB client metadata for '{database_name}'")
    except PyMongoError as exc:
        logger.error(f"Failed to upsert AdminDB client metadata: {exc}")
        raise


def build_client_config(args: argparse.Namespace) -> dict[str, Any]:
    config: dict[str, Any] = {
        "ShopifyStoreName": args.shop_name,
        "ShopifyAccessToken": args.access_token,
        "API_VERSION": args.api_version,
    }
    if args.stocky_api_key:
        config["StockyApiKey"] = args.stocky_api_key
    if args.report_output_dir:
        config["REPORT_OUTPUT_DIR"] = args.report_output_dir
    if args.csv_output_dir:
        config["CSV_OUTPUT_DIR"] = args.csv_output_dir
    return {k: v for k, v in config.items() if v is not None}


def build_admin_client_meta(args: argparse.Namespace) -> dict[str, Any]:
    meta = {
        "DatabaseName": args.client_db,
        "ClientCode": args.client_code or args.client_db,
        "ShopifyStoreName": args.shop_name,
        "ShopifyAccessToken": args.access_token,
        "API_VERSION": args.api_version,
    }
    if args.stocky_api_key:
        meta["StockyApiKey"] = args.stocky_api_key
    if args.report_output_dir:
        meta["REPORT_OUTPUT_DIR"] = args.report_output_dir
    if args.csv_output_dir:
        meta["CSV_OUTPUT_DIR"] = args.csv_output_dir
    return {k: v for k, v in meta.items() if v is not None}


def bootstrap(args: argparse.Namespace) -> int:
    validate_inputs(args)
    client: MongoClient = get_mongo_client(args.mongo_uri)
    admin_db = client["AdminDB"]
    client_db = client[args.client_db]

    # Admin client metadata
    admin_meta = build_admin_client_meta(args)
    upsert_admin_client(admin_db, admin_meta)

    # Client DB prep
    ensure_client_collections(client_db)
    client_config = build_client_config(args)
    if client_config:
        upsert_configuration(client_db, client_config)

    logger.info("Bootstrap complete")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bootstrap Mongo for Shopify ETL runner")
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")
    parser.add_argument("--client-db", required=True, help="Client database name to prepare")
    parser.add_argument("--client-code", help="Short client code; defaults to client DB name")
    parser.add_argument(
        "--shop-name", required=True, help="Shopify store name (without .myshopify.com)"
    )
    parser.add_argument("--access-token", required=True, help="Shopify access token")
    parser.add_argument("--api-version", default="2025-01", help="Shopify API version")
    parser.add_argument("--stocky-api-key", help="Stocky API key")
    parser.add_argument("--report-output-dir", help="Report output directory override")
    parser.add_argument("--csv-output-dir", help="CSV output directory override")
    return parser.parse_args()


def main() -> None:  # pragma: no cover - thin CLI wrapper
    args = parse_args()
    raise SystemExit(bootstrap(args))


if __name__ == "__main__":  # pragma: no cover
    main()


def validate_inputs(args: argparse.Namespace) -> None:
    """Basic guard rails on required values."""

    name_pattern = re.compile(r"^[A-Za-z0-9_-]{3,100}$")

    if not args.client_db or not name_pattern.match(args.client_db):
        raise ValueError("Invalid --client-db; use 3-100 chars of letters, numbers, _ or -")

    if args.client_code and not name_pattern.match(args.client_code):
        raise ValueError("Invalid --client-code; use 3-100 chars of letters, numbers, _ or -")

    if not args.shop_name or not name_pattern.match(args.shop_name):
        raise ValueError(
            "Invalid --shop-name; use 3-100 chars of letters, numbers, _ or - (no .myshopify.com)"
        )

    if not args.access_token or len(args.access_token.strip()) < 10:
        raise ValueError("Invalid --access-token; must be provided and at least 10 characters")
