from pymongo import MongoClient, errors
from pymongo.database import Database

from shopify_etl_runner.core.config import DEFAULT_MONGO_URI

from .logger import get_logger

logger = get_logger(__name__)


def get_mongo_client(mongo_uri: str) -> MongoClient:
    """
    Returns a MongoClient instance for the given URI.
    Raises an exception if connection fails.
    """
    try:
        client: MongoClient = MongoClient(mongo_uri)
        client.admin.command("ping")
        # logger.info(f"Connected to MongoDB at {mongo_uri}")
        return client
    except Exception as e:
        error_msg = f"Failed to connect to MongoDB: {e}"
        logger.error(error_msg)
        raise ConnectionError(error_msg) from e


def get_client_db(client_db_name: str, mongo_uri: str) -> Database:
    """
    Returns the Database object for the given client_db_name.
    Raises an exception if connection fails.
    """
    try:
        client = get_mongo_client(mongo_uri)
        return client[client_db_name]
    except Exception as e:
        error_msg = f"Failed to get database '{client_db_name}': {e}"
        logger.error(error_msg)
        raise ConnectionError(error_msg) from e


def fetch_client_config(db: Database) -> dict:
    """
    Fetches the client configuration from the 'Configurations' collection.
    Returns a dict with config values, or raises an exception if not found or on error.
    """
    try:
        config = db["Configurations"].find_one({}, {"_id": 0})
        if config:
            # logger.info(f"Fetched configuration for DB: {db.name}")
            return config
        else:
            error_msg = f"No configuration found in DB: {db.name}"
            logger.warning(error_msg)
            raise ValueError(error_msg)
    except errors.PyMongoError as e:
        error_msg = f"Error fetching configuration: {e}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from e


def get_admin_db(mongo_uri: str) -> Database:
    """
    Returns the AdminDB Database object.
    Raises an exception if connection fails.
    """
    try:
        client = get_mongo_client(mongo_uri)
        return client["AdminDB"]
    except Exception as e:
        error_msg = f"Failed to get AdminDB: {e}"
        logger.error(error_msg)
        raise ConnectionError(error_msg) from e


FETCH_METADATA_COLLECTION = "FetchMetadata"  # New collection in AdminDB


def get_active_client_db_names(mongo_uri: str = DEFAULT_MONGO_URI) -> list:
    """
    Get a list of database names for all active and automated clients.

    Args:
        mongo_uri: MongoDB URI to connect to

    Returns:
        list: List of database names for active and automated clients
    """
    try:
        client = None
        try:
            client = get_mongo_client(mongo_uri)
            db = client["AdminDB"]
            clients = db.Clients.find({"IsActive": True}, {"DatabaseName": 1})
            # clients = db.Clients.find({"IsActive": True, "IsAutomated": True}, {"DatabaseName": 1})
            return [c["DatabaseName"] for c in clients if "DatabaseName" in c]
        finally:
            if client:
                client.close()
    except Exception as e:
        logger.error(f"Error getting active client DB names: {e}")
        return []


def get_fetch_start_date_and_update(
    client_id,
    fetch_collection,
    last_response_max=None,
    mongo_uri=DEFAULT_MONGO_URI,
    first_time_fetch=False,
):
    """
    Centralized logic to get the start date for updated_at filter and update metadata in AdminDB.
    - client_id: unique client identifier (e.g., from config)
    - fetch_collection: e.g., 'inventoryItems'
    - last_response_max: max updated_at found in last response (ISO string)
    - mongo_uri: MongoDB connection string (defaults to localhost)
    - first_time_fetch: Flag indicating if this is a first-time fetch (not used for decision logic)
    Returns the date string to use for the next fetch.
    Raises exceptions on critical errors.
    """
    from datetime import datetime, timedelta

    import pytz

    try:
        if not client_id:
            error_msg = "Client ID is required"
            logger.error(error_msg)
            raise ValueError(error_msg)

        if not fetch_collection:
            error_msg = "Fetch collection name is required"
            logger.error(error_msg)
            raise ValueError(error_msg)

        # Get AdminDB connection
        admin_db = get_admin_db(mongo_uri)  # This will raise an exception if connection fails
        meta_col = admin_db[FETCH_METADATA_COLLECTION]

        # Get existing metadata
        try:
            doc = meta_col.find_one({"client_id": client_id}) or {}
            fetch_meta = doc.get("collections", {}).get(fetch_collection, {})
            last_filter = fetch_meta.get("last_filter")
            last_max = fetch_meta.get("last_max")
        except Exception as e:
            error_msg = f"Error retrieving fetch metadata for client '{client_id}': {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e

        # Decide which date to use for filtering
        if last_max:
            date_to_use = last_max
        elif last_filter:
            date_to_use = last_filter
        elif last_response_max:
            date_to_use = None
        else:
            # For inventory items and saleorders location updates, when no threshold is found, return empty string for no date filter
            # This ensures a full data fetch for inventory and full location update when no threshold exists
            if (
                fetch_collection == "inventoryItems"
                or fetch_collection == "update_saleorders_with_locations"
            ):
                logger.info(
                    f"No threshold found for client '{client_id}', collection '{fetch_collection}'. Using no date filter (full data fetch)."
                )
                return ""  # Empty string means no date filter

            # Default: current EST time - 1 day, set to first of that month at 00:00:00, then convert to UTC
            try:
                eastern = pytz.timezone("US/Eastern")
                now_est = datetime.now(eastern)

                # For other collections, use current date - 40 days > get first of that month at 00:00:00
                minus_one_day = now_est - timedelta(days=40)
                first_of_month_est = minus_one_day.replace(
                    day=1, hour=0, minute=0, second=0, microsecond=0
                )

                first_of_month_utc = first_of_month_est.astimezone(pytz.UTC)
                date_to_use = first_of_month_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
            except Exception as e:
                error_msg = f"Error calculating default date for fetch: {e}"
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e

        # Update the metadata if last_response_max is provided
        if last_response_max:
            try:
                update = {
                    f"collections.{fetch_collection}": {
                        "last_filter": date_to_use,  # This is the filter date that was actually used
                        "last_max": last_response_max,  # This is the max date from the response
                        "last_fetch_utc": datetime.now(pytz.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    }
                }
                meta_col.update_one({"client_id": client_id}, {"$set": update}, upsert=True)
                logger.info(
                    f"Updated fetch metadata for client '{client_id}', collection '{fetch_collection}'"
                )
            except Exception as e:
                # Log but don't raise - this is not a critical error that should stop the fetch process
                logger.warning(f"Failed to update fetch metadata: {e}")

        return date_to_use
    except Exception as e:
        if not isinstance(e, ValueError | ConnectionError | RuntimeError):
            error_msg = f"Unexpected error in get_fetch_start_date_and_update: {e}"
            logger.error(error_msg)
            raise RuntimeError(error_msg) from e
        raise  # Re-raise the original exception
