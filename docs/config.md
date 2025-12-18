# Configuration Reference

This project uses MongoDB for state and Shopify/Stocky credentials. Below is the expected shape and how to populate it.

## AdminDB
- **Database**: `AdminDB`
- **Collection**: `Clients`
- **Document fields (per client)**:
  - `DatabaseName` *(string, required)*: client DB name.
  - `ClientCode` *(string, recommended)*: short code for reports.
  - `ShopifyStoreName` *(string, required)*: store name without `.myshopify.com`.
  - `ShopifyAccessToken` *(string, required)*.
  - `API_VERSION` *(string, optional, default `2025-01`)*.
  - `StockyApiKey` *(string, optional)*.
  - `REPORT_OUTPUT_DIR` / `CSV_OUTPUT_DIR` *(string, optional)*: override output locations.

## Client DB (per client)
- **Collections ensured by bootstrap**:
  - `Configurations` *(single doc; Shopify/Stocky creds and flags)*
  - `FetchMetadata`
  - `SaleOrders`
  - `SaleValues`
  - `InventoryValues`
  - `purchase_items`
  - `purchase_reports`
  - `ReportSummary`
  - `shopify_locations`
- **Configurations document fields** (typical):
  - `ShopifyStoreName` *(required)*
  - `ShopifyAccessToken` *(required)*
  - `API_VERSION` *(optional, default `2025-01` if missing)*
  - `StockyApiKey` *(optional)*
  - `REPORT_OUTPUT_DIR` / `CSV_OUTPUT_DIR` *(optional)*
  - Pipeline flags such as `location_based_reports` if used by your reports.

## Environment variables
Loaded from `.env` if present (defaults in `core/config.py`):
  - `SHOPIFY_ETL_MONGO_URI` (default `mongodb://localhost:27017`)
  - `SHOPIFY_API_VERSION` (default `2025-01`)
  - `STOCKY_API_URL`
  - `STOCKY_API_URL_PING`
  - `SHOPIFY_ETL_REPORT_OUTPUT_DIR` (default `output/excel`)
  - `SHOPIFY_ETL_CSV_OUTPUT_DIR` (default `output/csv`)

## Bootstrap example
Use the helper to seed AdminDB and client DB:
```
python -m shopify_etl_runner.bootstrap \
  --mongo-uri "mongodb://localhost:27017" \
  --client-db "ClientA_DB" \
  --client-code "ClientA" \
  --shop-name "myshop" \
  --access-token "shpat_..." \
  --stocky-api-key "stocky_api_key_optional"
```

This:
- Upserts `AdminDB.Clients` with the provided metadata.
- Ensures required collections exist in `ClientA_DB`.
- Upserts `ClientA_DB.Configurations` with the provided credentials and optional paths.
