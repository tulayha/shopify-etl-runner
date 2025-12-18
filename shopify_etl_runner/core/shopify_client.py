import time
from typing import Any

import requests

from .logger import get_logger

logger = get_logger(__name__)

DEFAULT_SHOPIFY_RETRIES = 3


def shopify_graphql_request(
    query: str,
    variables: dict[str, Any],
    shop_name: str,
    api_version: str,
    access_token: str,
    max_retries: int | None = None,
) -> dict[str, Any]:
    """
    Makes a parameterized GraphQL request to Shopify.
    Returns the response JSON on success.
    Raises exceptions on critical errors after retries are exhausted.
    """
    if not shop_name or not api_version or not access_token:
        error_msg = "Missing required parameters for Shopify GraphQL request"
        logger.error(error_msg)
        raise ValueError(error_msg)

    endpoint = f"https://{shop_name}.myshopify.com/admin/api/{api_version}/graphql.json"
    headers = {"Content-Type": "application/json", "X-Shopify-Access-Token": access_token}
    retries = DEFAULT_SHOPIFY_RETRIES if max_retries is None else max_retries
    last_error = None

    for attempt in range(retries if retries > 0 else 1):
        try:
            response = requests.post(
                endpoint, json={"query": query, "variables": variables}, headers=headers
            )
            response.raise_for_status()
            data = response.json()

            if "errors" in data:
                error_details = data["errors"]
                logger.error(f"Shopify GraphQL errors: {error_details}")

                # Handle max cost exceeded
                for err in error_details:
                    if (
                        isinstance(err, dict)
                        and err.get("extensions", {}).get("code") == "MAX_COST_EXCEEDED"
                    ):
                        cost = err.get("extensions", {}).get("cost")
                        max_cost = err.get("extensions", {}).get("maxCost")
                        error_msg = f"Shopify query cost exceeded: cost={cost}, maxCost={max_cost}. Query was not executed. See https://shopify.dev/api/usage/rate-limits for details."
                        logger.error(error_msg)
                        last_error = RuntimeError(error_msg)

                # Handle rate limiting - retry if throttled
                if any("Throttled" in str(err) for err in error_details):
                    logger.warning(
                        f"Rate limited by Shopify, retrying (attempt {attempt+1}/{retries})..."
                    )
                    time.sleep(3**attempt)
                    continue

                # If we have errors but data, log warning and return data
                if "data" in data and data["data"]:
                    logger.warning(
                        "GraphQL request returned data with errors, continuing with partial data"
                    )
                    time.sleep(0.5)
                    return data

                # If we have errors and no data, this is a critical error
                error_msg = f"GraphQL request failed with errors: {error_details}"
                last_error = RuntimeError(error_msg)

                # Only retry if this was a temporary error
                if any(
                    "Throttled" in str(err) or "timeout" in str(err).lower()
                    for err in error_details
                ):
                    time.sleep(3**attempt)
                    continue
                else:
                    # Don't retry for non-temporary errors
                    raise last_error

            # Success case
            time.sleep(1)  # Rate limiting precaution
            return data

        except requests.RequestException as e:
            error_msg = f"GraphQL request failed: {e}"
            logger.error(f"{error_msg} (attempt {attempt+1}/{retries})")
            last_error = e
            time.sleep(2**attempt)

    # If we've exhausted retries, raise the last error
    if last_error:
        error_msg = f"Failed to make Shopify GraphQL request after {retries} attempts: {last_error}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from last_error
    else:
        error_msg = f"Failed to make Shopify GraphQL request after {retries} attempts"
        logger.error(error_msg)
        raise RuntimeError(error_msg)


def shopify_rest_request(
    method: str,
    endpoint: str,
    shop_name: str,
    api_version: str,
    access_token: str,
    params: dict[str, Any] | None = None,
    data: Any = None,
    max_retries: int | None = None,
) -> dict[str, Any]:
    """
    Makes a parameterized REST API request to Shopify.
    Returns the response JSON on success.
    Raises exceptions on critical errors after retries are exhausted.
    """
    if not method or not endpoint or not shop_name or not api_version or not access_token:
        error_msg = "Missing required parameters for Shopify REST request"
        logger.error(error_msg)
        raise ValueError(error_msg)

    url = f"https://{shop_name}.myshopify.com/admin/api/{api_version}/{endpoint}"
    headers = {"Content-Type": "application/json", "X-Shopify-Access-Token": access_token}
    if params is None:
        params = {}

    retries = DEFAULT_SHOPIFY_RETRIES if max_retries is None else max_retries
    last_error = None

    for attempt in range(retries if retries > 0 else 1):
        try:
            response = requests.request(method, url, headers=headers, params=params, json=data)
            response.raise_for_status()
            return response.json()

        except requests.HTTPError as e:
            error_msg = f"REST request HTTP error: {e}"
            logger.error(f"{error_msg} (attempt {attempt+1}/{retries})")
            last_error = e

            # Check if we're rate limited (429 status code)
            if response.status_code == 429:
                retry_after = int(response.headers.get("Retry-After", 2))
                logger.warning(
                    f"Rate limited by Shopify, waiting {retry_after} seconds before retry"
                )
                time.sleep(retry_after)
            else:
                # Exponential backoff for other errors
                time.sleep(2**attempt)

        except requests.RequestException as e:
            error_msg = f"REST request failed: {e}"
            logger.error(f"{error_msg} (attempt {attempt+1}/{retries})")
            last_error = e
            time.sleep(2**attempt)

    # If we've exhausted retries, raise the last error
    if last_error:
        error_msg = f"Failed to make Shopify REST request after {retries} attempts: {last_error}"
        logger.error(error_msg)
        raise RuntimeError(error_msg) from last_error
    else:
        error_msg = f"Failed to make Shopify REST request after {retries} attempts"
        logger.error(error_msg)
        raise RuntimeError(error_msg)
