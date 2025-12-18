"""
Date utility functions for consistent date handling across the iStock ETL project.
Provides centralized timezone handling, date parsing, and date formatting functions.
"""

from datetime import datetime, timedelta

import pytz
from dateutil.relativedelta import relativedelta

from shopify_etl_runner.core.logger import get_logger

# Default timezone for all date operations
DEFAULT_TIMEZONE = "US/Eastern"

# Common date formats
FORMAT_YYYY_MM_DD = "%Y-%m-%d"
FORMAT_YYYYMMDD = "%Y%m%d"
FORMAT_YYYY_MM = "%Y-%m"
FORMAT_MONTH_YEAR = "%B %Y"


def get_eastern_timezone():
    """
    Get the US/Eastern timezone object.

    Returns:
        pytz.timezone: Eastern timezone object
    """
    return pytz.timezone(DEFAULT_TIMEZONE)


def get_current_eastern_date(offset_days: int = 0) -> datetime:
    """
    Get the current date in Eastern timezone with optional day offset.

    Args:
        offset_days (int): Number of days to offset (negative for past, positive for future)

    Returns:
        datetime: Current date in Eastern timezone with offset applied
    """
    eastern_tz = get_eastern_timezone()
    return datetime.now(eastern_tz) + timedelta(days=offset_days)


def get_yesterday_eastern() -> datetime:
    """
    Get yesterday's date in Eastern timezone.

    Returns:
        datetime: Yesterday's date in Eastern timezone
    """
    return get_current_eastern_date(offset_days=-1)


def parse_date_string(date_str: str, as_timezone: bool = True) -> datetime | None:
    """
    Parse a date string in YYYY-MM-DD format to a datetime object.

    Args:
        date_str (str): Date string in YYYY-MM-DD format
        as_timezone (bool): If True, returns a timezone-aware datetime in Eastern timezone

    Returns:
        datetime: Parsed datetime object, or None if parsing fails
    """
    try:
        date_obj = datetime.strptime(date_str, "%Y-%m-%d")
        if as_timezone:
            eastern_tz = get_eastern_timezone()
            return eastern_tz.localize(date_obj)
        return date_obj
    except ValueError:
        logger = get_logger("date_utils")
        logger.warning(f"Invalid date format: {date_str}. Expected YYYY-MM-DD.")
        return None


def get_date_range(
    start_date: str | None = None, end_date: str | None = None
) -> tuple[datetime, datetime]:
    """
    Get a date range from start_date and end_date strings.
    If both are provided, returns the parsed dates.
    If either is missing or invalid, defaults to current month-to-date (1st of month to yesterday).

    Args:
        start_date (str, optional): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format

    Returns:
        tuple: (start_datetime, end_datetime) - Both timezone-aware in Eastern timezone
    """
    logger = get_logger("date_utils")
    eastern_tz = get_eastern_timezone()
    yesterday = get_yesterday_eastern()

    if start_date and end_date:
        start_dt = parse_date_string(start_date)
        end_dt = parse_date_string(end_date)

        if start_dt and end_dt:
            # Set start to beginning of day and end to end of day
            start_dt = start_dt.replace(hour=0, minute=0, second=0, microsecond=0)
            end_dt = end_dt.replace(hour=23, minute=59, second=59, microsecond=999999)

            # Validate that start date is before or equal to end date
            if start_dt <= end_dt:
                logger.info(f"Using custom date range: {start_date} to {end_date}")
                return start_dt, end_dt
            else:
                logger.warning(
                    f"Start date {start_date} must be before or equal to end date {end_date}. Using default range."
                )
        else:
            logger.warning("Invalid date format. Using default month-to-date range.")

    # Default: current month-to-date (1st of month to yesterday)
    start_dt = datetime(yesterday.year, yesterday.month, 1, 0, 0, 0, 0, tzinfo=eastern_tz)
    end_dt = yesterday.replace(hour=23, minute=59, second=59, microsecond=999999)
    logger.info(
        f"Using default month-to-date range: {start_dt.strftime('%Y-%m-%d')} to {end_dt.strftime('%Y-%m-%d')}"
    )

    return start_dt, end_dt


def get_date_through(
    start_date: str | None = None, end_date: str | None = None
) -> tuple[str, datetime]:
    """
    Get the date through string and datetime object in Eastern timezone.
    If both start_date and end_date are provided, uses end_date as the date through.
    Otherwise, uses yesterday's date in Eastern timezone.

    Args:
        start_date (str, optional): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format

    Returns:
        tuple: (date_string, datetime_object)
            - date_string: Formatted as YYYYMMDD for filenames
            - datetime_object: Timezone-aware datetime in Eastern timezone
    """
    logger = get_logger("date_utils")

    if start_date and end_date:
        end_dt = parse_date_string(end_date)
        if end_dt:
            logger.info(f"Using custom end date as date through: {end_date}")
            return end_dt.strftime("%Y%m%d"), end_dt
        else:
            logger.warning(f"Invalid date format for end_date: {end_date}. Using default date.")

    # Default: use yesterday's date
    yesterday = get_yesterday_eastern()
    return yesterday.strftime("%Y%m%d"), yesterday


def get_current_month(start_date: str | None = None, end_date: str | None = None) -> str:
    """
    Get the current month string in YYYY-MM format.
    If end_date is provided, uses that date's month.
    Otherwise, uses yesterday's date in Eastern timezone.

    Args:
        start_date (str, optional): Start date in YYYY-MM-DD format (not used, included for API consistency)
        end_date (str, optional): End date in YYYY-MM-DD format

    Returns:
        str: Month string in YYYY-MM format
    """
    logger = get_logger("date_utils")

    if end_date:
        end_dt = parse_date_string(end_date)
        if end_dt:
            logger.info(f"Using custom end date for current month calculation: {end_date}")
            return end_dt.strftime("%Y-%m")
        else:
            logger.warning(f"Invalid date format for end_date: {end_date}. Using default date.")

    # Default: use yesterday's date
    yesterday = get_yesterday_eastern()
    return yesterday.strftime("%Y-%m")


def format_date_for_filename(date_obj: datetime | str) -> str:
    """
    Format a date object or string for use in filenames.

    Args:
        date_obj: Either a datetime object or a date string in YYYY-MM-DD format

    Returns:
        str: Date string formatted as YYYYMMDD for filenames
    """
    if isinstance(date_obj, str):
        date_dt = parse_date_string(date_obj, as_timezone=False)
        if date_dt:
            return date_dt.strftime(FORMAT_YYYYMMDD)
        return date_obj.replace("-", "")

    return date_obj.strftime(FORMAT_YYYYMMDD)


def parse_date_with_timezone(date_str: str, format_str: str = FORMAT_YYYY_MM_DD) -> datetime | None:
    """
    Parse a date string with the given format and make it timezone-aware in Eastern timezone.

    Args:
        date_str (str): Date string to parse
        format_str (str): Format string for parsing (default: YYYY-MM-DD)

    Returns:
        datetime: Timezone-aware datetime in Eastern timezone, or None if parsing fails
    """
    logger = get_logger("date_utils")
    try:
        date_obj = datetime.strptime(date_str, format_str)
        eastern_tz = get_eastern_timezone()
        return eastern_tz.localize(date_obj)
    except ValueError:
        logger.warning(f"Invalid date format: {date_str}. Expected {format_str}.")
        return None


def get_current_month_from_date(date_obj: datetime | None = None) -> str:
    """
    Get the month string in YYYY-MM format from a datetime object.
    If no date is provided, uses yesterday's date in Eastern timezone.

    Args:
        date_obj (datetime, optional): Datetime object to extract month from

    Returns:
        str: Month string in YYYY-MM format
    """
    if date_obj is None:
        date_obj = get_yesterday_eastern()

    return date_obj.strftime(FORMAT_YYYY_MM)


def get_month_year_display(date_obj: datetime | None = None) -> str:
    """
    Get a human-readable month and year string (e.g., 'July 2025').
    If no date is provided, uses yesterday's date in Eastern timezone.

    Args:
        date_obj (datetime, optional): Datetime object to extract month/year from

    Returns:
        str: Month and year string (e.g., 'July 2025')
    """
    if date_obj is None:
        date_obj = get_yesterday_eastern()

    return date_obj.strftime(FORMAT_MONTH_YEAR)


def get_first_day_of_month(date_obj: datetime | None = None) -> datetime:
    """
    Get the first day of the month for a given date.
    If no date is provided, uses yesterday's date in Eastern timezone.

    Args:
        date_obj (datetime, optional): Datetime object to get first day of month for

    Returns:
        datetime: First day of the month as timezone-aware datetime in Eastern timezone
    """
    if date_obj is None:
        date_obj = get_yesterday_eastern()

    eastern_tz = get_eastern_timezone()
    first_day = datetime(date_obj.year, date_obj.month, 1, 0, 0, 0, 0)

    # Make timezone-aware if it's not already
    if first_day.tzinfo is None:
        first_day = eastern_tz.localize(first_day)

    return first_day


def get_last_day_of_month(date_obj: datetime | None = None) -> datetime:
    """
    Get the last day of the month for a given date.
    If no date is provided, uses yesterday's date in Eastern timezone.

    Args:
        date_obj (datetime, optional): Datetime object to get last day of month for

    Returns:
        datetime: Last day of the month as timezone-aware datetime in Eastern timezone
    """
    if date_obj is None:
        date_obj = get_yesterday_eastern()

    eastern_tz = get_eastern_timezone()

    # Get first day of next month, then subtract one day
    if date_obj.month == 12:
        first_day_next_month = datetime(date_obj.year + 1, 1, 1, 0, 0, 0, 0)
    else:
        first_day_next_month = datetime(date_obj.year, date_obj.month + 1, 1, 0, 0, 0, 0)

    last_day = first_day_next_month - timedelta(days=1)
    last_day = last_day.replace(hour=23, minute=59, second=59, microsecond=999999)

    # Make timezone-aware if it's not already
    if last_day.tzinfo is None:
        last_day = eastern_tz.localize(last_day)

    return last_day


def get_month_offset(months: int, date_obj: datetime | None = None) -> datetime:
    """
    Get a date with the specified month offset from the given date.
    If no date is provided, uses yesterday's date in Eastern timezone.

    Args:
        months (int): Number of months to offset (negative for past, positive for future)
        date_obj (datetime, optional): Datetime object to offset from

    Returns:
        datetime: Date with month offset applied as timezone-aware datetime in Eastern timezone
    """
    if date_obj is None:
        date_obj = get_yesterday_eastern()

    return date_obj + relativedelta(months=months)


def format_date(date_obj: datetime | str, format_str: str = FORMAT_YYYY_MM_DD) -> str:
    """
    Format a date object or string using the specified format.

    Args:
        date_obj: Either a datetime object or a date string in YYYY-MM-DD format
        format_str (str): Format string to use for formatting

    Returns:
        str: Formatted date string
    """
    if isinstance(date_obj, str):
        date_dt = parse_date_string(date_obj, as_timezone=False)
        if date_dt:
            return date_dt.strftime(format_str)
        return date_obj

    return date_obj.strftime(format_str)
