#!/usr/bin/env python
"""
ETL Pipeline Runner

This script orchestrates the execution of ETL pipeline steps for e-commerce data processing.
It supports running individual steps, sequences of steps, or predefined groups of steps
for one or more clients, with proper dependency management and parallel execution.
"""

import argparse
import importlib
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import (
    FIRST_COMPLETED,
    ThreadPoolExecutor,
    as_completed,
    wait,
)
from datetime import datetime

from shopify_etl_runner.core.logger import get_logger
from shopify_etl_runner.core.mongo_client import DEFAULT_MONGO_URI, get_active_client_db_names

# Get logger from core module
logger = get_logger("runner")

# Thread pool configuration
MAX_CONCURRENT_FETCHES = 2  # Max parallel steps per client
MAX_CONCURRENT_CLIENTS = 12  # Max parallel clients for all-clients operations
MAX_WORKERS_PER_CLIENT = 3  # Default thread pool size for per-client operations

# Pipeline step definitions - combined list with type and dependencies
PIPELINE_STEPS = [
    # Step name                          Type        Dependencies
    {"name": "fetch_locations", "type": "fetch", "dependencies": []},
    {"name": "fetch_inventory", "type": "fetch", "dependencies": []},
    {"name": "fetch_orders", "type": "fetch", "dependencies": []},
    {"name": "fetch_orders_fulfillments", "type": "fetch", "dependencies": []},
    {"name": "fetch_orders_fulfillment_orders", "type": "fetch", "dependencies": []},
    {"name": "fetch_purchase_orders", "type": "fetch", "dependencies": ["fetch_inventory"]},
    {
        "name": "update_saleorders_with_locations",
        "type": "process",
        "dependencies": [
            "fetch_locations",
            "fetch_orders",
            "fetch_orders_fulfillments",
            "fetch_orders_fulfillment_orders",
        ],
    },
    {
        "name": "generate_inventory_report",
        "type": "report",
        "dependencies": ["update_saleorders_with_locations"],
    },
    {"name": "generate_order_report", "type": "report", "dependencies": []},
    {"name": "generate_purchase_report", "type": "report", "dependencies": []},
    {
        "name": "update_class_codes",
        "type": "final",
        "dependencies": [
            "generate_inventory_report",
            "generate_order_report",
            "generate_purchase_report",
        ],
    },
    {"name": "export_excel", "type": "final", "dependencies": ["update_class_codes"]},
]


# Helper functions to get steps by type
def get_steps_by_type(step_type):
    return [step["name"] for step in PIPELINE_STEPS if step["type"] == step_type]


# Define convenience lists based on the combined structure
FETCH_STEPS = get_steps_by_type("fetch")
REPORT_STEPS = get_steps_by_type("report")
FINAL_STEPS = get_steps_by_type("final")

# Default sequence combines all steps in a logical order
DEFAULT_SEQUENCE = [step["name"] for step in PIPELINE_STEPS]

# Step dependencies (which steps must complete before others can start)
STEP_DEPENDENCIES = {step["name"]: step["dependencies"] for step in PIPELINE_STEPS}


def create_date_kwargs(start_date: str | None = None, end_date: str | None = None) -> dict:
    """
    Create a kwargs dictionary with date parameters if provided.

    Args:
        start_date: Optional start date string (format: YYYY-MM-DD)
        end_date: Optional end date string (format: YYYY-MM-DD)

    Returns:
        dict: Dictionary containing date parameters if provided
    """
    kwargs = {}
    if start_date:
        kwargs["start_date"] = start_date
    if end_date:
        kwargs["end_date"] = end_date
    return kwargs


def get_mongo_logger(mongo_uri: str) -> object | None:
    """
    Get a MongoDB logger instance if available.

    Args:
        mongo_uri: MongoDB URI to connect to

    Returns:
        Optional MongoDB logger instance or None if not available
    """
    try:
        from shopify_etl_runner.core.mongo_logger import get_mongo_logger as get_logger_instance

        return get_logger_instance(mongo_uri)
    except ImportError:
        logger.warning("MongoLogger not available, continuing without MongoDB logging")
        return None


# get_active_client_db_names is now imported from shopify_etl_runner.core.mongo_client


def run_step(
    step: str, client_db_name: str, mongo_uri: str, mongo_logger=None, pipeline_id=None, **kwargs
) -> bool:
    """
    Run a single pipeline step with consistent parameter passing.

    Args:
        step: The step name to run
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI
        mongo_logger: Optional MongoDB logger
        pipeline_id: Optional pipeline ID for logging
        **kwargs: Additional parameters to pass to the step

    Returns:
        bool: True if the step succeeded, False otherwise
    """
    logger.info(f"Running step '{step}' for client DB '{client_db_name}'")

    # Log step start if MongoDB logger is available
    step_log_id = None
    step_start_time = None
    if mongo_logger and pipeline_id:
        (step_start_time, step_log_id) = mongo_logger.log_step_start(
            step, pipeline_id, client_db_name
        )

    try:
        # Import the step module dynamically
        try:
            module = importlib.import_module(f"shopify_etl_runner.pipelines.{step}")
        except ImportError as e:
            logger.error(f"Failed to import step '{step}': {e}")
            if mongo_logger and pipeline_id and step_start_time and step_log_id:
                error_msg = f"Import error: {e}"
                mongo_logger.log_step_end(
                    step,
                    step_start_time,
                    step_log_id,
                    pipeline_id,
                    client_db_name,
                    False,
                    error_msg,
                )
            return False

        # Get the main_override function from the module
        try:
            run_func = module.main_override
        except AttributeError as e:
            logger.error(f"Step '{step}' does not have a run function: {e}")
            if mongo_logger and pipeline_id and step_start_time and step_log_id:
                error_msg = f"Missing run function: {e}"
                mongo_logger.log_step_end(
                    step,
                    step_start_time,
                    step_log_id,
                    pipeline_id,
                    client_db_name,
                    False,
                    error_msg,
                )
            return False

        # Run the step with all parameters
        try:
            result = run_func(client_db_name, mongo_uri, **kwargs)
            if result:
                if mongo_logger and pipeline_id and step_start_time and step_log_id:
                    mongo_logger.log_step_end(
                        step, step_start_time, step_log_id, pipeline_id, client_db_name, True
                    )
                return True
            else:
                logger.error(f"Step '{step}' failed for client DB '{client_db_name}'")
                if mongo_logger and pipeline_id and step_start_time and step_log_id:
                    error_msg = "Step execution failed"
                    mongo_logger.log_step_end(
                        step,
                        step_start_time,
                        step_log_id,
                        pipeline_id,
                        client_db_name,
                        False,
                        error_msg,
                    )
                return False
        except Exception as e:
            error_msg = f"Error in step execution: {str(e)}"
            logger.error(
                f"Error running step '{step}' for client DB '{client_db_name}': {e}", exc_info=True
            )

            # Log step failure with the actual error message
            if mongo_logger and pipeline_id and step_start_time and step_log_id:
                mongo_logger.log_step_end(
                    step,
                    step_start_time,
                    step_log_id,
                    pipeline_id,
                    client_db_name,
                    False,
                    error_msg,
                )
            return False

    except Exception as e:
        error_msg = f"Error running step '{step}' for client DB '{client_db_name}': {e}"
        logger.error(error_msg, exc_info=True)

        # Log step failure if MongoDB logger is available
        if mongo_logger and pipeline_id and step_start_time and step_log_id:
            try:
                mongo_logger.log_step_end(
                    step,
                    step_start_time,
                    step_log_id,
                    pipeline_id,
                    client_db_name,
                    False,
                    error_msg,
                )
            except Exception as log_error:
                # Critical error - we must ensure step is marked as failed
                logger.critical(
                    f"Failed to log step end for '{step}': {log_error}. This may leave the step in a 'running' state."
                )

        return False


def run_steps_in_sequence(
    steps: list[str],
    client_db_name: str,
    mongo_uri: str,
    mongo_logger=None,
    pipeline_id=None,
    **kwargs,
) -> bool:
    """
    Run a sequence of pipeline steps in order.

    Args:
        steps: List of step names to run in sequence
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI
        mongo_logger: Optional MongoDB logger
        pipeline_id: Optional pipeline ID for logging
        **kwargs: Additional parameters to pass to each step

    Returns:
        bool: True if all steps succeeded, False if any step failed
    """
    logger.info(f"Running {len(steps)} steps in sequence for client DB '{client_db_name}'")

    for step in steps:
        if not run_step(step, client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs):
            logger.error(
                f"Step '{step}' failed for client DB '{client_db_name}', stopping sequence"
            )
            return False

    logger.info(f"All steps completed successfully for client DB '{client_db_name}'")
    return True


def run_first_time_fetch(
    client_db_name: str,
    mongo_uri: str,
    mongo_logger=None,
    pipeline_id=None,
    start_date=None,
    end_date=None,
) -> bool:
    """
    Run a first-time data fetch for a client using the parallel execution logic.

    This function leverages run_fetch_steps_parallel with first_time_fetch parameters.

    Args:
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI
        mongo_logger: Optional MongoDB logger
        pipeline_id: Optional pipeline ID for logging
        start_date: Start date for orders fetch (format: YYYY-MM-DD)
        end_date: End date for orders fetch (format: YYYY-MM-DD)

    Returns:
        bool: True if all steps succeeded, False otherwise
    """
    logger.info(f"Starting first-time data fetch for client DB '{client_db_name}'")

    # Create kwargs with first_time_fetch flag and date parameters
    kwargs = {"first_time_fetch": True}
    if start_date:
        kwargs["start_date"] = start_date
    if end_date:
        kwargs["end_date"] = end_date

    # Use the existing parallel execution logic
    return run_fetch_steps_parallel(
        client_db_name=client_db_name,
        mongo_uri=mongo_uri,
        mongo_logger=mongo_logger,
        pipeline_id=pipeline_id,
        **kwargs,
    )


def run_fetch_steps_parallel(
    client_db_name: str, mongo_uri: str, mongo_logger=None, pipeline_id=None, **kwargs
) -> bool:
    """
    Run fetch steps in parallel with dependency management using a thread-safe stateful approach.

    This function executes steps in parallel while respecting dependencies.
    Each step has a state (pending, pushed, finished) and dependencies are tracked dynamically.

    Args:
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI
        mongo_logger: Optional MongoDB logger
        pipeline_id: Optional pipeline ID for logging
        **kwargs: Additional parameters to pass to each step

    Returns:
        bool: True if all steps succeeded, False if any step failed
    """
    logger.info(f"Running fetch steps in parallel for client DB '{client_db_name}'")

    # Get all fetch steps from the combined list
    fetch_steps = get_steps_by_type("fetch")

    # Create a thread-safe state dictionary for all steps
    # States: 'pending', 'pushed', 'finished'
    step_states = {}
    step_results = {}
    step_lock = threading.Lock()

    # Initialize step states and dependencies
    with step_lock:
        for step in fetch_steps:
            # Get dependencies from PIPELINE_STEPS
            dependencies = []
            for s in PIPELINE_STEPS:
                if s["name"] == step:
                    dependencies = s["dependencies"]
                    break

            # Only include dependencies that are also fetch steps
            fetch_dependencies = [dep for dep in dependencies if dep in fetch_steps]

            # Initialize step state
            step_states[step] = {
                "state": "pending",
                "dependencies": fetch_dependencies,
                "result": None,
            }

    # Flag to signal pipeline abort
    abort_pipeline = threading.Event()

    # Function to process a single step
    def process_step(step_name):
        # Check if pipeline is already aborting
        if abort_pipeline.is_set():
            logger.info(f"Skipping step '{step_name}' as pipeline is aborting")
            return False

        try:
            result = run_step(
                step_name, client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs
            )

            with step_lock:
                # Update step state
                step_states[step_name]["state"] = "finished"
                step_states[step_name]["result"] = result
                step_results[step_name] = result

                # If step failed, signal abort
                if not result:
                    logger.error(
                        f"Step '{step_name}' failed for client DB '{client_db_name}', aborting pipeline"
                    )
                    abort_pipeline.set()
                    return False

            # Remove this step from dependencies of other steps
            for _other_step, state_info in step_states.items():
                if step_name in state_info["dependencies"]:
                    state_info["dependencies"].remove(step_name)

            logger.info(
                f"Step '{step_name}' completed successfully for client DB '{client_db_name}'"
            )
            return True

        except Exception as e:
            error_msg = f"Error in step '{step_name}' for client DB '{client_db_name}': {e}"
            logger.error(error_msg, exc_info=True)

            with step_lock:
                step_states[step_name]["state"] = "finished"
                step_states[step_name]["result"] = False
                step_results[step_name] = False

            # Signal abort on exception
            abort_pipeline.set()
            return False

    # Function to find steps that can be pushed to execution
    def get_pushable_steps():
        pushable = []
        if abort_pipeline.is_set():
            return pushable
        with step_lock:
            for step, state_info in step_states.items():
                if state_info["state"] == "pending" and len(state_info["dependencies"]) == 0:
                    pushable.append(step)
                    state_info["state"] = "pushed"
        return pushable

    # Use ThreadPoolExecutor for parallel execution
    try:
        with ThreadPoolExecutor(max_workers=MAX_CONCURRENT_FETCHES) as executor:
            # Start with steps that have no dependencies
            futures = {}

            # Initial push of steps without dependencies
            pushable_steps = get_pushable_steps()
            for step in pushable_steps:
                future = executor.submit(process_step, step)
                futures[future] = step

            # Process steps as they complete and push new ones when possible
            while futures:
                # Wait for any step to complete
                done, not_done = wait(futures.keys(), return_when=FIRST_COMPLETED)

                # Check if we need to abort
                if abort_pipeline.is_set():
                    logger.warning(
                        f"Aborting pipeline for client DB '{client_db_name}', canceling {len(not_done)} running tasks"
                    )
                    # Cancel all running futures
                    for future in not_done:
                        future.cancel()
                    break

                # Process completed steps
                for future in done:
                    step = futures.pop(future)
                    try:
                        future.result()
                        # No need to update state here as it's done in process_step

                        # If pipeline is aborting, don't schedule more steps
                        if abort_pipeline.is_set():
                            continue

                        # Find and push new steps that can now be executed
                        pushable_steps = get_pushable_steps()
                        for next_step in pushable_steps:
                            future = executor.submit(process_step, next_step)
                            futures[future] = next_step
                    except Exception as e:
                        logger.error(f"Error getting result for step '{step}': {e}", exc_info=True)
                        # Set abort flag if not already set
                        abort_pipeline.set()
    except Exception as e:
        logger.error(f"Critical error in parallel execution: {e}", exc_info=True)
        return False

    # Check if all steps succeeded
    all_succeeded = all(step_results.values())

    # Run update_saleorders_with_locations after all fetch steps
    if all_succeeded:
        logger.info(
            f"All fetch steps completed successfully, running update_saleorders_with_locations for client DB '{client_db_name}'"
        )
        update_success = run_step(
            "update_saleorders_with_locations",
            client_db_name,
            mongo_uri,
            mongo_logger,
            pipeline_id,
            **kwargs,
        )
        if not update_success:
            logger.error(
                f"Failed to update saleorders with locations for client DB '{client_db_name}'"
            )
            return False
    else:
        failed_steps = [step for step, result in step_results.items() if not result]
        logger.error(
            f"Not all fetch steps succeeded for client DB '{client_db_name}'. Failed steps: {', '.join(failed_steps)}"
        )
        return False

    return True


def run_report_steps_sequence(
    client_db_name: str, mongo_uri: str, mongo_logger=None, pipeline_id=None, **kwargs
) -> bool:
    """
    Run report generation steps in sequence.

    This function runs all report generation steps followed by final steps (class code update, Excel export).

    Args:
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI
        mongo_logger: Optional MongoDB logger
        pipeline_id: Optional pipeline ID for logging
        **kwargs: Additional parameters to pass to each step

    Returns:
        bool: True if all steps succeeded, False if any step failed
    """
    logger.info(f"Running report steps in sequence for client DB '{client_db_name}'")

    # Run report steps
    for step in REPORT_STEPS:
        if not run_step(step, client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs):
            logger.error(
                f"Report step '{step}' failed for client DB '{client_db_name}', stopping sequence"
            )
            return False

    # Run final steps
    for step in FINAL_STEPS:
        if not run_step(step, client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs):
            logger.error(
                f"Final step '{step}' failed for client DB '{client_db_name}', stopping sequence"
            )
            return False

    logger.info(
        f"All report and final steps completed successfully for client DB '{client_db_name}'"
    )
    return True


def run_pipeline_for_client(
    client_db_name: str,
    mongo_uri: str,
    steps: list[str] | None = None,
    run_fetches: bool = False,
    run_reports: bool = False,
    first_time_fetch: bool = False,
    start_date: str | None = None,
    end_date: str | None = None,
) -> bool:
    """
    Run a complete pipeline for a single client.

    This is the main entry point for running pipeline operations on a single client.
    It supports running specific steps, fetch steps in parallel, or report steps in sequence.

    Args:
        client_db_name: MongoDB database name for the client
        mongo_uri: MongoDB URI
        steps: Optional list of specific steps to run in sequence
        run_fetches: Whether to run fetch steps in parallel
        run_reports: Whether to run report steps in sequence
        start_date: Optional start date for data fetching (format: YYYY-MM-DD)
        end_date: Optional end date for data fetching (format: YYYY-MM-DD)

    Returns:
        bool: True if all operations succeeded, False if any operation failed
    """
    # Create MongoDB logger and start pipeline logging
    mongo_logger = get_mongo_logger(mongo_uri)
    pipeline_id = None
    start_time = None

    if mongo_logger:
        start_time = time.time()
        pipeline_id = mongo_logger.start_pipeline(steps or [], mongo_uri, client_db_name)

    # Create kwargs with date parameters if provided
    kwargs = create_date_kwargs(start_date, end_date)

    # Track pipeline success
    pipeline_success = False
    error_message = ""

    try:
        if steps:
            # Run specific steps in sequence
            logger.info(f"Running steps {', '.join(steps)} for client DB '{client_db_name}'")
            pipeline_success = run_steps_in_sequence(
                steps, client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs
            )
            if not pipeline_success:
                error_message = f"One or more steps failed: {', '.join(steps)}"

        elif first_time_fetch:
            # Run first-time fetch
            logger.info(f"Running first-time fetch for client DB '{client_db_name}'")
            pipeline_success = run_first_time_fetch(
                client_db_name, mongo_uri, mongo_logger, pipeline_id, start_date, end_date
            )

        elif run_fetches and run_reports:
            # Run full pipeline: fetches then reports
            logger.info(f"Running full pipeline for client DB '{client_db_name}'")

            # First run fetch steps in parallel
            fetch_success = run_fetch_steps_parallel(
                client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs
            )

            if not fetch_success:
                logger.error(
                    f"Fetch steps failed for client DB '{client_db_name}', skipping report steps"
                )
                pipeline_success = False
            else:
                # Then run report steps in sequence
                pipeline_success = run_report_steps_sequence(
                    client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs
                )

        elif run_fetches:
            # Run only fetch steps in parallel
            logger.info(f"Running fetch steps for client DB '{client_db_name}'")
            pipeline_success = run_fetch_steps_parallel(
                client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs
            )

        elif run_reports:
            # Run only report steps in sequence
            logger.info(f"Running report steps for client DB '{client_db_name}'")
            pipeline_success = run_report_steps_sequence(
                client_db_name, mongo_uri, mongo_logger, pipeline_id, **kwargs
            )

        else:
            logger.error(f"No operation specified for client DB '{client_db_name}'")
            pipeline_success = False
            error_message = "No operation specified (steps, fetches, reports, or first-time fetch)"

    except Exception as e:
        error_message = str(e)
        logger.error(
            f"Pipeline execution failed for client DB '{client_db_name}': {e}", exc_info=True
        )
        pipeline_success = False

    # End pipeline logging
    if mongo_logger and pipeline_id:
        mongo_logger.end_pipeline(
            pipeline_id, client_db_name, start_time, pipeline_success, error_message
        )

    return pipeline_success


def run_for_all_clients(
    mongo_uri: str, client_db_names: list[str], operation: Callable, operation_name: str, **kwargs
) -> bool:
    """
    Run an operation for all specified clients in parallel.

    Args:
        mongo_uri: MongoDB URI
        client_db_names: List of client database names
        operation: Function to run for each client
        operation_name: Name of the operation for logging
        **kwargs: Additional parameters to pass to the operation

    Returns:
        bool: True if all operations succeeded, False if any operation failed
    """
    logger.info(f"Running {operation_name} for {len(client_db_names)} active clients")

    try:
        with ThreadPoolExecutor(max_workers=MAX_CONCURRENT_CLIENTS) as executor:
            # Submit all client tasks
            futures = {
                executor.submit(operation, db_name, mongo_uri, **kwargs): db_name
                for db_name in client_db_names
            }
            all_success = True

            # Process results as they complete
            for future in as_completed(futures):
                db_name = futures[future]
                try:
                    result = future.result()
                    if not result:
                        all_success = False
                        logger.error(f"{operation_name} completed with errors for {db_name}")
                    else:
                        logger.info(f"{operation_name} completed successfully for {db_name}")
                except Exception as exc:
                    all_success = False
                    logger.error(f"{operation_name} failed for {db_name}: {exc}", exc_info=True)

            # Log final status
            if not all_success:
                logger.warning(
                    f"Some client {operation_name.lower()} operations failed. Check logs for details."
                )
            else:
                logger.info(
                    f"All client {operation_name.lower()} operations completed successfully."
                )

            return all_success

    except Exception as e:
        logger.error(
            f"Critical error in all-clients {operation_name.lower()} execution: {e}", exc_info=True
        )
        return False


def validate_date_format(date_str: str) -> bool:
    """
    Validate that a date string is in YYYY-MM-DD format.

    Args:
        date_str: Date string to validate

    Returns:
        bool: True if valid, False otherwise
    """
    if not date_str:
        return True

    try:
        datetime.strptime(date_str, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def main():
    """Main entry point for the ETL pipeline runner."""
    parser = argparse.ArgumentParser(description="ETL Pipeline Runner")

    # Client selection options
    client_group = parser.add_mutually_exclusive_group()
    client_group.add_argument("--client", help="Client database name")
    client_group.add_argument(
        "--all-clients", action="store_true", help="Run for all active clients"
    )

    # Operation options
    operation_group = parser.add_mutually_exclusive_group()
    operation_group.add_argument("--step", help="Single step to run")
    operation_group.add_argument("--steps", help="Comma-separated list of steps to run in sequence")
    operation_group.add_argument(
        "--fetches", action="store_true", help="Run fetch steps in parallel"
    )
    operation_group.add_argument(
        "--reports", action="store_true", help="Run report steps in sequence"
    )
    operation_group.add_argument(
        "--full", action="store_true", help="Run full pipeline (fetches then reports)"
    )
    operation_group.add_argument(
        "--first-time-fetch",
        action="store_true",
        help="Run first-time data fetch (locations, inventory, orders, etc.)",
    )

    # Date range options
    parser.add_argument("--start-date", help="Start date for data fetching (YYYY-MM-DD)")
    parser.add_argument("--end-date", help="End date for data fetching (YYYY-MM-DD)")

    # MongoDB connection
    parser.add_argument("--mongo-uri", default=DEFAULT_MONGO_URI, help="MongoDB URI")

    # Parse arguments
    args = parser.parse_args()

    # Validate date formats if provided
    if args.start_date and not validate_date_format(args.start_date):
        logger.error(f"Invalid start date format: {args.start_date}. Use YYYY-MM-DD.")
        sys.exit(1)

    if args.end_date and not validate_date_format(args.end_date):
        logger.error(f"Invalid end date format: {args.end_date}. Use YYYY-MM-DD.")
        sys.exit(1)

    # Get client DB names
    client_db_names = []
    if args.client:
        client_db_names = [args.client]
    elif args.all_clients:
        client_db_names = get_active_client_db_names(args.mongo_uri)
        if not client_db_names:
            logger.error("No active clients found")
            sys.exit(1)
    else:
        logger.error("No client specified. Use --client or --all-clients.")
        sys.exit(1)

    # Determine operation to run
    steps = None
    run_fetches = False
    run_reports = False
    first_time_fetch = False

    if args.step:
        steps = [args.step]
    elif args.steps:
        steps = [s.strip() for s in args.steps.split(",")]
    elif args.fetches:
        run_fetches = True
    elif args.reports:
        run_reports = True
    elif args.full:
        run_fetches = True
        run_reports = True
    elif args.first_time_fetch:
        first_time_fetch = True
    else:
        logger.error(
            "No operation specified. Use --step, --steps, --fetches, --reports, --full, or --first-time-fetch."
        )
        sys.exit(1)

    # Run for single client or all clients
    success = False
    if len(client_db_names) == 1:
        # Run for single client
        client_db_name = client_db_names[0]
        success = run_pipeline_for_client(
            client_db_name,
            args.mongo_uri,
            steps=steps,
            run_fetches=run_fetches,
            run_reports=run_reports,
            first_time_fetch=first_time_fetch,
            start_date=args.start_date,
            end_date=args.end_date,
        )
    else:
        # Run for all clients in parallel
        if steps:
            # Custom steps for all clients
            operation_name = f"Steps: {', '.join(steps)}"
            success = run_for_all_clients(
                args.mongo_uri,
                client_db_names,
                lambda db_name, mongo_uri: run_pipeline_for_client(
                    db_name,
                    mongo_uri,
                    steps=steps,
                    start_date=args.start_date,
                    end_date=args.end_date,
                ),
                operation_name,
            )
        elif first_time_fetch:
            # First-time fetch for all clients
            success = run_for_all_clients(
                args.mongo_uri,
                client_db_names,
                lambda db_name, mongo_uri: run_pipeline_for_client(
                    db_name,
                    mongo_uri,
                    first_time_fetch=True,
                    start_date=args.start_date,
                    end_date=args.end_date,
                ),
                "First-time fetch",
            )
        elif run_fetches and run_reports:
            # Full pipeline for all clients
            success = run_for_all_clients(
                args.mongo_uri,
                client_db_names,
                lambda db_name, mongo_uri: run_pipeline_for_client(
                    db_name,
                    mongo_uri,
                    run_fetches=True,
                    run_reports=True,
                    start_date=args.start_date,
                    end_date=args.end_date,
                ),
                "Full pipeline",
            )
        elif run_fetches:
            # Fetch steps for all clients
            success = run_for_all_clients(
                args.mongo_uri,
                client_db_names,
                lambda db_name, mongo_uri: run_pipeline_for_client(
                    db_name,
                    mongo_uri,
                    run_fetches=True,
                    start_date=args.start_date,
                    end_date=args.end_date,
                ),
                "Fetch steps",
            )
        elif run_reports:
            # Report steps for all clients
            success = run_for_all_clients(
                args.mongo_uri,
                client_db_names,
                lambda db_name, mongo_uri: run_pipeline_for_client(
                    db_name,
                    mongo_uri,
                    run_reports=True,
                    start_date=args.start_date,
                    end_date=args.end_date,
                ),
                "Report steps",
            )

    # Exit with appropriate status code
    if not success:
        logger.error("Pipeline execution completed with errors (FAILURE)")
        sys.exit(1)
    else:
        logger.info("Pipeline execution completed successfully (SUCCESS)")


if __name__ == "__main__":
    main()
