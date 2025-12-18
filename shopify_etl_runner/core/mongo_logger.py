import time
from datetime import datetime

import pytz
from pymongo.database import Database

from .logger import get_logger

logger = get_logger(__name__)


class MongoPipelineLogger:
    """
    MongoDB logger for tracking pipeline execution (stateless per pipeline run).
    Logs to a 'pipeline_logs' collection in the AdminDB database.
    All methods require explicit pipeline_id and client_db_name to avoid accidental cross-pipeline logging.
    """

    def __init__(self, admin_db: Database):
        self.admin_db = admin_db
        self.pipeline_logs_collection = "pipeline_logs"

    def start_pipeline(self, steps: list, mongo_uri: str, client_db_name: str) -> str:
        """Start logging a pipeline execution. Returns pipeline_id."""
        import uuid

        start_time = time.time()
        pipeline_id = f"pipeline_{int(start_time * 1000)}_{uuid.uuid4().hex[:8]}"
        eastern_tz = pytz.timezone("US/Eastern")
        eastern_now = datetime.now(eastern_tz)
        pipeline_doc = {
            "pipeline_id": pipeline_id,
            "client_db_name": client_db_name,
            "mongo_uri": mongo_uri,
            "steps": steps,
            "started_at": eastern_now,
            "status": "running",
            "step_logs": [],
        }
        try:
            self.admin_db[self.pipeline_logs_collection].insert_one(pipeline_doc)
            logger.info(f"Started pipeline logging: {pipeline_id}")
        except Exception as e:
            logger.error(f"Failed to log pipeline start: {e}")
        return pipeline_id

    def log_step_start(self, step: str, pipeline_id: str, client_db_name: str) -> tuple[float, str]:
        """Log the start of a pipeline step. Returns (step_start_time, step_log_id)."""
        import uuid

        step_start_time = time.time()
        step_log_id = str(uuid.uuid4())
        eastern_tz = pytz.timezone("US/Eastern")
        eastern_now = datetime.now(eastern_tz)
        step_log = {
            "step": step,
            "step_log_id": step_log_id,
            "started_at": eastern_now,
            "status": "running",
        }
        try:
            # Defensive: ensure pipeline exists and client_db_name matches
            pipeline = self.admin_db[self.pipeline_logs_collection].find_one(
                {"pipeline_id": pipeline_id}
            )
            if not pipeline or pipeline.get("client_db_name") != client_db_name:
                raise Exception(
                    f"Pipeline/client mismatch for log_step_start: {pipeline_id}, {client_db_name}"
                )
            self.admin_db[self.pipeline_logs_collection].update_one(
                {"pipeline_id": pipeline_id}, {"$push": {"step_logs": step_log}}
            )
        except Exception as e:
            logger.error(f"Failed to log step start: {e}")
        return step_start_time, step_log_id

    def log_step_end(
        self,
        step: str,
        step_start_time: float,
        step_log_id: str,
        pipeline_id: str,
        client_db_name: str,
        success: bool,
        error_message: str | None = None,
    ):
        """Log the end of a pipeline step using step_log_id for unambiguous update."""
        step_end_time = time.time()
        duration_ms = int((step_end_time - step_start_time) * 1000)
        eastern_tz = pytz.timezone("US/Eastern")
        eastern_now = datetime.now(eastern_tz)
        step_update = {
            "ended_at": eastern_now,
            "duration_ms": duration_ms,
            "status": "success" if success else "failed",
            "error_message": error_message,
        }
        try:
            pipeline = self.admin_db[self.pipeline_logs_collection].find_one(
                {"pipeline_id": pipeline_id}
            )
            if not pipeline or pipeline.get("client_db_name") != client_db_name:
                raise Exception(
                    f"Pipeline/client mismatch for log_step_end: {pipeline_id}, {client_db_name}"
                )
            self.admin_db[self.pipeline_logs_collection].update_one(
                {"pipeline_id": pipeline_id, "step_logs.step_log_id": step_log_id},
                {
                    "$set": {
                        "step_logs.$.ended_at": step_update["ended_at"],
                        "step_logs.$.duration_ms": step_update["duration_ms"],
                        "step_logs.$.status": step_update["status"],
                        "step_logs.$.error_message": step_update["error_message"],
                    }
                },
            )
        except Exception as e:
            logger.error(f"Failed to log step end: {e}")

    def verify_all_steps_completed(self, pipeline_id: str, client_db_name: str) -> bool:
        """Verify that all steps in the pipeline are completed (not in 'running' state).

        Args:
            pipeline_id: The pipeline ID to check
            client_db_name: The client database name for verification

        Returns:
            bool: True if all steps are completed, False if any step is still running
        """
        try:
            pipeline = self.admin_db[self.pipeline_logs_collection].find_one(
                {"pipeline_id": pipeline_id}
            )
            if not pipeline or pipeline.get("client_db_name") != client_db_name:
                logger.error(
                    f"Pipeline/client mismatch for verify_all_steps_completed: {pipeline_id}, {client_db_name}"
                )
                return False

            # Check if any steps are still in 'running' state
            running_steps = [
                step for step in pipeline.get("step_logs", []) if step.get("status") == "running"
            ]
            if running_steps:
                step_names = [step.get("step") for step in running_steps]
                logger.warning(
                    f"Found {len(running_steps)} steps still in 'running' state for pipeline {pipeline_id}: {', '.join(step_names)}"
                )
                return False

            return True
        except Exception as e:
            logger.error(f"Error verifying step completion: {e}")
            return False

    def end_pipeline(
        self,
        pipeline_id: str,
        client_db_name: str,
        start_time: float,
        success: bool,
        error_message: str | None = None,
    ):
        """End pipeline logging. Also marks any running steps as failed."""
        if not start_time:
            return
        end_time = time.time()
        total_duration_ms = int((end_time - start_time) * 1000)
        eastern_tz = pytz.timezone("US/Eastern")
        eastern_now = datetime.now(eastern_tz)

        # First verify all steps are completed
        all_steps_completed = self.verify_all_steps_completed(pipeline_id, client_db_name)
        if not all_steps_completed:
            logger.warning(
                f"Pipeline {pipeline_id} has steps still in 'running' state when ending pipeline"
            )
            # Force mark any running steps as failed with clear error message
            try:
                self.admin_db[self.pipeline_logs_collection].update_many(
                    {"pipeline_id": pipeline_id, "step_logs.status": "running"},
                    {
                        "$set": {
                            "step_logs.$[elem].status": "failed",
                            "step_logs.$[elem].error_message": "Step did not complete properly (pipeline ended)",
                            "step_logs.$[elem].ended_at": eastern_now,
                        }
                    },
                    array_filters=[{"elem.status": "running"}],
                )
                # If the pipeline was marked as success but we had to mark steps as failed, override success
                if success:
                    success = False
                    if not error_message:
                        error_message = (
                            "Pipeline marked as failed because some steps did not complete properly"
                        )
            except Exception as e:
                logger.error(f"Failed to mark running steps as failed: {e}")

        pipeline_update = {
            "ended_at": eastern_now,
            "total_duration_ms": total_duration_ms,
            "status": "success" if success else "failed",
            "error_message": error_message,
        }

        try:
            pipeline = self.admin_db[self.pipeline_logs_collection].find_one(
                {"pipeline_id": pipeline_id}
            )
            if not pipeline or pipeline.get("client_db_name") != client_db_name:
                raise Exception(
                    f"Pipeline/client mismatch for end_pipeline: {pipeline_id}, {client_db_name}"
                )
            self.admin_db[self.pipeline_logs_collection].update_one(
                {"pipeline_id": pipeline_id}, {"$set": pipeline_update}
            )
            logger.info(
                f"Completed pipeline logging: {pipeline_id} ({'success' if success else 'failed'})"
            )
        except Exception as e:
            logger.error(f"Failed to log pipeline end: {e}")


def get_mongo_logger(mongo_uri: str) -> MongoPipelineLogger | None:
    """Get a stateless MongoDB pipeline logger instance that logs to AdminDB. All logging methods require explicit pipeline_id and client_db_name."""
    from .mongo_client import get_mongo_client

    client = get_mongo_client(mongo_uri)
    if client is None:
        logger.error("Failed to connect to MongoDB for AdminDB logging")
        return None
    admin_db = client["AdminDB"]
    return MongoPipelineLogger(admin_db)
