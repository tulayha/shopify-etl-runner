import logging
import os


def get_logger(
    name: str = "app", log_dir: str | None = None, level: int = logging.INFO
) -> logging.Logger:
    """
    Returns a logger with both file and console handlers.
    - name: logger name (usually __name__)
    - log_dir: directory for log files (default: ./logs)
    - level: logging level (default: INFO)
    """
    logger = logging.getLogger(name)
    logger.setLevel(level)

    # Avoid adding handlers multiple times
    if logger.hasHandlers():
        return logger

    # Default log directory
    if log_dir is None:
        log_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../logs")
    os.makedirs(log_dir, exist_ok=True)
    log_file = os.path.join(log_dir, f"{name}.log")

    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")

    import sys

    # Handler for stdout (INFO and below)
    stdout_handler = logging.StreamHandler(sys.stdout)
    stdout_handler.setLevel(logging.DEBUG)  # Or INFO if you want to exclude DEBUG
    stdout_handler.addFilter(lambda record: record.levelno < logging.ERROR)
    stdout_handler.setFormatter(formatter)
    logger.addHandler(stdout_handler)

    # Handler for stderr (ERROR and above)
    stderr_handler = logging.StreamHandler(sys.stderr)
    stderr_handler.setLevel(logging.ERROR)
    stderr_handler.setFormatter(formatter)
    logger.addHandler(stderr_handler)

    # File handler (all levels)
    file_handler = logging.FileHandler(log_file)
    file_handler.setLevel(level)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger
