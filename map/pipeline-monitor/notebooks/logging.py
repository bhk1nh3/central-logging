
import logging
import os
from logging.handlers import RotatingFileHandler

# Directory to store log files
LOG_DIR = 'log'
if not os.path.exists(LOG_DIR):
    os.makedirs(LOG_DIR)


def get_log_filename() -> str:
    """
    Return the path to the fixed log filename.
    @return: Path to the log file.
    """
    return os.path.join(LOG_DIR, 'app_logs.log')


def setup_logging() -> logging.Logger:
    """
    Set up logging configuration with size-based rotation and return the logger.
    Configures:
        - RotatingFileHandler: For size-based log rotation.
        - StreamHandler: For console output.

    @return: Logging.Logger - Configured logger instance.
    """

    logger = logging.getLogger()
    logger.setLevel(logging.DEBUG)

    if logger.hasHandlers():
        logger.handlers.clear()

    handler = RotatingFileHandler(
        get_log_filename(),
        maxBytes=5 * 1024 * 1024,  # 5 MB file size limit
        backupCount=3,  # Keep the last 3 log files
        encoding='utf-8'
    )
    handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
    logger.addHandler(handler)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
    logger.addHandler(console_handler)

    return logger
