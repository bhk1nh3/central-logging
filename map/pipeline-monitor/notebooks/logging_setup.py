import logging_setup

def setup_logging(name: str = None, level: int = logging.INFO) -> logging.Logger:
    """
    Sets up a generic logger that prints only script logs to the console (no Spark or system logs).

    Args:
        name (str): Name of the logger (defaults to the caller module if None).
        level (int): Logging level. Default is logging.INFO.

    Returns:
        logging.Logger: Configured logger instance.
    """
    logger = logging.getLogger(name or __name__)
    logger.setLevel(level)
    logger.propagate = False  # Prevent propagation to root logger

    # Avoid duplicate handlers on multiple runs
    if logger.hasHandlers():
        logger.handlers.clear()

    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(level)
    console_handler.setFormatter(
        logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    )
    logger.addHandler(console_handler)

    return logger
