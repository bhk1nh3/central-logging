import logging
from typing import Optional

import yaml
from logstash_async.handler import AsynchronousLogstashHandler
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

try:
    with open("values.yaml", "r") as file:
        config = yaml.safe_load(file)
    LOGGER_NAME = config["logging"]["logger_name"]
except Exception:
    LOGGER_NAME = "IDC-UNIT-RtP2"


class LoggingConfig(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="logging_")

    filename: str = Field(
        default="idc-app.log",
        description="Logs are written to this file. If not specified, logging goes to console.",
    )
    level: str = "INFO"
    format: str = "%(asctime)s - %(levelname)s - [%(name)s] - %(message)s"
    logstash_host: Optional[str] = Field(
        default="si0vmc3048.de.bosch.com",
        description="Host where logstash is listening",
    )
    logstash_port: Optional[int] = Field(
        default=5071, description="Port where logstash is listening"
    )


def setup_logger(config_elk: LoggingConfig):
    LOGGER = logging.getLogger(LOGGER_NAME)
    LOGGER.setLevel(getattr(logging, config_elk.level))
    LOGGER.handlers.clear()

    if config_elk.filename:
        file_handler = logging.FileHandler(config_elk.filename)
        file_handler.setFormatter(logging.Formatter(config_elk.format))
        LOGGER.addHandler(file_handler)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(logging.Formatter(config_elk.format))
    LOGGER.addHandler(console_handler)

    if config_elk.logstash_host and config_elk.logstash_port:
        logstash_handler = AsynchronousLogstashHandler(
            config_elk.logstash_host, config_elk.logstash_port, database_path=None
        )
        LOGGER.addHandler(logstash_handler)
    return LOGGER


logger = setup_logger(LoggingConfig())
