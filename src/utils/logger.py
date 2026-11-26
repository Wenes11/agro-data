import logging

from src.utils.settings import LOG_LEVEL


def get_logger(name: str) -> logging.Logger:
    """Configure and return an application logger."""

    logging.basicConfig(
        level=LOG_LEVEL,
        format=("%(asctime)s | %(levelname)s | %(name)s | %(message)s"),
    )

    return logging.getLogger(name)
