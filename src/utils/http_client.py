import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.utils.logger import get_logger
from src.utils.settings import API_MAX_RETRIES, API_TIMEOUT

logger = get_logger(__name__)


def create_session() -> requests.Session:
    """Create an HTTP session with retry configuration."""

    retry_strategy = Retry(
        total=API_MAX_RETRIES,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )

    adapter = HTTPAdapter(
        max_retries=retry_strategy,
    )

    session = requests.Session()

    session.mount("https://", adapter)

    return session


def get_json(url: str) -> list[dict]:
    """Execute an HTTP GET and return JSON data."""

    logger.info("Starting HTTP request")

    with create_session() as session:
        response = session.get(
            url,
            timeout=API_TIMEOUT,
        )

        response.raise_for_status()

        data = response.json()

    logger.info("HTTP request completed successfully")

    return data
