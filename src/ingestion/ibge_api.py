from src.utils.http_client import get_json
from src.utils.logger import get_logger
from src.utils.settings import IBGE_BASE_URL

logger = get_logger(__name__)

ENDPOINT = (
    "/t/5457/n3/52/v/8331,216,214,112,215/p/2020,2021,2022,2023,2024/c782/40122,40124"
)


def fetch_data() -> list[dict]:
    """Fetch agricultural data from IBGE SIDRA."""

    logger.info("Starting IBGE data extraction")

    url = f"{IBGE_BASE_URL}{ENDPOINT}"

    data = get_json(url)

    logger.info("Total records received: %s", len(data))

    return data


if __name__ == "__main__":
    try:
        data = fetch_data()

        logger.info("IBGE extraction completed")

    except Exception:
        logger.exception("IBGE extraction failed")
        raise
