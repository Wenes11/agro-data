from src.utils.http_client import get_json
from src.utils.logger import get_logger
from src.utils.settings import IBGE_BASE_URL
from src.utils.storage import save_raw_data
from src.utils.validation import validate_ibge_data

logger = get_logger(__name__)

ENDPOINT = (
    "/t/5457/n3/52/v/8331,216,214,112,215/p/2020,2021,2022,2023,2024/c782/40122,40124"
)

URL = f"{IBGE_BASE_URL}{ENDPOINT}"


def fetch_data() -> list[dict]:
    """Fetch agricultural data from IBGE SIDRA."""

    logger.info("Starting IBGE data extraction")

    data = get_json(URL)

    logger.info(
        "Total records received: %s",
        len(data),
    )

    return data


def run_pipeline() -> None:
    """Execute the IBGE ingestion pipeline."""

    data = fetch_data()

    validate_ibge_data(data)

    logger.info("Schema validation completed")

    save_raw_data(
        data=data,
        source="ibge",
        dataset="agricultural_production",
        source_url=URL,
    )

    logger.info("IBGE ingestion completed")


if __name__ == "__main__":
    try:
        run_pipeline()

    except Exception:
        logger.exception("IBGE ingestion failed")
        raise
