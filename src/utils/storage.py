import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from src.utils.logger import get_logger
from src.utils.settings import RAW_DATA_PATH

logger = get_logger(__name__)


def write_atomic(path: Path, content: bytes) -> None:
    """Write a file using an atomic replacement."""

    temporary_path = path.with_suffix(".tmp")

    temporary_path.write_bytes(content)

    temporary_path.replace(path)


def save_raw_data(
    data: list[dict],
    source: str,
    dataset: str,
    source_url: str,
) -> Path:
    """Persist raw data and ingestion metadata."""

    ingestion_time = datetime.now(UTC)

    ingestion_date = ingestion_time.date().isoformat()

    run_id = str(uuid4())

    output_path = (
        RAW_DATA_PATH
        / source
        / dataset
        / f"ingestion_date={ingestion_date}"
        / f"run_id={run_id}"
    )

    output_path.mkdir(
        parents=True,
        exist_ok=False,
    )

    payload = json.dumps(
        data,
        ensure_ascii=False,
        indent=2,
    ).encode("utf-8")

    checksum = hashlib.sha256(payload).hexdigest()

    metadata = {
        "run_id": run_id,
        "source": source,
        "dataset": dataset,
        "source_url": source_url,
        "ingested_at": ingestion_time.isoformat(),
        "ingestion_date": ingestion_date,
        "total_records": len(data),
        "data_records": len(data) - 1,
        "checksum_sha256": checksum,
        "file_size_bytes": len(payload),
        "file_format": "json",
        "status": "success",
    }

    data_file = output_path / "data.json"

    metadata_file = output_path / "metadata.json"

    write_atomic(data_file, payload)

    write_atomic(
        metadata_file,
        json.dumps(
            metadata,
            ensure_ascii=False,
            indent=2,
        ).encode("utf-8"),
    )

    logger.info(
        "Raw data saved | run_id=%s | records=%s",
        run_id,
        len(data),
    )

    return output_path
