EXPECTED_IBGE_FIELDS = {
    "NC",
    "NN",
    "MC",
    "MN",
    "V",
    "D1C",
    "D1N",
    "D2C",
    "D2N",
    "D3C",
    "D3N",
    "D4C",
    "D4N",
}


def validate_ibge_data(data: list[dict]) -> None:
    """Validate the structure of IBGE SIDRA data."""

    if not isinstance(data, list):
        raise ValueError("Expected a list of records")

    if len(data) < 2:
        raise ValueError("IBGE response contains no data")

    for index, record in enumerate(data):
        if not isinstance(record, dict):
            raise ValueError(f"Invalid record at position {index}")

        missing_fields = EXPECTED_IBGE_FIELDS - record.keys()

        if missing_fields:
            raise ValueError(
                f"Missing fields at record {index}: {sorted(missing_fields)}"
            )
