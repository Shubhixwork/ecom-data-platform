import csv
import io
import json
import logging
from typing import Iterable

import yaml

logger = logging.getLogger("contracts-validator")


class SchemaDriftError(RuntimeError):
    """Raised when a breaking schema change violates a YAML data contract."""


class MissingMarkerError(RuntimeError):
    """Raised when a required _SUCCESS marker is absent."""


def load_contract(contract_path: str) -> dict:
    with open(contract_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def validate_csv_header(
    source_name: str,
    actual_columns: Iterable[str],
    contract: dict,
) -> dict:
    """Allows additive columns when contract permits; blocks missing/renamed required columns."""
    actual = [c.strip() for c in actual_columns]
    expected = [col["name"] for col in contract["schema"]]
    missing = [c for c in expected if c not in actual]
    extra = [c for c in actual if c not in expected]

    if missing:
        msg = (
            f"BREAKING_SCHEMA_DRIFT source={source_name} "
            f"missing_columns={missing} unexpected_columns={extra}"
        )
        logger.error(json.dumps({"alert": "BREAKING_SCHEMA_DRIFT", "source": source_name, "missing_columns": missing, "extra_columns": extra}))
        raise SchemaDriftError(msg)

    if extra and not contract.get("allow_additive_columns", True):
        msg = f"BREAKING_SCHEMA_DRIFT source={source_name} disallowed_extra_columns={extra}"
        raise SchemaDriftError(msg)

    if extra:
        logger.info(json.dumps({"event": "ADDITIVE_SCHEMA_DRIFT", "source": source_name, "added_columns": extra}))

    return {"source": source_name, "missing": missing, "added": extra}


def parse_csv_header_from_text(csv_text: str) -> list[str]:
    first_line = csv_text.splitlines()[0] if csv_text else ""
    return next(csv.reader(io.StringIO(first_line)), [])
