"""
Parsers for the 8 GTFS Static files in data/gtfs-schedule-static/.

Every column is read as string first (dtype=str), never left to pandas'
automatic type inference. GTFS IDs (stop_id, trip_id, shape_id, ...) are
typed as strings in the spec even when they look numeric — inferring
int64 on a column like stop_id silently strips leading zeros ("0042" ->
"42"), which then breaks every foreign-key match downstream.
"""
from pathlib import Path

import pandas as pd

from gtfs_static.schemas import FILE_SCHEMAS

DATA_DIR = Path("data/gtfs-schedule-static")


def load_raw(file: str, data_dir: Path = DATA_DIR) -> pd.DataFrame:
    """Read a GTFS Static file with no type inference and no interpretation.

    - dtype=str: every column stays a string, IDs included.
    - encoding="utf-8-sig": GTFS requires UTF-8; this also silently strips
      a leading byte-order-mark if the exporter added one, instead of
      leaving it glued to the first header's name.
    - keep_default_na=False, na_values=[""]: only a genuinely empty field
      counts as missing. Pandas' default NA list (which includes things
      like "NA", "NULL", "n/a") would otherwise misinterpret a real GTFS
      value that happens to match one of those strings.
    """
    path = data_dir / file
    if not path.exists():
        raise FileNotFoundError(f"{file} not found at {path}")
    return pd.read_csv(
        path,
        dtype=str,
        keep_default_na=False,
        na_values=[""],
        encoding="utf-8-sig",
    )


def load(file: str, data_dir: Path = DATA_DIR) -> pd.DataFrame:
    """Load a GTFS Static file and check it has the columns schemas.py requires.

    This is a structural check only (are the required columns present) —
    row-level validation (uniqueness, foreign keys, conditional presence)
    is validators.py's job, not this function's.
    """
    if file not in FILE_SCHEMAS:
        raise KeyError(f"{file} is not in FILE_SCHEMAS — nothing to load against")

    df = load_raw(file, data_dir)

    required = FILE_SCHEMAS[file]["required_columns"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"{file}: missing required columns {missing}")

    return df


def load_all(data_dir: Path = DATA_DIR) -> dict[str, pd.DataFrame]:
    """Load every file in FILE_SCHEMAS. Returns {filename: DataFrame}."""
    return {file: load(file, data_dir) for file in FILE_SCHEMAS}
