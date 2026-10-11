"""
Row-level validators for the 8 GTFS Static tables, driven by schemas.py.

Three checks, run per file: primary key uniqueness, required-column
non-null, and foreign key resolution. Each returns a ValidationReport
instead of raising on the first problem, so one run surfaces every
issue in a file instead of stopping at row 1.

trips.service_id (references calendar.txt OR calendar_dates.txt) isn't
representable as a single foreign key, so it gets its own function
instead of going through validate_foreign_key.
"""
from dataclasses import dataclass, field

import pandas as pd

from gtfs_static.schemas import FILE_SCHEMAS


@dataclass
class ValidationReport:
    file: str
    check: str
    errors: list[str] = field(default_factory=list)
    skipped: str | None = None  # reason this check didn't run, if any

    @property
    def ok(self) -> bool:
        return not self.errors


def validate_required_columns(df: pd.DataFrame, file: str) -> ValidationReport:
    """Every value in a flatly-required column must be non-null."""
    report = ValidationReport(file=file, check="required_columns")
    for col in FILE_SCHEMAS[file]["required_columns"]:
        if col not in df.columns:
            # Unlike an optional FK, this one is a real bug: schemas.py only
            # lists columns GTFS marks flatly Required, so this file should
            # always have it.
            report.errors.append(f"{col}: required column is entirely missing from this file")
            continue
        nulls = df[col].isna().sum()
        if nulls:
            report.errors.append(f"{col}: {nulls} null value(s) in a required column")
    return report


def validate_unique_key(df: pd.DataFrame, file: str) -> ValidationReport:
    """No two rows may share the same primary key."""
    report = ValidationReport(file=file, check="unique_key")
    key_cols = FILE_SCHEMAS[file]["primary_key"]

    missing = [c for c in key_cols if c not in df.columns]
    if missing:
        # Legitimate case, not a bug: e.g. agency_id is only Conditionally
        # Required (required with >1 agency), so a single-agency feed can
        # omit it entirely. Nothing to check uniqueness on — mark skipped,
        # not failed, so it doesn't read the same as a real duplicate-key bug.
        report.skipped = f"primary key column(s) {missing} not present in this file"
        return report

    dupes = df[df.duplicated(subset=key_cols, keep=False)]
    if not dupes.empty:
        n_groups = dupes.drop_duplicates(subset=key_cols).shape[0]
        report.errors.append(
            f"{len(dupes)} rows share a primary key with another row "
            f"({n_groups} distinct duplicated key value(s) on {key_cols})"
        )
    return report


def validate_foreign_key(
    child_df: pd.DataFrame,
    column: str,
    parent_df: pd.DataFrame,
    parent_file: str,
    parent_column: str,
    nullable: bool,
    file: str,
) -> ValidationReport:
    """Every non-null value in `column` must exist in parent_df[parent_column]."""
    report = ValidationReport(file=file, check=f"foreign_key:{column}")

    if column not in child_df.columns:
        # Optional FK columns (e.g. stops.parent_station) can be entirely
        # absent from a real feed, not just null within an existing column.
        report.skipped = f"{column} not present in this file"
        return report

    if parent_column not in parent_df.columns:
        # e.g. routes.agency_id -> agency.agency_id, but a single-agency feed
        # can legally omit agency_id entirely. Can't check a reference against
        # a column that doesn't exist — skip, don't crash or silently pass.
        report.skipped = f"{parent_file}.{parent_column} not present — cannot check {column} against it"
        return report

    if not nullable:
        nulls = child_df[column].isna().sum()
        if nulls:
            report.errors.append(f"{column}: {nulls} null value(s) in a non-nullable foreign key")

    non_null = child_df[column].dropna()
    orphans = ~non_null.isin(parent_df[parent_column])
    if orphans.any():
        report.errors.append(f"{column}: {orphans.sum()} value(s) have no match in {parent_file}.{parent_column}")
    return report


def validate_trip_service_id(trips: pd.DataFrame, calendar: pd.DataFrame, calendar_dates: pd.DataFrame) -> ValidationReport:
    """trips.service_id must exist in calendar.txt OR calendar_dates.txt — not a plain single-file FK."""
    report = ValidationReport(file="trips.txt", check="foreign_key:service_id")
    valid_ids = set(calendar["service_id"]) | set(calendar_dates["service_id"])
    orphans = ~trips["service_id"].isin(valid_ids)
    if orphans.any():
        report.errors.append(
            f"service_id: {orphans.sum()} value(s) not found in calendar.txt or calendar_dates.txt"
        )
    return report


def validate_file(file: str, tables: dict[str, pd.DataFrame]) -> list[ValidationReport]:
    """Run every applicable check for one file against the full set of loaded tables."""
    df = tables[file]
    reports = [
        validate_required_columns(df, file),
        validate_unique_key(df, file),
    ]
    for fk in FILE_SCHEMAS[file]["foreign_keys"]:
        parent_file, parent_column = fk["references"]
        reports.append(
            validate_foreign_key(
                df, fk["column"], tables[parent_file], parent_file, parent_column, fk["nullable"], file,
            )
        )
    return reports


def validate_all(tables: dict[str, pd.DataFrame]) -> list[ValidationReport]:
    """Run every check for every file, plus the trips.service_id dual-target FK."""
    reports = []
    for file in FILE_SCHEMAS:
        reports.extend(validate_file(file, tables))
    reports.append(validate_trip_service_id(tables["trips.txt"], tables["calendar.txt"], tables["calendar_dates.txt"]))
    return reports
