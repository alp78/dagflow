"""The paths of a registry row, as the run status passes them on."""

from __future__ import annotations

from dagflow_api.repository import _artifact_metadata_from_row


def test_a_row_of_the_parquet_bundle_has_no_baseline_path() -> None:
    row = {
        "bundle_dir": "/exports/run",
        "baseline_file_path": None,
        "reviewed_file_path": "/exports/run/holdings_enriched.parquet",
        "audit_file_path": "/exports/run/workflow_events.parquet",
        "manifest_file_path": "/exports/run/manifest.json",
    }

    assert _artifact_metadata_from_row(row) == {
        "reviewed_file_path": "/exports/run/holdings_enriched.parquet",
        "audit_file_path": "/exports/run/workflow_events.parquet",
        "manifest_file_path": "/exports/run/manifest.json",
    }


def test_a_row_of_the_three_file_bundle_keeps_its_baseline_path() -> None:
    row = {
        "baseline_file_path": "/exports/baseline.csv",
        "reviewed_file_path": "/exports/reviewed.csv",
        "audit_file_path": "/exports/audit_events.parquet",
        "manifest_file_path": "/exports/manifest.json",
    }

    assert _artifact_metadata_from_row(row)["baseline_file_path"] == "/exports/baseline.csv"
