"""Characterization tests for issue status constants and lifecycle semantics."""

from __future__ import annotations

from dagflow_api.issue_status import (
    ACTIVE_STATUSES,
    ALL_STATUSES,
    CORRECTED,
    ORIGINAL,
    PENDING_CORRECTION,
    RESOLVED_STATUSES,
    SUPERSEDED,
)


def test_pending_correction_is_the_only_active_status():
    assert ACTIVE_STATUSES == frozenset({PENDING_CORRECTION})


def test_corrected_is_resolved_not_active():
    assert CORRECTED in RESOLVED_STATUSES
    assert CORRECTED not in ACTIVE_STATUSES


def test_superseded_is_resolved_not_active():
    assert SUPERSEDED in RESOLVED_STATUSES
    assert SUPERSEDED not in ACTIVE_STATUSES


def test_original_is_in_all_but_neither_active_nor_resolved():
    assert ORIGINAL in ALL_STATUSES
    assert ORIGINAL not in ACTIVE_STATUSES
    assert ORIGINAL not in RESOLVED_STATUSES


def test_all_statuses_is_union_of_sets_plus_original():
    assert ALL_STATUSES == ACTIVE_STATUSES | RESOLVED_STATUSES | {ORIGINAL}


def test_status_string_values():
    assert PENDING_CORRECTION == "pending_correction"
    assert CORRECTED == "corrected"
    assert ORIGINAL == "original"
    assert SUPERSEDED == "superseded"


def test_status_registry_endpoint_returns_list(client, override_repo):
    class StubStatusRepo:
        def get_issue_status_registry(self):
            return [
                {"status_code": "pending_correction", "label": "Pending", "is_active": True},
                {"status_code": "corrected", "label": "Corrected", "is_active": False},
            ]

    override_repo(StubStatusRepo())

    response = client.get("/review/status-registry")
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 2
    assert data[0]["status_code"] == "pending_correction"
