"""Tests for DatabaseRegistry connection routing."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest


def test_registry_routes_workflow_by_pipeline_code():
    from dagflow_api.db import DatabaseRegistry

    with patch("dagflow_api.db.Database") as MockDB:
        instances = {}

        def make_db(dsn):
            db = MagicMock()
            db.dsn = dsn
            instances[dsn] = db
            return db

        MockDB.side_effect = make_db

        registry = DatabaseRegistry(
            control_url="control://db",
            workflow_urls={"security_shareholder": "workflow://sh"},
            control_direct_url="control-direct://db",
        )

        assert registry.control.dsn == "control://db"
        assert registry.for_workflow("security_shareholder").dsn == "workflow://sh"
        assert registry.control_direct_dsn == "control-direct://db"


def test_registry_falls_back_to_legacy():
    from dagflow_api.db import DatabaseRegistry

    with patch("dagflow_api.db.Database") as MockDB:
        MockDB.side_effect = lambda dsn: MagicMock(dsn=dsn)

        registry = DatabaseRegistry(
            control_url="control://db",
            workflow_urls={},
            legacy_url="legacy://db",
        )

        result = registry.for_workflow("unknown_workflow")
        assert result.dsn == "legacy://db"


def test_registry_raises_without_legacy():
    from dagflow_api.db import DatabaseRegistry

    with patch("dagflow_api.db.Database") as MockDB:
        MockDB.side_effect = lambda dsn: MagicMock(dsn=dsn)

        registry = DatabaseRegistry(
            control_url="control://db",
            workflow_urls={"wf1": "workflow://wf1"},
        )

        with pytest.raises(KeyError, match="unknown_workflow"):
            registry.for_workflow("unknown_workflow")


def test_registry_routes_two_workflows_independently():
    from dagflow_api.db import DatabaseRegistry

    with patch("dagflow_api.db.Database") as MockDB:
        MockDB.side_effect = lambda dsn: MagicMock(dsn=dsn)

        registry = DatabaseRegistry(
            control_url="control://db",
            workflow_urls={
                "security_shareholder": "workflow://sh",
                "esg_risk_signal": "workflow://esg",
            },
        )

        assert registry.for_workflow("security_shareholder").dsn == "workflow://sh"
        assert registry.for_workflow("esg_risk_signal").dsn == "workflow://esg"
        assert registry.for_workflow("security_shareholder") is not registry.for_workflow(
            "esg_risk_signal"
        )


def test_registry_close_closes_all_pools():
    from dagflow_api.db import DatabaseRegistry

    with patch("dagflow_api.db.Database") as MockDB:
        MockDB.side_effect = lambda dsn: MagicMock(dsn=dsn)

        registry = DatabaseRegistry(
            control_url="control://db",
            workflow_urls={"wf1": "wf1://db"},
            legacy_url="legacy://db",
        )
        registry.close()

        registry.control.close.assert_called_once()
        registry._workflows["wf1"].close.assert_called_once()
        registry._legacy.close.assert_called_once()
