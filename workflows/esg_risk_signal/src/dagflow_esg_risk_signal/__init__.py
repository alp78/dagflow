from __future__ import annotations

from dagflow_source_adapters.registry import register_connector

from dagflow_esg_risk_signal.connector import EsgRiskSignalConnector

register_connector("esg_risk_signal", EsgRiskSignalConnector())
