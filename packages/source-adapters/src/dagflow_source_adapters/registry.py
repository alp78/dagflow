from __future__ import annotations

from dagflow_source_adapters.base import SourceAdapter, WorkflowConnector

_ADAPTERS: dict[str, SourceAdapter] = {}
_CONNECTORS: dict[str, WorkflowConnector] = {}
_SOURCE_TO_CONNECTOR: dict[str, str] = {}


def register_adapter(name: str, adapter: SourceAdapter) -> None:
    _ADAPTERS[name] = adapter


def get_adapters() -> dict[str, SourceAdapter]:
    return _ADAPTERS.copy()


def get_adapter(adapter_type: str) -> SourceAdapter:
    if adapter_type not in _ADAPTERS:
        raise KeyError(
            f"Adapter '{adapter_type}' not registered. "
            "Ensure the workflow package is imported before calling get_adapter()."
        )
    return _ADAPTERS[adapter_type]


def register_connector(workflow_code: str, connector: WorkflowConnector) -> None:
    _CONNECTORS[workflow_code] = connector
    for name in connector.source_names:
        _SOURCE_TO_CONNECTOR[name] = workflow_code


def get_connector(workflow_code: str) -> WorkflowConnector:
    if workflow_code not in _CONNECTORS:
        raise KeyError(
            f"Connector '{workflow_code}' not registered. "
            "Ensure the workflow package is imported before calling get_connector()."
        )
    return _CONNECTORS[workflow_code]


def get_connector_for_source(source_name: str) -> WorkflowConnector:
    workflow_code = _SOURCE_TO_CONNECTOR.get(source_name)
    if workflow_code is None:
        raise KeyError(
            f"No connector registered for source '{source_name}'. "
            "Ensure the workflow package is imported."
        )
    return _CONNECTORS[workflow_code]


def connector_workflow_code_for_source(source_name: str) -> str | None:
    return _SOURCE_TO_CONNECTOR.get(source_name)
