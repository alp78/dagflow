from dagflow_security_shareholder.topology import (
    SecurityShareholderDbtTranslator,
    group_for_resource,
)


def test_group_for_resource_assigns_groups_by_tags() -> None:
    assert group_for_resource({"tags": ["security_master"]}) == "warehouse_transform"
    assert group_for_resource({"tags": ["shareholder_holdings"]}) == "warehouse_transform"
    assert group_for_resource({"tags": []}) == "warehouse_transform"
    assert group_for_resource({"tags": ["exports"]}) == "validated_export"


def test_translator_prefixes_model_asset_keys_with_pipeline_code() -> None:
    translator = SecurityShareholderDbtTranslator()

    security_key = translator.get_asset_key(
        {
            "name": "securities",
            "resource_type": "model",
            "tags": ["security_master"],
            "original_file_path": "models/securities.sql",
        }
    )
    holdings_key = translator.get_asset_key(
        {
            "name": "holdings",
            "resource_type": "model",
            "tags": ["shareholder_holdings"],
            "original_file_path": "models/holdings.sql",
        }
    )

    assert security_key.path == ["security_shareholder__securities"]
    assert holdings_key.path == ["security_shareholder__holdings"]


def test_translator_adds_business_context_to_known_assets() -> None:
    translator = SecurityShareholderDbtTranslator()

    resource_props = {
        "name": "securities",
        "resource_type": "model",
        "tags": ["security_master"],
        "original_file_path": "models/securities.sql",
        "alias": "securities",
        "config": {"materialized": "table"},
    }

    description = translator.get_description(resource_props)
    metadata = translator.get_metadata(resource_props)

    assert "Securities" in metadata["dagflow_business_name"]
    assert metadata["dagflow_business_significance"]
    assert "warehouse transform" in description.lower() or "dbt" in description.lower()


def test_translator_generates_fallback_for_unknown_models() -> None:
    translator = SecurityShareholderDbtTranslator()

    resource_props = {
        "name": "some_unknown_model",
        "resource_type": "model",
        "tags": [],
        "original_file_path": "models/some_unknown_model.sql",
        "alias": "some_unknown_model",
        "config": {"materialized": "table"},
    }

    description = translator.get_description(resource_props)
    metadata = translator.get_metadata(resource_props)

    assert metadata["dagflow_business_name"] == "Some Unknown Model"
    assert "downstream export path" in metadata["dagflow_business_significance"]
    assert description.startswith(
        "Some Unknown Model. Transforms the landed warehouse contract into a downstream-ready"
    )
    assert "It lands in `marts.some_unknown_model`." in description
    assert "It materializes as `table`." in description
