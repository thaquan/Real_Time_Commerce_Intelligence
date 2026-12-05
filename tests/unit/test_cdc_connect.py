from commerce_intelligence.streaming.cdc_connect import (
    SECRET_REFERENCE,
    cdc_topics,
    connector_config,
)


def test_connector_contract():
    config = connector_config("commerce")
    assert config["database.password"] == SECRET_REFERENCE
    assert config["decimal.handling.mode"] == "string"
    assert config["snapshot.mode"] == "initial"
    assert config["slot.drop.on.stop"] == "false"
    assert config["publication.autocreate.mode"] == "disabled"
    assert (
        config["key.converter.schemas.enable"] == config["value.converter.schemas.enable"] == "true"
    )
    assert len(cdc_topics()) == 7
    assert set(config["table.include.list"].split(",")) == {
        f"public.{table}" for table in cdc_topics()
    }
