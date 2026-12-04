import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_source_namespaces_are_independent():
    sources = json.loads((ROOT / "config/sources.json").read_text(encoding="utf-8"))
    assert set(sources) == {"ga4", "uci", "sim"}
    assert len({s["identity_namespace"] for s in sources.values()}) == 3
    assert sources["sim"]["kind"] == "synthetic"
    assert sources["uci"]["kind"] == "independent_historical_retailer"


def test_event_schema_has_required_keys():
    from commerce_intelligence.quality.event_contract import FIELDS

    schema = json.loads((ROOT / "contracts/event-v1.schema.json").read_text(encoding="utf-8"))
    assert set(schema["required"]) == FIELDS
    assert set(schema["properties"]) == FIELDS
    assert schema["additionalProperties"] is False
    assert schema["properties"]["schema_version"]["const"] == 1
