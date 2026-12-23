from gfw.common.assets.schemas import get_schema


def test_get_schema_reads_a_schema_shipped_with_gfw_common():
    assert get_schema("events.json")[0]["name"] == "event_id"
