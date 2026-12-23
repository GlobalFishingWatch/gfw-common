import pytest

from gfw.common.bigquery import EventsTableConfig, events_base_schema


REGIONS = [{"name": "eez", "description": "Exclusive Economic Zones."}]
OWN_FIELD = {"name": "my_field", "type": "BOOLEAN"}


@pytest.fixture
def config(mocker):
    # The event type's own schema file lives in the package of the subclass.
    mocker.patch("gfw.common.bigquery.table_config.load_schema", return_value=[dict(OWN_FIELD)])
    return EventsTableConfig(table_id="p.d.events", schema_file="own.json", regions=REGIONS)


def _regions_field(schema):
    return next(f for f in schema if f["name"] == "regions_mean_position")


def test_events_base_schema_without_regions():
    schema = events_base_schema()

    assert schema[0]["name"] == "event_id"
    assert _regions_field(schema)["fields"] == []


def test_events_base_schema_has_a_field_per_region():
    assert _regions_field(events_base_schema(REGIONS))["fields"] == [
        {
            "name": "eez",
            "type": "STRING",
            "mode": "REPEATED",
            "description": "Exclusive Economic Zones.",
        }
    ]


def test_events_table_config_appends_own_columns_to_the_base_ones(config):
    assert config.schema == [*events_base_schema(REGIONS), OWN_FIELD]
