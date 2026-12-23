import pytest

from gfw.common.bigquery.external_source import ExternalSource
from gfw.common.bigquery.table_config import EventsTableConfig, TableConfig, events_base_schema
from gfw.common.bigquery.table_description import TableDescription
from gfw.common.resources import load_schema


class DummyTableConfig(TableConfig):
    @property
    def schema(self):
        return [{"name": "id", "type": "STRING"}]


class FileTableConfig(TableConfig):
    pass


@pytest.fixture
def config():
    return DummyTableConfig(
        table_id="project.dataset.table",
        schema_file="schema.json",
        partition_field="timestamp",
        clustering_fields=("vessel_id",),
        description=TableDescription(
            version="1.2.3",
            repo_name="my-repo",
            relevant_params={"source": "AIS", "country": "AR"},
        ),
    )


def test_schema_property(config):
    assert config.schema == [{"name": "id", "type": "STRING"}]


class DefaultSchemaTableConfig(TableConfig):
    pass


def test_schema_defaults_to_the_schema_file_in_the_package_of_the_subclass():
    config = DefaultSchemaTableConfig(table_id="p.d.t", schema_file="normalize-schema.json")

    assert config.schema[0]["name"] == "msgid"


def test_schema_can_be_adjusted_starting_from_the_default():
    class AdjustedTableConfig(TableConfig):
        @property
        def schema(self):
            return [*super().schema, {"name": "extra", "type": "STRING"}]

    config = AdjustedTableConfig(table_id="p.d.t", schema_file="normalize-schema.json")

    assert config.schema[0]["name"] == "msgid"
    assert config.schema[-1] == {"name": "extra", "type": "STRING"}


def test_to_bigquery_params_with_description(config):
    result = config.to_bigquery_params(include_description=True)

    assert result["table"] == config.table_id
    assert result["schema"] == config.schema
    assert result["partition_type"] == config.partition_type
    assert result["partition_field"] == config.partition_field
    assert result["clustering_fields"] == config.clustering_fields
    assert result["require_partition_filter"] == config.require_partition_filter
    assert "description" in result
    assert "AIS" in result["description"]
    assert "country" in result["description"]
    assert "1.2.3" in result["description"]


def test_to_bigquery_params_without_description(config):
    result = config.to_bigquery_params(include_description=False)
    assert "description" not in result


def test_to_bigquery_params_require_partition_filter():
    config = DummyTableConfig(
        table_id="p.d.t",
        schema_file="schema.json",
        partition_field="timestamp",
        require_partition_filter=True,
    )

    assert config.to_bigquery_params()["require_partition_filter"] is True


def test_render_description_is_empty_by_default():
    config = DummyTableConfig(table_id="p.d.t", schema_file="schema.json")

    assert config.render_description() == ""


def test_render_description_renders_the_description(config):
    assert config.render_description() == config.description.render()


def test_to_bigquery_params_omits_empty_description():
    config = DummyTableConfig(table_id="p.d.t", schema_file="schema.json")

    assert "description" not in config.to_bigquery_params()


def test_to_bigquery_params_has_no_external_config_by_default(config):
    assert config.to_bigquery_params()["external_config"] is None


def test_to_bigquery_params_builds_the_external_config(config):
    config.external = ExternalSource(
        source_uris=["gs://bucket/messages/*.parquet"],
        hive_partition_uri_prefix="gs://bucket/messages/",
        hive_partition_keys=[{"name": "event_date", "type": "DATE"}],
    )
    config.require_partition_filter = True

    external_config = config.to_bigquery_params()["external_config"]

    assert external_config.source_uris == ["gs://bucket/messages/*.parquet"]
    assert external_config.hive_partitioning.mode == "CUSTOM"
    assert external_config.hive_partitioning.require_partition_filter is True


@pytest.fixture
def file_config(monkeypatch):
    monkeypatch.setattr(
        "gfw.common.bigquery.table_config.load_schema",
        lambda *args: [{"name": "id", "type": "STRING"}],
    )

    return FileTableConfig(table_id="project.dataset.table", schema_file="schema.json")


def test_schema_is_the_file_schema_for_a_native_table(file_config):
    assert file_config.schema == [{"name": "id", "type": "STRING"}]


def test_schema_adds_the_hive_keys_with_their_descriptions(file_config):
    key = {"name": "event_date", "type": "DATE", "description": "The date."}
    file_config.external = ExternalSource(
        source_uris=["gs://bucket/*.parquet"],
        hive_partition_uri_prefix="gs://bucket/",
        hive_partition_keys=[key],
    )

    assert file_config.schema == [{"name": "id", "type": "STRING"}, key]


def test_schema_is_the_file_schema_for_an_external_table_without_keys(file_config):
    file_config.external = ExternalSource(source_uris=["gs://bucket/*.parquet"])

    assert file_config.schema == [{"name": "id", "type": "STRING"}]


REGIONS = [{"name": "eez", "description": "Exclusive Economic Zones."}]
OWN_FIELD = {"name": "my_field", "type": "BOOLEAN"}


@pytest.fixture
def events_config(mocker):
    # The event type's own schema file lives in the package of the subclass.
    def _load_schema(package, filename, *args):
        if filename == "own.json":
            return [dict(OWN_FIELD)]

        return load_schema(package, filename, *args)

    mocker.patch("gfw.common.bigquery.table_config.load_schema", side_effect=_load_schema)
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


def test_events_table_config_appends_own_columns_to_the_base_ones(events_config):
    assert events_config.schema == [*events_base_schema(REGIONS), OWN_FIELD]
