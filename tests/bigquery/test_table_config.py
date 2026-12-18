import pytest

from google.cloud import bigquery

from gfw.common.bigquery.table_config import ExternalSource, TableConfig
from gfw.common.bigquery.table_description import TableDescription


class DummyTableConfig(TableConfig):
    @property
    def schema(self):
        return [{"name": "id", "type": "STRING"}]


@pytest.fixture
def config():
    return DummyTableConfig(
        table_id="project.dataset.table",
        schema_file="schema.json",
        partition_field="timestamp",
        partition_type="DAY",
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
        partition_type="DAY",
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


URIS = ["gs://bucket/messages/*.parquet"]
PREFIX = "gs://bucket/messages/"
KEYS = {"event_source": "STRING", "event_date": "DATE"}
CUSTOM_PREFIX = PREFIX + "{event_source:STRING}/{event_date:DATE}"


def external_config(source=None, **kwargs):
    source = source or ExternalSource(URIS, PREFIX, KEYS)

    return DummyTableConfig(table_id="p.d.t", schema_file="schema.json", external=source, **kwargs)


def make_external_table(
    source_uris=URIS,
    prefix=CUSTOM_PREFIX,
    mode="CUSTOM",
    require_partition_filter=False,
    schema=None,
):
    hive = bigquery.HivePartitioningOptions()
    hive.mode = mode
    hive.source_uri_prefix = prefix
    hive.require_partition_filter = require_partition_filter

    data = bigquery.ExternalConfig("PARQUET")
    data.source_uris = source_uris
    data.hive_partitioning = hive

    table = bigquery.Table("p.d.t", schema=schema or [{"name": "id", "type": "STRING"}])
    table.external_data_configuration = data

    return table


# ExternalSource


def test_hive_mode_is_custom_with_keys():
    assert ExternalSource(URIS, PREFIX, KEYS).hive_mode == "CUSTOM"


def test_hive_mode_is_auto_without_keys():
    assert ExternalSource(URIS, PREFIX).hive_mode == "AUTO"


def test_hive_mode_is_none_without_prefix():
    assert ExternalSource(URIS).hive_mode is None


def test_hive_source_uri_prefix_includes_the_keys_in_custom_mode():
    assert ExternalSource(URIS, PREFIX, KEYS).hive_source_uri_prefix == CUSTOM_PREFIX


def test_hive_source_uri_prefix_is_the_prefix_in_auto_mode():
    assert ExternalSource(URIS, PREFIX).hive_source_uri_prefix == PREFIX


def test_hive_partition_keys_require_a_prefix():
    with pytest.raises(ValueError, match="requires hive_partition_uri_prefix"):
        ExternalSource(URIS, hive_partition_keys=KEYS)


# TableConfig with an external source


@pytest.mark.parametrize(
    "kwargs",
    [
        {"partition_field": "timestamp", "partition_type": "DAY"},
        {"clustering_fields": ("id",)},
    ],
)
def test_external_table_cannot_have_partitioning_or_clustering(kwargs):
    with pytest.raises(ValueError, match="native tables"):
        external_config(**kwargs)


def test_partition_type_is_required_with_partition_field():
    with pytest.raises(ValueError, match="partition_type is required"):
        DummyTableConfig(table_id="p.d.t", schema_file="schema.json", partition_field="timestamp")


def test_partition_type_requires_partition_field():
    with pytest.raises(ValueError, match="requires partition_field"):
        DummyTableConfig(table_id="p.d.t", schema_file="schema.json", partition_type="DAY")


def test_external_table_cannot_have_a_partition_type():
    with pytest.raises(ValueError, match="requires partition_field"):
        external_config(partition_type="DAY")


def test_to_external_table_params():
    result = external_config(require_partition_filter=True).to_external_table_params()

    assert result == {
        "table": "p.d.t",
        "schema": [{"name": "id", "type": "STRING"}],
        "source_uris": URIS,
        "hive_partition_uri_prefix": PREFIX,
        "hive_partition_keys": KEYS,
        "require_partition_filter": True,
    }


def test_to_external_table_params_includes_the_description(config):
    config.external = ExternalSource(URIS)
    config.partition_field = None
    config.partition_type = None
    config.clustering_fields = None

    assert "1.2.3" in config.to_external_table_params()["description"]


def test_to_external_table_params_requires_an_external_table():
    config = DummyTableConfig(table_id="p.d.t", schema_file="schema.json")

    with pytest.raises(ValueError, match="not an external table"):
        config.to_external_table_params()


def test_to_bigquery_params_rejects_an_external_table():
    with pytest.raises(ValueError, match="to_external_table_params"):
        external_config().to_bigquery_params()


def test_table_with_the_expected_definition_has_no_differences():
    table = make_external_table()

    assert external_config().external_table_differences(table) == []


def test_fields_only_in_the_table_or_only_in_the_schema_are_not_differences():
    table = make_external_table(
        schema=[{"name": "event_date", "type": "DATE"}, {"name": "other", "type": "STRING"}]
    )

    assert external_config().external_table_differences(table) == []


@pytest.mark.parametrize(
    "table",
    [
        make_external_table(source_uris=["gs://bucket/other/*.parquet"]),
        make_external_table(prefix=PREFIX),
        make_external_table(mode="AUTO", prefix=CUSTOM_PREFIX),
        make_external_table(require_partition_filter=True),
        make_external_table(schema=[{"name": "id", "type": "INTEGER"}]),
        bigquery.Table("p.d.t"),
    ],
)
def test_table_with_another_definition_has_differences(table):
    assert external_config().external_table_differences(table)


def test_auto_table_is_expected_without_keys():
    config = external_config(ExternalSource(URIS, PREFIX))
    table = make_external_table(mode="AUTO", prefix=PREFIX)

    assert config.external_table_differences(table) == []


def test_hive_partitioned_table_differs_when_none_is_expected():
    config = external_config(ExternalSource(URIS))

    assert config.external_table_differences(make_external_table())
