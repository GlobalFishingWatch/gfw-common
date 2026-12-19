import pytest

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from gfw.common.bigquery import BigQueryHelper, ExternalSource, TableConfig, TableUpdateError


PREFIX = "gs://bucket/messages/"
URIS = ["gs://bucket/messages/*.parquet"]
KEYS = [{"name": "event_date", "type": "DATE"}]
TABLE_ID = "project.dataset.table"


class DummyTableConfig(TableConfig):
    @property
    def schema(self):
        return [{"name": "id", "type": "INT64"}]


def external_config(**changes):
    kwargs = {
        "table_id": TABLE_ID,
        "schema_file": "schema.json",
        "external": ExternalSource(
            source_uris=URIS, hive_partition_uri_prefix=PREFIX, hive_partition_keys=KEYS
        ),
    }
    kwargs.update(changes)

    return DummyTableConfig(**kwargs)


def stored_table(config, **changes):
    """The table BigQuery returns for a config: the hive options get a ``fields`` list."""
    wanted = config.external.to_external_config(
        require_partition_filter=config.require_partition_filter
    )
    properties = wanted.to_api_repr()
    properties.update(changes)
    hive = properties.get("hivePartitioningOptions")
    if hive is None:
        properties.pop("hivePartitioningOptions", None)
    else:
        hive["fields"] = ["event_date"]

    table = bigquery.Table(TABLE_ID, schema=[bigquery.SchemaField("event_date", "DATE")])
    table.external_data_configuration = bigquery.ExternalConfig.from_api_repr(properties)

    return table


@pytest.fixture
def helper():
    return BigQueryHelper.mocked(project="test")


def test_ensure_table_creates_a_missing_table(helper):
    helper.client.get_table.side_effect = NotFound("not found")

    helper.ensure_table(external_config(), labels={"a": "b"})

    table = helper.client.create_table.call_args.args[0]
    assert table.labels == {"a": "b"}
    assert table.external_data_configuration.source_uris == URIS
    helper.client.update_table.assert_not_called()


def test_ensure_table_updates_the_external_source_of_an_existing_table(helper):
    config = external_config(require_partition_filter=True)
    helper.client.get_table.return_value = stored_table(external_config())

    helper.ensure_table(config)

    table, fields = helper.client.update_table.call_args.args
    assert fields == ["external_data_configuration"]
    external = table.external_data_configuration
    assert external.source_uris == URIS
    assert external.hive_partitioning.mode == "CUSTOM"
    assert external.hive_partitioning.require_partition_filter is True
    helper.client.create_table.assert_not_called()
    helper.client.delete_table.assert_not_called()


def test_ensure_table_removes_the_hive_partitioning_of_an_existing_table(helper):
    helper.client.get_table.return_value = stored_table(external_config())
    config = external_config(external=ExternalSource(source_uris=URIS))

    helper.ensure_table(config)

    table, _ = helper.client.update_table.call_args.args
    assert table.external_data_configuration.to_api_repr()["hivePartitioningOptions"] is None


def test_ensure_table_never_changes_an_existing_native_table(helper):
    existing = bigquery.Table(TABLE_ID)
    helper.client.get_table.return_value = existing
    config = DummyTableConfig(table_id=TABLE_ID, schema_file="schema.json")

    assert helper.ensure_table(config) is existing

    helper.client.create_table.assert_not_called()
    helper.client.update_table.assert_not_called()
    helper.client.delete_table.assert_not_called()


@pytest.mark.parametrize(
    "config",
    [
        external_config(),
        external_config(require_partition_filter=True),
        external_config(external=ExternalSource(source_uris=URIS)),
        external_config(
            external=ExternalSource(source_uris=URIS, hive_partition_uri_prefix=PREFIX)
        ),
    ],
)
def test_ensure_table_does_not_update_a_table_that_is_up_to_date(helper, config):
    existing = stored_table(config)
    helper.client.get_table.return_value = existing

    assert helper.ensure_table(config) is existing

    helper.client.update_table.assert_not_called()
    helper.client.create_table.assert_not_called()


@pytest.mark.parametrize(
    ("stored", "wanted"),
    [
        (
            external_config(),
            external_config(external=ExternalSource(URIS, hive_partition_uri_prefix=PREFIX)),
        ),
        (
            external_config(),
            external_config(
                external=ExternalSource(
                    ["gs://bucket/o/*.parquet"],
                    hive_partition_uri_prefix=PREFIX,
                    hive_partition_keys=KEYS,
                )
            ),
        ),
        (
            external_config(),
            external_config(
                external=ExternalSource(
                    URIS, hive_partition_uri_prefix="gs://bucket/other/", hive_partition_keys=KEYS
                )
            ),
        ),
        (external_config(), external_config(require_partition_filter=True)),
        (external_config(), external_config(external=ExternalSource(source_uris=URIS))),
        (
            external_config(external=ExternalSource(source_uris=URIS)),
            external_config(external=ExternalSource(URIS, hive_partition_uri_prefix=PREFIX)),
        ),
    ],
    ids=[
        "hive mode",
        "source uris",
        "hive prefix",
        "partition filter",
        "hive removed",
        "hive added",
    ],
)
def test_ensure_table_updates_a_table_that_differs(helper, stored, wanted):
    helper.client.get_table.return_value = stored_table(stored)

    helper.ensure_table(wanted)

    helper.client.update_table.assert_called_once()


@pytest.mark.parametrize(
    "keys",
    [
        [{"name": "event_date", "type": "STRING"}],
        [{"name": "event_date", "type": "DATE"}, {"name": "event_hour", "type": "INT64"}],
        [{"name": "event_hour", "type": "INT64"}],
    ],
    ids=["type", "added key", "other key"],
)
def test_ensure_table_raises_if_the_hive_keys_changed(helper, keys):
    helper.client.get_table.return_value = stored_table(external_config())
    config = external_config(
        external=ExternalSource(URIS, hive_partition_uri_prefix=PREFIX, hive_partition_keys=keys)
    )

    with pytest.raises(TableUpdateError, match="hive partition keys"):
        helper.ensure_table(config)

    helper.client.update_table.assert_not_called()


def test_ensure_table_raises_if_hive_keys_are_added_to_a_table_without_them(helper):
    helper.client.get_table.return_value = stored_table(
        external_config(external=ExternalSource(source_uris=URIS))
    )

    with pytest.raises(TableUpdateError, match="hive partition keys"):
        helper.ensure_table(external_config())

    helper.client.update_table.assert_not_called()


def test_ensure_table_does_not_compare_the_keys_if_the_config_has_none(helper):
    helper.client.get_table.return_value = stored_table(external_config())
    auto = external_config(
        external=ExternalSource(URIS, hive_partition_uri_prefix="gs://bucket/other/")
    )

    helper.ensure_table(auto)

    helper.client.update_table.assert_called_once()
