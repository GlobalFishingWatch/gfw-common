import pytest

from gfw.common.bigquery.difference import Difference
from gfw.common.bigquery.external_source import ExternalSource


URIS = ["gs://bucket/messages/*.parquet"]


def test_to_external_config_without_hive_options():
    config = ExternalSource(source_uris=URIS).to_external_config()

    assert config.source_uris == URIS
    assert config.source_format == "PARQUET"
    assert config.autodetect is False
    assert config.hive_partitioning is None


def test_to_external_config_autodetect():
    config = ExternalSource(source_uris=URIS).to_external_config(autodetect=True)

    assert config.autodetect is True


def test_to_external_config_uses_auto_hive_mode_by_default():
    source = ExternalSource(source_uris=URIS, hive_partition_uri_prefix="gs://bucket/messages/")

    hive = source.to_external_config().hive_partitioning

    assert hive.mode == "AUTO"
    assert hive.source_uri_prefix == "gs://bucket/messages/"


@pytest.mark.parametrize("prefix", ["gs://bucket/messages/", "gs://bucket/messages"])
def test_to_external_config_with_partition_keys_uses_custom_hive_mode(prefix):
    source = ExternalSource(
        source_uris=URIS,
        hive_partition_uri_prefix=prefix,
        hive_partition_keys={"event_source": "STRING", "event_date": "DATE"},
    )

    hive = source.to_external_config(require_partition_filter=True).hive_partitioning

    assert hive.mode == "CUSTOM"
    assert hive.source_uri_prefix == "gs://bucket/messages/{event_source:STRING}/{event_date:DATE}"
    assert hive.require_partition_filter is True


def test_to_external_config_partition_keys_require_prefix():
    source = ExternalSource(source_uris=URIS, hive_partition_keys={"event_date": "DATE"})

    with pytest.raises(ValueError, match="hive_partition_uri_prefix"):
        source.to_external_config()


def hive_source(**kwargs):
    return ExternalSource(
        source_uris=URIS,
        hive_partition_uri_prefix="gs://bucket/messages/",
        **kwargs,
    )


SOURCES = [
    ExternalSource(source_uris=URIS),
    hive_source(),
    hive_source(hive_partition_keys={"event_date": "DATE"}),
    hive_source(hive_partition_keys={"event_source": "STRING", "event_date": "DATE"}),
]


@pytest.mark.parametrize("source", SOURCES)
def test_from_external_config_is_the_inverse_of_to_external_config(source):
    assert ExternalSource.from_external_config(source.to_external_config()) == source


def test_from_external_config_normalizes_the_trailing_slash_in_custom_mode():
    source = ExternalSource(
        source_uris=URIS,
        hive_partition_uri_prefix="gs://bucket/messages",
        hive_partition_keys={"event_date": "DATE"},
    )

    result = ExternalSource.from_external_config(source.to_external_config())

    assert result.hive_partition_uri_prefix == "gs://bucket/messages/"


@pytest.mark.parametrize("source", SOURCES)
def test_differences_is_empty_for_the_same_source(source):
    assert source.differences(source.to_external_config()) == {}


def test_differences_is_empty_for_a_prefix_without_trailing_slash():
    source = ExternalSource(
        source_uris=URIS,
        hive_partition_uri_prefix="gs://bucket/messages",
        hive_partition_keys={"event_date": "DATE"},
    )

    assert source.differences(source.to_external_config()) == {}


def test_differences_reports_source_uris():
    existing = ExternalSource(source_uris=["gs://bucket/other/*.parquet"]).to_external_config()

    differences = ExternalSource(source_uris=URIS).differences(existing)

    assert differences == {
        "external.source_uris": Difference(["gs://bucket/other/*.parquet"], URIS)
    }


def test_differences_reports_a_table_that_is_not_hive_partitioned():
    existing = ExternalSource(source_uris=URIS).to_external_config()

    differences = hive_source().differences(existing)

    assert differences == {
        "external.hive_partition_uri_prefix": Difference(None, "gs://bucket/messages/")
    }


def test_differences_reports_the_keys():
    existing = hive_source().to_external_config()
    source = hive_source(hive_partition_keys={"event_date": "DATE"})

    differences = source.differences(existing)

    assert differences == {
        "external.hive_partition_keys": Difference(None, {"event_date": "DATE"})
    }


def test_to_patch_config_sends_null_hive_options_if_not_hive_partitioned():
    config = ExternalSource(source_uris=URIS).to_patch_config()

    assert config.to_api_repr()["hivePartitioningOptions"] is None


def test_to_patch_config_is_the_external_config_if_hive_partitioned():
    source = hive_source(hive_partition_keys={"event_date": "DATE"})

    assert source.to_patch_config().to_api_repr() == source.to_external_config().to_api_repr()
