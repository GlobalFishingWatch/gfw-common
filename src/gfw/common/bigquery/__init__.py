"""BigQuery utilities and configuration classes.

.. currentmodule:: gfw.common.bigquery

Functions
---------

.. autosummary::
   :toctree: ../_autosummary/
   :signatures: none

   events_base_schema

Classes
-------

.. autosummary::
   :toctree: ../_autosummary/
   :template: custom-class-template.rst
   :signatures: none

   BigQueryHelper
   EmptyTableDescription
   EventsTableConfig
   ExternalSource
   QueryResult
   Schema
   SingleSourceViewConfig
   TableConfig
   TableDescription
   TableRecreationError
   TableUpdateError
   ViewConfig
"""

from .external_source import ExternalSource
from .helper import BigQueryHelper, QueryResult, TableRecreationError, TableUpdateError
from .schema import Schema
from .table_config import EventsTableConfig, TableConfig, events_base_schema
from .table_description import EmptyTableDescription, TableDescription
from .view_config import SingleSourceViewConfig, ViewConfig


__all__ = [
    "BigQueryHelper",
    "EmptyTableDescription",
    "EventsTableConfig",
    "ExternalSource",
    "QueryResult",
    "Schema",
    "SingleSourceViewConfig",
    "TableConfig",
    "TableDescription",
    "TableRecreationError",
    "TableUpdateError",
    "ViewConfig",
    "events_base_schema",
]
