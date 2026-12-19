"""BigQuery utilities and configuration classes.

.. currentmodule:: gfw.common.bigquery

Classes
-------

.. autosummary::
   :toctree: ../_autosummary/
   :template: custom-class-template.rst
   :signatures: none

   BigQueryHelper
   Difference
   EmptyTableDescription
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

from .difference import Difference
from .external_source import ExternalSource
from .helper import BigQueryHelper, QueryResult, TableRecreationError, TableUpdateError
from .schema import Schema
from .table_config import TableConfig
from .table_description import EmptyTableDescription, TableDescription
from .view_config import SingleSourceViewConfig, ViewConfig


__all__ = [
    "BigQueryHelper",
    "Difference",
    "EmptyTableDescription",
    "ExternalSource",
    "QueryResult",
    "Schema",
    "SingleSourceViewConfig",
    "TableConfig",
    "TableDescription",
    "TableRecreationError",
    "TableUpdateError",
    "ViewConfig",
]
