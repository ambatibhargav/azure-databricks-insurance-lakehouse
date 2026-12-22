"""Synthetic insurance medallion lakehouse.

Design principle: all business rules (validation, cleansing, SCD2, KPIs)
live in pure-Python modules with no Spark dependency, so they can be unit
tested in CI in milliseconds. Thin PySpark wrappers in
``insurance_lakehouse.spark`` apply the same rules at scale on Databricks.
"""

__version__ = "0.1.0"
