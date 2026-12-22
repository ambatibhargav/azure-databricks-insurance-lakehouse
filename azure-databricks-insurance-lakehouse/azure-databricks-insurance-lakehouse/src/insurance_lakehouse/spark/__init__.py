"""PySpark / Delta Lake wrappers for Databricks.

Imports of pyspark are deliberately *inside* functions: this package must
stay importable (and testable) on a laptop / CI runner with no Spark
installed. On Databricks the runtime provides pyspark + Delta.
"""
