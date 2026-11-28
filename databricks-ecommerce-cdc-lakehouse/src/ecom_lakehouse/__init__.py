"""Reusable, unit-tested transformation logic for the e-commerce CDC lakehouse.

Everything in this package is plain PySpark (no `dlt` import), so it can be
tested locally with pytest and imported from the Lakeflow pipeline files.
"""

__version__ = "1.0.0"
