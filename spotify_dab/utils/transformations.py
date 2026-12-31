from pyspark.sql import DataFrame


class reusable:

    def dropColumns(self, df: DataFrame, columns: list) -> DataFrame:
        """Drop the given columns from a (batch or streaming) DataFrame."""
        return df.drop(*columns)
