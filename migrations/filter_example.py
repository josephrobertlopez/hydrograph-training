"""
Migrated from: corpus/hydrograph/FilterExample.xml
Migration spec: specs/COMPONENT-MAP.md

Original Hydrograph components:
- input1: it:textFileDelimited
- trans: op:filter (with custom class FilterForXML on "Choice" field)
- output1: ot:textFileDelimited (matching rows)
- unusedOutput: ot:textFileDelimited (non-matching rows)
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, DateType


def main(
    input_path: str,
    output_path: str,
    unused_output_path: str,
    filter_value: str = "filter"
):
    """
    FilterExample job migrated to PySpark.

    The original uses custom class FilterForXML with property Filter="filter".
    Translated to: filter on Choice field matching the filter_value.

    Args:
        input_path: Path to input CSV file
        output_path: Path for matching rows output
        unused_output_path: Path for non-matching rows output
        filter_value: Value to filter Choice field on
    """
    spark = SparkSession.builder \
        .appName("FilterExample") \
        .getOrCreate()

    try:
        # Schema from input1
        # Note: DOB has format="yyyy-MM-dd" - handled via dateFormat
        schema = StructType([
            StructField("name", StringType(), True),
            StructField("Gift", StringType(), True),
            StructField("DOB", DateType(), True),
            StructField("Choice", StringType(), True),
        ])

        # Component: input1 (it:textFileDelimited)
        df_input1 = spark.read.csv(
            input_path,
            schema=schema,
            header=False,
            sep=",",
            dateFormat="yyyy-MM-dd"
        )

        # Component: trans (op:filter)
        # Original: class="hydrograph.engine.transformation.userfunctions.filter.FilterForXML"
        # Input field: Choice
        # Property: Filter="filter"
        # Translation: Filter rows where Choice matches filter_value

        # outSocket type="out" - rows matching filter
        df_output1 = df_input1.filter(col("Choice") == filter_value)

        # outSocket type="unused" - rows NOT matching filter
        df_unused = df_input1.filter(col("Choice") != filter_value)

        # Component: output1 (ot:textFileDelimited) - matching rows
        df_output1.write.csv(
            output_path,
            header=False,
            sep=",",
            mode="overwrite",
            encoding="ISO-8859-1",
            dateFormat="yyyy-MM-dd"
        )

        # Component: unusedOutput (ot:textFileDelimited) - non-matching rows
        df_unused.write.csv(
            unused_output_path,
            header=False,
            sep=",",
            mode="overwrite",
            encoding="ISO-8859-1",
            dateFormat="yyyy-MM-dd"
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main(
        input_path="testData/Input/FilterFile.txt",
        output_path="testData/Output/Filter/Output",
        unused_output_path="testData/Output/Filter/UnusedOutput"
    )
