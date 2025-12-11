"""
Migrated from: corpus/hydrograph/DelimitedInputAndOutput.xml
Migration spec: specs/COMPONENT-MAP.md

Original Hydrograph components:
- input1: it:textFileDelimited
- output1: ot:textFileDelimited
"""
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType


def main(input_path: str, output_path: str):
    """
    DelimitedInputAndOutput job migrated to PySpark.

    Args:
        input_path: Path to input CSV file
        output_path: Path to output directory
    """
    spark = SparkSession.builder \
        .appName("DelimitedInputAndOutput") \
        .getOrCreate()

    try:
        # Schema from: <schema name="outSchema">
        #   <field name="id" type="java.lang.String"/>
        #   <field name="name" type="java.lang.String"/>
        #   <field name="city" type="java.lang.String"/>
        schema = StructType([
            StructField("id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("city", StringType(), True),
        ])

        # Component: input1 (it:textFileDelimited)
        # Mapped via COMPONENT-MAP.md: textFileDelimited → spark.read.csv()
        df_input1 = spark.read.csv(
            input_path,
            schema=schema,
            header=False,       # <hasHeader value="false"/>
            sep=",",            # <delimiter value=","/>
        )

        # Component: output1 (ot:textFileDelimited)
        # Mapped via COMPONENT-MAP.md: textFileDelimited → .write.csv()
        df_input1.write.csv(
            output_path,
            header=False,       # <hasHeader value="false"/>
            sep=",",            # <delimiter value=","/>
            mode="overwrite",   # <overWrite value="true"/>
            encoding="ISO-8859-1"  # <charset value="ISO-8859-1"/>
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    # Default paths matching original Hydrograph job
    main(
        input_path="testData/Input/delimitedInputFile",
        output_path="testData/Output/DelimitedComponentsOp"
    )
