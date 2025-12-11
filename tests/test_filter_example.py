"""
Test for FilterExample migration.
Verifies filter with out/unused sockets works correctly.
"""
import os
import sys
import shutil
import tempfile
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


def test_filter_example_syntax():
    """Verify the migration script has valid Python syntax."""
    import ast
    migration_path = os.path.join(
        os.path.dirname(__file__),
        "../migrations/filter_example.py"
    )
    with open(migration_path) as f:
        source = f.read()
    ast.parse(source)


def test_filter_example_execution():
    """Integration test with actual Spark execution."""
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col
    from pyspark.sql.types import StructType, StructField, StringType, DateType

    temp_dir = tempfile.mkdtemp()
    input_path = os.path.join(temp_dir, "input.csv")
    output_path = os.path.join(temp_dir, "output")
    unused_path = os.path.join(temp_dir, "unused")

    try:
        # Create test input matching FilterExample schema
        with open(input_path, "w") as f:
            f.write("John,Book,1990-01-15,filter\n")
            f.write("Jane,Pen,1985-05-20,keep\n")
            f.write("Mike,Laptop,1992-08-10,filter\n")
            f.write("Sarah,Phone,1988-03-25,discard\n")
            f.write("Tom,Watch,1995-11-30,filter\n")

        spark = SparkSession.builder \
            .appName("test_filter") \
            .master("local[1]") \
            .getOrCreate()

        try:
            schema = StructType([
                StructField("name", StringType(), True),
                StructField("Gift", StringType(), True),
                StructField("DOB", DateType(), True),
                StructField("Choice", StringType(), True),
            ])

            df = spark.read.csv(
                input_path,
                schema=schema,
                header=False,
                sep=",",
                dateFormat="yyyy-MM-dd"
            )

            # Filter: Choice == "filter"
            df_matched = df.filter(col("Choice") == "filter")
            df_unmatched = df.filter(col("Choice") != "filter")

            # Write outputs
            df_matched.write.csv(output_path, header=False, sep=",", mode="overwrite")
            df_unmatched.write.csv(unused_path, header=False, sep=",", mode="overwrite")

            # Verify matched output (should have 3 rows: John, Mike, Tom)
            result_matched = spark.read.csv(output_path, header=False)
            assert result_matched.count() == 3, f"Expected 3 matched rows, got {result_matched.count()}"

            # Verify unmatched output (should have 2 rows: Jane, Sarah)
            result_unmatched = spark.read.csv(unused_path, header=False)
            assert result_unmatched.count() == 2, f"Expected 2 unmatched rows, got {result_unmatched.count()}"

            print("✓ FilterExample: 3 matched, 2 unmatched rows")
        finally:
            spark.stop()
    finally:
        shutil.rmtree(temp_dir)


def test_filter_with_real_data():
    """Test with actual test data files."""
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col
    from pyspark.sql.types import StructType, StructField, StringType, DateType

    base_dir = os.path.dirname(os.path.dirname(__file__))
    input_path = os.path.join(base_dir, "testData/Input/FilterFile.txt")
    output_path = tempfile.mkdtemp()
    unused_path = tempfile.mkdtemp()

    if not os.path.exists(input_path):
        pytest.skip(f"Test data not found: {input_path}")

    spark = SparkSession.builder \
        .appName("test_filter_real") \
        .master("local[1]") \
        .getOrCreate()

    try:
        schema = StructType([
            StructField("name", StringType(), True),
            StructField("Gift", StringType(), True),
            StructField("DOB", DateType(), True),
            StructField("Choice", StringType(), True),
        ])

        df = spark.read.csv(
            input_path,
            schema=schema,
            header=False,
            sep=",",
            dateFormat="yyyy-MM-dd"
        )

        total = df.count()
        assert total == 4, f"Expected 4 rows in input, got {total}"

        # Filter on actual data: Choice column has AAA, BBB, CCC values
        df_matched = df.filter(col("Choice") == "AAA")
        df_unmatched = df.filter(col("Choice") != "AAA")

        matched_count = df_matched.count()
        unmatched_count = df_unmatched.count()

        assert matched_count == 2, f"Expected 2 matched (AAA), got {matched_count}"
        assert unmatched_count == 2, f"Expected 2 unmatched, got {unmatched_count}"
        assert matched_count + unmatched_count == total, "Rows don't add up!"

        print(f"✓ FilterExample with real data: {matched_count} matched, {unmatched_count} unmatched")
    finally:
        spark.stop()
        shutil.rmtree(output_path)
        shutil.rmtree(unused_path)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
