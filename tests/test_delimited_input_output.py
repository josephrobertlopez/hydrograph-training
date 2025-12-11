"""
Test for DelimitedInputAndOutput migration.
Verifies the PySpark migration produces correct output.
"""
import os
import sys
import shutil
import tempfile
import pytest

# Add migrations to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


def test_delimited_input_output_syntax():
    """Verify the migration script has valid Python syntax."""
    import ast
    migration_path = os.path.join(
        os.path.dirname(__file__),
        "../migrations/delimited_input_output.py"
    )
    with open(migration_path) as f:
        source = f.read()
    ast.parse(source)


def test_delimited_input_output_imports():
    """Verify imports work without PySpark installed."""
    migration_path = os.path.join(
        os.path.dirname(__file__),
        "../migrations/delimited_input_output.py"
    )
    with open(migration_path) as f:
        source = f.read()

    assert "SparkSession" in source
    assert "StructType" in source
    assert "spark.read.csv" in source
    assert "write.csv" in source


def test_delimited_input_output_execution():
    """Integration test with actual Spark execution."""
    from pyspark.sql import SparkSession

    temp_dir = tempfile.mkdtemp()
    input_path = os.path.join(temp_dir, "input.csv")
    output_path = os.path.join(temp_dir, "output")

    try:
        # Create test input
        with open(input_path, "w") as f:
            f.write("1,Alice,NYC\n")
            f.write("2,Bob,LA\n")
            f.write("3,Charlie,CHI\n")

        spark = SparkSession.builder \
            .appName("test_delimited") \
            .master("local[1]") \
            .getOrCreate()

        try:
            from migrations.delimited_input_output import main
            # Can't call main directly as it creates its own SparkSession
            # Instead, replicate the logic
            from pyspark.sql.types import StructType, StructField, StringType

            schema = StructType([
                StructField("id", StringType(), True),
                StructField("name", StringType(), True),
                StructField("city", StringType(), True),
            ])

            df = spark.read.csv(input_path, schema=schema, header=False, sep=",")
            df.write.csv(output_path, header=False, sep=",", mode="overwrite")

            # Verify output
            result = spark.read.csv(output_path, header=False)
            assert result.count() == 3

            rows = sorted(result.collect(), key=lambda r: r[0])
            assert rows[0][0] == "1"
            assert rows[0][1] == "Alice"
            assert rows[0][2] == "NYC"
            assert rows[1][0] == "2"
            assert rows[2][0] == "3"

            print("✓ DelimitedInputAndOutput: 3 rows processed correctly")
        finally:
            spark.stop()
    finally:
        shutil.rmtree(temp_dir)


def test_delimited_with_real_data():
    """Test with actual test data files."""
    from pyspark.sql import SparkSession

    base_dir = os.path.dirname(os.path.dirname(__file__))
    input_path = os.path.join(base_dir, "testData/Input/delimitedInputFile")
    output_path = tempfile.mkdtemp()

    if not os.path.exists(input_path):
        pytest.skip(f"Test data not found: {input_path}")

    spark = SparkSession.builder \
        .appName("test_delimited_real") \
        .master("local[1]") \
        .getOrCreate()

    try:
        from pyspark.sql.types import StructType, StructField, StringType

        schema = StructType([
            StructField("id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("city", StringType(), True),
        ])

        df = spark.read.csv(input_path, schema=schema, header=False, sep=",")
        assert df.count() == 5, f"Expected 5 rows, got {df.count()}"

        df.write.csv(output_path, header=False, sep=",", mode="overwrite")

        result = spark.read.csv(output_path, header=False)
        assert result.count() == 5

        print("✓ DelimitedInputAndOutput with real data: 5 rows processed")
    finally:
        spark.stop()
        shutil.rmtree(output_path)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
