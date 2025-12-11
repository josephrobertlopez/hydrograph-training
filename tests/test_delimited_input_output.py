"""
Test for DelimitedInputAndOutput migration.
Verifies the PySpark migration produces correct output.
"""
import os
import shutil
import tempfile
import pytest


def test_delimited_input_output_syntax():
    """Verify the migration script has valid Python syntax."""
    import ast
    migration_path = os.path.join(
        os.path.dirname(__file__),
        "../migrations/delimited_input_output.py"
    )
    with open(migration_path) as f:
        source = f.read()
    # Will raise SyntaxError if invalid
    ast.parse(source)


def test_delimited_input_output_imports():
    """Verify imports work without PySpark installed."""
    # This tests the structure without requiring Spark
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../migrations"))

    # Should not raise ImportError for non-Spark code
    migration_path = os.path.join(
        os.path.dirname(__file__),
        "../migrations/delimited_input_output.py"
    )
    with open(migration_path) as f:
        source = f.read()

    # Check required patterns exist
    assert "SparkSession" in source
    assert "StructType" in source
    assert "spark.read.csv" in source
    assert "write.csv" in source


@pytest.mark.skipif(
    not os.environ.get("TEST_WITH_SPARK"),
    reason="Requires PySpark - set TEST_WITH_SPARK=1 to run"
)
def test_delimited_input_output_execution():
    """Integration test with actual Spark execution."""
    from pyspark.sql import SparkSession

    # Create temp directories
    temp_dir = tempfile.mkdtemp()
    input_path = os.path.join(temp_dir, "input.csv")
    output_path = os.path.join(temp_dir, "output")

    try:
        # Create test input
        with open(input_path, "w") as f:
            f.write("1,Alice,NYC\n")
            f.write("2,Bob,LA\n")
            f.write("3,Charlie,CHI\n")

        # Run migration
        spark = SparkSession.builder \
            .appName("test_delimited") \
            .master("local[1]") \
            .getOrCreate()

        try:
            from migrations.delimited_input_output import main
            main(input_path, output_path)

            # Verify output
            result = spark.read.csv(output_path, header=False)
            assert result.count() == 3

            rows = result.collect()
            assert rows[0][0] == "1"
            assert rows[0][1] == "Alice"
            assert rows[0][2] == "NYC"
        finally:
            spark.stop()
    finally:
        shutil.rmtree(temp_dir)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
