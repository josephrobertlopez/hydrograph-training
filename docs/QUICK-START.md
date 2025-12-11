# Quick Start Guide

Get up and running with Hydrograph → PySpark migration in 5 minutes.

## Prerequisites

```bash
# Python 3.8+ with pip
python --version

# Install dependencies
pip install pyspark pytest
```

## 1. Clone and Setup

```bash
git clone https://github.com/YOUR_USERNAME/hydrograph-training.git
cd hydrograph-training
git checkout feature/implement-migrations
```

## 2. Run the Tests (Prove It Works)

```bash
pytest tests/ -v
```

Expected output:
```
tests/test_delimited_input_output.py::test_delimited_input_output_syntax PASSED
tests/test_delimited_input_output.py::test_delimited_input_output_imports PASSED
tests/test_delimited_input_output.py::test_delimited_input_output_execution PASSED
tests/test_delimited_input_output.py::test_delimited_with_real_data PASSED
tests/test_filter_example.py::test_filter_example_syntax PASSED
tests/test_filter_example.py::test_filter_example_execution PASSED
tests/test_filter_example.py::test_filter_with_real_data PASSED

============================== 7 passed in 9.78s ===============================
```

## 3. Understand the Migration Flow

### Source XML (Hydrograph)
```xml
<!-- corpus/hydrograph/FilterExample.xml -->
<inputs id="input1" xsi:type="it:textFileDelimited">
  <path uri="testData/Input/FilterFile.txt"/>
  <delimiter value=","/>
</inputs>

<operations id="filter1" xsi:type="op:filter">
  <inSocket fromComponentId="input1" fromSocketId="out0"/>
</operations>
```

### Read Spec
```markdown
# specs/COMPONENT-MAP.md

| Hydrograph | PySpark |
|------------|---------|
| `it:textFileDelimited` | `spark.read.csv()` |
| `op:filter` | `.filter()` |
```

### Write PySpark
```python
# migrations/filter_example.py
df = spark.read.csv("testData/Input/FilterFile.txt", sep=",")
df_matched = df.filter(col("Choice") == "AAA")
df_unmatched = df.filter(col("Choice") != "AAA")
```

## 4. Migrate Your Own XML

1. Pick an XML from `corpus/hydrograph/`
2. Open `specs/COMPONENT-MAP.md`
3. Map each component to PySpark
4. Write your migration to `corpus/targets/`
5. Add a test to `tests/`

## Next Steps

- Read [MIGRATION-GUIDE.md](MIGRATION-GUIDE.md) for detailed patterns
- Browse [specs/](../specs/) for all mapping rules
- Check `corpus/hydrograph/` for 105 example XMLs
