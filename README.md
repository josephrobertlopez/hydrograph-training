# Hydrograph → PySpark Migration Training

> **Status:** Finished training exercise. The worked migrations are on the feature branch.
>
> **Family:** Talks and demos

**Spec-driven migration** from Capital One's Hydrograph ETL (Java/XML) to PySpark.

## Philosophy

This repo demonstrates **spec-driven development** for code migrations:

1. **Specs define the transformation rules** (not code)
2. **Humans or LLMs read specs** to write migrations
3. **Tests prove the specs work**

No generators, no transpilers - just documentation that enables migration.

---

## Branch Strategy

| Branch | Purpose | Contents |
|--------|---------|----------|
| `main` | **Source + Specs** | Full Hydrograph corpus, engine source, specs |
| `feature/implement-migrations` | **Proof of concept** | + migrations, tests, passing results |

---

## Repository Structure

```
hydrograph-training/
├── source/                      # Hydrograph Java engine (runnable)
│   ├── hydrograph.engine/
│   │   ├── hydrograph.engine.core/         # Core engine
│   │   ├── hydrograph.engine.spark/        # Spark integration
│   │   ├── hydrograph.engine.transformation/
│   │   ├── hydrograph.engine.expression/
│   │   └── hydrograph.engine.command-line/ # CLI runner
│   ├── gradlew                  # Build script
│   └── build.gradle
├── corpus/
│   └── hydrograph/              # 105 XML job definitions
│       ├── Aggregate*.xml       # 7 aggregate examples
│       ├── Filter*.xml          # 5 filter examples
│       ├── Transform*.xml       # 5 transform examples
│       ├── Join*.xml            # Join examples
│       ├── Lookup*.xml          # Lookup/broadcast join
│       ├── *Input*.xml          # Input components
│       ├── *Output*.xml         # Output components
│       └── IntegrationTesting/  # 5 complex pipelines
├── testData/Input/              # 69 test data files
│   ├── *.txt                    # Delimited text
│   ├── *.parquet                # Parquet files
│   ├── *.avro                   # Avro files
│   └── schemes/                 # Mixed scheme data
├── specs/                       # Migration specifications
│   ├── COMPONENT-MAP.md         # Components → PySpark
│   ├── TYPE-MAP.md              # Java types → PySpark
│   └── EXPRESSION-MAP.md        # Expression translation
├── migrations/                  # (feature branch only)
├── tests/                       # (feature branch only)
├── Pipfile                      # Python deps
└── pom.xml                      # Java/Maven deps
```

---

## The Specs

### COMPONENT-MAP.md
Maps Hydrograph XML components to PySpark patterns:

| Hydrograph | PySpark |
|------------|---------|
| `it:textFileDelimited` | `spark.read.csv()` |
| `op:filter` | `.filter()` |
| `op:transform` | `.withColumn()` / `.select()` |
| `op:aggregate` | `.groupBy().agg()` |
| `op:join` | `.join()` |
| `spt:unionAll` | `.unionByName()` |

### TYPE-MAP.md
Maps Java types to PySpark types:

| Java | PySpark |
|------|---------|
| `java.lang.String` | `StringType()` |
| `java.lang.Integer` | `IntegerType()` |
| `java.util.Date` | `DateType()` |
| `java.math.BigDecimal` | `DecimalType(38, 10)` |

### EXPRESSION-MAP.md
Translates expressions:

| Hydrograph | PySpark |
|------------|---------|
| `AND` | `&` |
| `OR` | `\|` |
| `condition ? true : false` | `when(cond, true).otherwise(false)` |

---

## Workflow

```
1. Pick an XML from corpus/hydrograph/
2. Read the relevant specs
3. Write PySpark code to corpus/targets/
4. Test with data from testData/Input/
```

---

## Quick Start

### Build Hydrograph Engine (Java)
```bash
cd source
./gradlew build
```

### Using the Specs
```bash
# Read a source XML
cat corpus/hydrograph/FilterExample.xml

# Read the component spec
cat specs/COMPONENT-MAP.md

# Write your migration
# (see feature branch for examples)
```

### Running the Proof (feature branch)
```bash
git checkout feature/implement-migrations
pip install pyspark pytest
pytest tests/ -v
# 7 passed in 11.06s
```

---

## Test Results (Proven)

```
tests/test_delimited_input_output.py::test_delimited_input_output_syntax PASSED
tests/test_delimited_input_output.py::test_delimited_input_output_imports PASSED
tests/test_delimited_input_output.py::test_delimited_input_output_execution PASSED
tests/test_delimited_input_output.py::test_delimited_with_real_data PASSED
tests/test_filter_example.py::test_filter_example_syntax PASSED
tests/test_filter_example.py::test_filter_example_execution PASSED
tests/test_filter_example.py::test_filter_with_real_data PASSED

============================== 7 passed in 11.06s ==============================
```

---

## Source

- **Hydrograph engine**: 1312 Java source files from [BitwiseInc/Hydrograph](https://github.com/BitwiseInc/Hydrograph)
- **XML corpus**: 105 job definitions + 69 test data files

## License

Apache 2.0 (matches Hydrograph source)

---

## Summary

**Spec-driven development works.**

- Specs define rules (COMPONENT-MAP, TYPE-MAP, EXPRESSION-MAP)
- Humans/LLMs read specs → write code
- Tests prove correctness
- No generators needed - specs ARE the migration tool
