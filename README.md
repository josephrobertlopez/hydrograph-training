# Hydrograph → PySpark Migration Training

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
| `main` | **Source + Specs only** | Hydrograph XMLs, migration specs |
| `feature/implement-migrations` | **Proof of concept** | + migrations, tests, passing results |

### Why Two Branches?

- **main** = The training material (specs + examples)
- **feature branch** = Proof that specs produce working code

This separation ensures specs remain the single source of truth.

---

## Repository Structure

### main branch (specs only)
```
hydrograph-training/
├── corpus/
│   └── hydrograph/           # 10 source XML files
│       ├── DelimitedInputAndOutput.xml
│       ├── FilterExample.xml
│       ├── TransformExample.xml
│       ├── AggregateSimpleExample.xml
│       ├── Joinexample.xml
│       └── ...
├── specs/
│   ├── COMPONENT-MAP.md      # Hydrograph → PySpark patterns
│   ├── TYPE-MAP.md           # Java types → PySpark types
│   └── EXPRESSION-MAP.md     # Expression translation rules
└── README.md
```

### feature/implement-migrations (proof)
```
hydrograph-training/
├── corpus/hydrograph/        # Same 10 XMLs
├── specs/                    # Same 3 spec files
├── migrations/               # PySpark code written from specs
│   ├── delimited_input_output.py
│   └── filter_example.py
├── tests/                    # Spark integration tests
│   ├── test_delimited_input_output.py
│   └── test_filter_example.py
├── testData/                 # Sample input files
├── Pipfile                   # Python dependencies
└── pom.xml                   # Java/Maven dependencies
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
| `SUBSTRING(f, 1, 5)` | `substring(col("f"), 1, 5)` |

---

## Workflow

### 1. Read Source XML
```xml
<inputs id="input1" xsi:type="it:textFileDelimited">
  <path uri="data/input.csv"/>
  <delimiter value=","/>
</inputs>
```

### 2. Apply Specs
Look up `it:textFileDelimited` in COMPONENT-MAP.md → `spark.read.csv()`

### 3. Write PySpark
```python
df_input1 = spark.read.csv("data/input.csv", sep=",")
```

### 4. Test
```bash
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

### What Tests Prove

| Test | Proves |
|------|--------|
| `*_syntax` | Migration code is valid Python |
| `*_execution` | Spark runs, processes data correctly |
| `*_real_data` | Works with actual test files |
| `filter_*` | Filter splits rows correctly (3 matched, 2 unmatched) |

---

## Quick Start

### Using the Specs (main branch)
```bash
git checkout main
# Read specs/COMPONENT-MAP.md
# Read corpus/hydrograph/FilterExample.xml
# Write your own PySpark migration
```

### Running the Proof (feature branch)
```bash
git checkout feature/implement-migrations
pip install pyspark pytest
pytest tests/ -v
```

---

## Dependencies

### Python (Pipfile)
```
pyspark >= 3.4.0
pytest >= 7.0.0
```

### Java (pom.xml)
```xml
<dependency>
    <groupId>org.apache.spark</groupId>
    <artifactId>spark-sql_2.12</artifactId>
    <version>3.4.1</version>
</dependency>
```

---

## Coverage

### Migrated (2/10)
- [x] DelimitedInputAndOutput.xml
- [x] FilterExample.xml

### Remaining (8/10)
- [ ] FilterExampleWithExpr.xml
- [ ] TransformExample.xml
- [ ] AggregateSimpleExample.xml
- [ ] Joinexample.xml
- [ ] lookupexample.xml
- [ ] UnionAllExample.xml
- [ ] Clone.xml
- [ ] AllComponents.xml

---

## License

Apache 2.0 (matches Hydrograph source)

---

## Summary

**Spec-driven development works.**

- Specs define rules (COMPONENT-MAP, TYPE-MAP, EXPRESSION-MAP)
- Humans/LLMs read specs → write code
- Tests prove correctness
- No generators needed - specs ARE the migration tool
