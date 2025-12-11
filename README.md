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
| `main` | **Source + Specs** | Full Hydrograph corpus, specs, test data |
| `feature/implement-migrations` | **Proof of concept** | + migrations, tests, passing results |

---

## Corpus

### Hydrograph XML Jobs (105 files)
```
corpus/hydrograph/
├── Aggregate*.xml          # 7 aggregate examples
├── Filter*.xml             # 5 filter examples
├── Transform*.xml          # 5 transform examples
├── Join*.xml               # Join examples
├── Lookup*.xml             # Lookup/broadcast join examples
├── *Input*.xml             # Input components (CSV, Parquet, Avro, JDBC)
├── *Output*.xml            # Output components
├── IntegrationTesting/     # 5 complex pipeline tests
└── ...
```

### Test Data (69 files)
```
testData/Input/
├── *.txt                   # Delimited text files
├── *.parquet               # Parquet files
├── *.avro                  # Avro files
├── schemes/                # Mixed scheme test data
└── ...
```

### Target Migrations
```
corpus/targets/             # PySpark outputs go here
```

---

## Specs

| Spec | Purpose |
|------|---------|
| [COMPONENT-MAP.md](specs/COMPONENT-MAP.md) | Hydrograph components → PySpark patterns |
| [TYPE-MAP.md](specs/TYPE-MAP.md) | Java types → PySpark types |
| [EXPRESSION-MAP.md](specs/EXPRESSION-MAP.md) | Expression translation rules |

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

### Using the Specs
```bash
# Read a source XML
cat corpus/hydrograph/FilterExample.xml

# Read the component spec
cat specs/COMPONENT-MAP.md

# Write your migration
# (see feature branch for examples)
```

### Running the Proof
```bash
git checkout feature/implement-migrations
pip install pyspark pytest
pytest tests/ -v
# 7 passed in 11.06s
```

---

## Source

Hydrograph corpus from [github.com/BitwiseInc/Hydrograph](https://github.com/BitwiseInc/Hydrograph)

## License

Apache 2.0 (matches Hydrograph source)
