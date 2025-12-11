# Hydrograph to PySpark Migration Training

Spec-driven migration from Hydrograph ETL jobs to PySpark.

## Structure

```
hydrograph-training/
├── corpus/
│   └── hydrograph/          # 10 source XML files
├── specs/
│   ├── COMPONENT-MAP.md     # Component → PySpark patterns
│   ├── TYPE-MAP.md          # Java types → PySpark types
│   └── EXPRESSION-MAP.md    # Expression translation
└── README.md
```

## Workflow

**main branch:** Source XMLs + specs only (no code)

**feature branch:** Implementation + tests to prove specs work

## Quick Start

1. Read a source XML from `corpus/hydrograph/`
2. Apply specs from `specs/` to write PySpark
3. Test the result

## Specs

- **COMPONENT-MAP.md** - How each Hydrograph component type maps to PySpark
- **TYPE-MAP.md** - Java type to PySpark StructField mappings
- **EXPRESSION-MAP.md** - How to translate expressions (operators, functions, conditionals)

## License

Apache 2.0 (matches Hydrograph source)
