# Migration Specifications

These specs define how to migrate Hydrograph ETL jobs to PySpark.

## Specs

| Spec | Purpose |
|------|---------|
| [COMPONENT-MAP.md](COMPONENT-MAP.md) | How Hydrograph components map to PySpark patterns |
| [TYPE-MAP.md](TYPE-MAP.md) | Java types to PySpark types |
| [EXPRESSION-MAP.md](EXPRESSION-MAP.md) | Expression translation rules |

## Usage

1. Read the source Hydrograph XML from `corpus/hydrograph/`
2. Identify component types (inputs, operations, outputs, straightPulls)
3. Apply mappings from these specs to write PySpark code
4. Test the generated code

## Migration Workflow

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│ Hydrograph XML  │────▶│ Read Specs      │────▶│ Write PySpark   │
│ (corpus/)       │     │ (this folder)   │     │ (tests verify)  │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

## Corpus Files

The `corpus/hydrograph/` folder contains 10 representative XMLs:

| File | Components | Purpose |
|------|------------|---------|
| `DelimitedInputAndOutput.xml` | input → output | Baseline I/O |
| `FilterExample.xml` | input → filter → output | Basic filtering |
| `FilterExampleWithExpr.xml` | input → filter(expr) → output | Expression-based filter |
| `TransformExample.xml` | input → transform → output | Field transformations |
| `AggregateSimpleExample.xml` | input → aggregate → output | Grouping/aggregation |
| `Joinexample.xml` | 3 inputs → join → outputs | Multi-way join |
| `lookupexample.xml` | input + dim → lookup → output | Broadcast join pattern |
| `UnionAllExample.xml` | inputs → union → output | Merging streams |
| `Clone.xml` | input → clone → outputs | Fan-out pattern |
| `AllComponents.xml` | Complex pipeline | Multiple component types |
