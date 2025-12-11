# Migration Guide

Complete guide to migrating Hydrograph XML jobs to PySpark.

## Understanding Hydrograph XML

### Structure

```xml
<graph xmlns:it="hydrograph/inputtypes"
       xmlns:op="hydrograph/operationtypes"
       xmlns:ot="hydrograph/outputtypes">

  <!-- 1. Inputs -->
  <inputs id="input1" xsi:type="it:textFileDelimited">...</inputs>

  <!-- 2. Operations -->
  <operations id="filter1" xsi:type="op:filter">...</operations>

  <!-- 3. Outputs -->
  <outputs id="output1" xsi:type="ot:textFileDelimited">...</outputs>
</graph>
```

### Namespace Prefixes

| Prefix | Meaning | Example |
|--------|---------|---------|
| `it:` | Input type | `it:textFileDelimited`, `it:parquetFile` |
| `op:` | Operation | `op:filter`, `op:transform`, `op:join` |
| `ot:` | Output type | `ot:textFileDelimited`, `ot:parquetFile` |
| `spt:` | Straight pull | `spt:unionAll`, `spt:clone` |

### Socket-Based DAG

Components connect via sockets:

```xml
<operations id="filter1">
  <inSocket fromComponentId="input1" fromSocketId="out0"/>
  <outSocket id="out0" type="out"/>
  <outSocket id="unused" type="unused"/>
</operations>
```

---

## Migration Patterns

### Pattern 1: Delimited Input/Output

**Hydrograph:**
```xml
<inputs id="input1" xsi:type="it:textFileDelimited">
  <path uri="data/input.csv"/>
  <delimiter value=","/>
  <quote value="&quot;"/>
  <hasHeader value="false"/>
  <schema>
    <field name="id" type="java.lang.Integer"/>
    <field name="name" type="java.lang.String"/>
  </schema>
</inputs>
```

**PySpark:**
```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
])

df_input1 = spark.read.csv(
    "data/input.csv",
    schema=schema,
    header=False,
    sep=",",
    quote='"'
)
```

### Pattern 2: Filter with Dual Output

**Hydrograph:**
```xml
<operations id="filter1" xsi:type="op:filter">
  <inSocket fromComponentId="input1" fromSocketId="out0"/>
  <outSocket id="out0" type="out"/>
  <outSocket id="unused" type="unused"/>
  <operation>
    <inputFields><field name="status"/></inputFields>
    <expression>status == "ACTIVE"</expression>
  </operation>
</operations>
```

**PySpark:**
```python
from pyspark.sql.functions import col

# out0 socket - matched rows
df_filter1_out = df_input1.filter(col("status") == "ACTIVE")

# unused socket - unmatched rows
df_filter1_unused = df_input1.filter(col("status") != "ACTIVE")
```

### Pattern 3: Transform

**Hydrograph:**
```xml
<operations id="transform1" xsi:type="op:transform">
  <inSocket fromComponentId="input1" fromSocketId="out0"/>
  <operation>
    <inputFields><field name="first_name"/><field name="last_name"/></inputFields>
    <outputFields><field name="full_name"/></outputFields>
    <expression>first_name + " " + last_name</expression>
  </operation>
</operations>
```

**PySpark:**
```python
from pyspark.sql.functions import concat, lit

df_transform1 = df_input1.withColumn(
    "full_name",
    concat(col("first_name"), lit(" "), col("last_name"))
)
```

### Pattern 4: Aggregate

**Hydrograph:**
```xml
<operations id="agg1" xsi:type="op:aggregate">
  <inSocket fromComponentId="input1" fromSocketId="out0"/>
  <primaryKeys><field name="department"/></primaryKeys>
  <operation>
    <inputFields><field name="salary"/></inputFields>
    <outputFields><field name="total_salary"/></outputFields>
    <accumulator>SUM</accumulator>
  </operation>
</operations>
```

**PySpark:**
```python
from pyspark.sql.functions import sum as spark_sum

df_agg1 = df_input1.groupBy("department").agg(
    spark_sum("salary").alias("total_salary")
)
```

### Pattern 5: Join

**Hydrograph:**
```xml
<operations id="join1" xsi:type="op:join">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <inSocket fromComponentId="input2" fromSocketId="out0" id="in1"/>
  <keys>
    <field name="id" inSocketId="in0"/>
    <field name="id" inSocketId="in1"/>
  </keys>
</operations>
```

**PySpark:**
```python
df_join1 = df_input1.join(df_input2, on="id", how="inner")
```

### Pattern 6: Lookup (Broadcast Join)

**Hydrograph:**
```xml
<operations id="lookup1" xsi:type="op:lookup">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="driver"/>
  <inSocket fromComponentId="lookup_table" fromSocketId="out0" id="lookup"/>
  <keys><field name="code"/></keys>
</operations>
```

**PySpark:**
```python
from pyspark.sql.functions import broadcast

df_lookup1 = df_input1.join(
    broadcast(df_lookup_table),
    on="code",
    how="left"
)
```

### Pattern 7: Union All

**Hydrograph:**
```xml
<straightPulls id="union1" xsi:type="spt:unionAll">
  <inSocket fromComponentId="input1" fromSocketId="out0"/>
  <inSocket fromComponentId="input2" fromSocketId="out0"/>
</straightPulls>
```

**PySpark:**
```python
df_union1 = df_input1.unionByName(df_input2, allowMissingColumns=True)
```

---

## Type Mapping Reference

| Java Type | PySpark Type |
|-----------|--------------|
| `java.lang.String` | `StringType()` |
| `java.lang.Integer` | `IntegerType()` |
| `java.lang.Long` | `LongType()` |
| `java.lang.Double` | `DoubleType()` |
| `java.lang.Float` | `FloatType()` |
| `java.lang.Boolean` | `BooleanType()` |
| `java.util.Date` | `DateType()` |
| `java.sql.Timestamp` | `TimestampType()` |
| `java.math.BigDecimal` | `DecimalType(38, 10)` |

---

## Expression Translation

| Hydrograph | PySpark |
|------------|---------|
| `AND` | `&` |
| `OR` | `\|` |
| `NOT` | `~` |
| `==` | `==` |
| `!=` | `!=` |
| `condition ? true : false` | `when(cond, true).otherwise(false)` |
| `SUBSTRING(f, 1, 5)` | `substring(col("f"), 1, 5)` |
| `CONCAT(a, b)` | `concat(col("a"), col("b"))` |
| `TRIM(f)` | `trim(col("f"))` |
| `UPPER(f)` | `upper(col("f"))` |
| `LOWER(f)` | `lower(col("f"))` |

---

## Testing Your Migration

```python
# tests/test_my_migration.py
import pytest
from pyspark.sql import SparkSession

def test_my_migration():
    spark = SparkSession.builder \
        .appName("test") \
        .master("local[1]") \
        .getOrCreate()

    try:
        # Load input
        df = spark.read.csv("testData/Input/myfile.txt", ...)

        # Apply transformation
        result = df.filter(...)

        # Assert
        assert result.count() == expected_count
    finally:
        spark.stop()
```

Run tests:
```bash
pytest tests/ -v
```

---

## Checklist

- [ ] Read source XML structure
- [ ] Identify all components (inputs, operations, outputs)
- [ ] Map namespace types to PySpark equivalents
- [ ] Trace socket connections for data flow
- [ ] Translate schema with correct types
- [ ] Convert expressions
- [ ] Handle dual-output operations (filter out/unused)
- [ ] Write integration test
- [ ] Verify with real data
