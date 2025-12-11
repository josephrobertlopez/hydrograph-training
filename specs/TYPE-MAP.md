# Type Mapping Specification

## Overview

This spec defines how Java types in Hydrograph schemas map to PySpark types.

---

## Type Mapping Table

| Java Type | PySpark Type | Import |
|-----------|--------------|--------|
| `java.lang.String` | `StringType()` | `from pyspark.sql.types import StringType` |
| `java.lang.Integer` | `IntegerType()` | `from pyspark.sql.types import IntegerType` |
| `java.lang.Long` | `LongType()` | `from pyspark.sql.types import LongType` |
| `java.lang.Short` | `ShortType()` | `from pyspark.sql.types import ShortType` |
| `java.lang.Double` | `DoubleType()` | `from pyspark.sql.types import DoubleType` |
| `java.lang.Float` | `FloatType()` | `from pyspark.sql.types import FloatType` |
| `java.lang.Boolean` | `BooleanType()` | `from pyspark.sql.types import BooleanType` |
| `java.math.BigDecimal` | `DecimalType(38, 10)` | `from pyspark.sql.types import DecimalType` |
| `java.util.Date` | `DateType()` | `from pyspark.sql.types import DateType` |
| `java.sql.Timestamp` | `TimestampType()` | `from pyspark.sql.types import TimestampType` |
| `java.lang.Byte` | `ByteType()` | `from pyspark.sql.types import ByteType` |

---

## Schema Translation

### Hydrograph Schema

```xml
<schema name="outSchema">
  <field name="id" type="java.lang.Integer"/>
  <field name="name" type="java.lang.String"/>
  <field name="amount" type="java.math.BigDecimal" precision="10" scale="2"/>
  <field name="created_date" type="java.util.Date" format="yyyy-MM-dd"/>
  <field name="is_active" type="java.lang.Boolean"/>
</schema>
```

### PySpark StructType

```python
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, DecimalType, DateType, BooleanType
)

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("amount", DecimalType(10, 2), True),
    StructField("created_date", DateType(), True),
    StructField("is_active", BooleanType(), True),
])
```

---

## Special Cases

### BigDecimal Precision/Scale

**Hydrograph:**
```xml
<field name="amount" type="java.math.BigDecimal" precision="18" scale="4"/>
```

**PySpark:**
```python
StructField("amount", DecimalType(18, 4), True)
```

**Default if not specified:** `DecimalType(38, 10)`

---

### Date Format Handling

**Hydrograph:**
```xml
<field name="txn_date" type="java.util.Date" format="yyyy-MM-dd"/>
```

**PySpark (when reading CSV):**
```python
spark.read.csv(
    "data.csv",
    schema=schema,
    dateFormat="yyyy-MM-dd"
)
```

**Common Formats:**
| Format | Example |
|--------|---------|
| `yyyy-MM-dd` | 2024-01-15 |
| `MM/dd/yyyy` | 01/15/2024 |
| `yyyyMMdd` | 20240115 |
| `yyyy-MM-dd HH:mm:ss` | 2024-01-15 14:30:00 |

---

### Fixed Width Field Length

**Hydrograph:**
```xml
<field name="code" type="java.lang.String" length="5"/>
```

**PySpark:**
- Type is still `StringType()`
- Length used for fixed-width parsing with `substring()`

```python
substring(col("value"), start_pos, 5).alias("code")
```

---

## Nullable Handling

- All Hydrograph fields are nullable by default
- PySpark `StructField` third parameter is `nullable` (default `True`)
- Use `True` unless schema explicitly indicates non-null

```python
StructField("id", IntegerType(), True)   # nullable
StructField("id", IntegerType(), False)  # not nullable (rare)
```

---

## Type Casting in Expressions

When expressions produce new fields, map output type:

**Hydrograph:**
```xml
<outputFields>
  <field name="total" type="java.math.BigDecimal"/>
</outputFields>
```

**PySpark:**
```python
expr_result.cast(DecimalType(38, 10)).alias("total")
```
