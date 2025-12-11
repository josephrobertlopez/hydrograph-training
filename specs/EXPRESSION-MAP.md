# Expression Mapping Specification

## Overview

This spec defines how Hydrograph expressions translate to PySpark expressions.

---

## Operator Translation

### Comparison Operators

| Hydrograph | PySpark |
|------------|---------|
| `==` | `==` |
| `!=` | `!=` |
| `<>` | `!=` |
| `>` | `>` |
| `<` | `<` |
| `>=` | `>=` |
| `<=` | `<=` |

### Logical Operators

| Hydrograph | PySpark |
|------------|---------|
| `AND` | `&` |
| `OR` | `\|` |
| `NOT` | `~` |

**Important:** PySpark requires parentheses around each operand:

```python
# Hydrograph: amount > 1000 AND status == 'ACTIVE'
# PySpark:
(col("amount") > 1000) & (col("status") == "ACTIVE")
```

---

## Conditional Expressions

### Java Ternary → when/otherwise

**Hydrograph:**
```
condition ? trueValue : falseValue
```

**PySpark:**
```python
when(condition, trueValue).otherwise(falseValue)
```

**Example:**
```
# Hydrograph: amount > 1000 ? "HIGH" : "LOW"
# PySpark:
when(col("amount") > 1000, "HIGH").otherwise("LOW")
```

---

### Nested Ternary

**Hydrograph:**
```
amount > 10000 ? "HIGH" : (amount > 5000 ? "MEDIUM" : "LOW")
```

**PySpark:**
```python
when(col("amount") > 10000, "HIGH") \
    .when(col("amount") > 5000, "MEDIUM") \
    .otherwise("LOW")
```

---

### IF Function (if present)

**Hydrograph:**
```
IF(condition, trueValue, falseValue)
```

**PySpark:**
```python
when(condition, trueValue).otherwise(falseValue)
```

---

## String Functions

### StringFunctions.stringMatch()

**Hydrograph:**
```
StringFunctions.stringMatch(field1, field2)
```

**PySpark:**
```python
col("field1") == col("field2")
# Or for pattern matching:
col("field1").like(col("field2"))
```

---

### SUBSTRING

**Hydrograph:**
```
SUBSTRING(field, start, length)
```

**PySpark:**
```python
from pyspark.sql.functions import substring
substring(col("field"), start, length)
```

**Note:** Hydrograph uses 1-based indexing, same as PySpark.

---

### CONCAT

**Hydrograph:**
```
CONCAT(field1, field2)
CONCAT(field1, "-", field2)
```

**PySpark:**
```python
from pyspark.sql.functions import concat, lit
concat(col("field1"), col("field2"))
concat(col("field1"), lit("-"), col("field2"))
```

---

### TRIM / LTRIM / RTRIM

**Hydrograph:**
```
TRIM(field)
LTRIM(field)
RTRIM(field)
```

**PySpark:**
```python
from pyspark.sql.functions import trim, ltrim, rtrim
trim(col("field"))
ltrim(col("field"))
rtrim(col("field"))
```

---

### UPPER / LOWER

**Hydrograph:**
```
UPPER(field)
LOWER(field)
```

**PySpark:**
```python
from pyspark.sql.functions import upper, lower
upper(col("field"))
lower(col("field"))
```

---

### LENGTH

**Hydrograph:**
```
LENGTH(field)
StringFunctions.stringLength(field)
```

**PySpark:**
```python
from pyspark.sql.functions import length
length(col("field"))
```

---

### REPLACE

**Hydrograph:**
```
REPLACE(field, "old", "new")
```

**PySpark:**
```python
from pyspark.sql.functions import regexp_replace
regexp_replace(col("field"), "old", "new")
```

---

## Numeric Functions

### ROUND

**Hydrograph:**
```
ROUND(field, decimals)
```

**PySpark:**
```python
from pyspark.sql.functions import round as spark_round
spark_round(col("field"), decimals)
```

---

### ABS

**Hydrograph:**
```
ABS(field)
```

**PySpark:**
```python
from pyspark.sql.functions import abs as spark_abs
spark_abs(col("field"))
```

---

### FLOOR / CEIL

**Hydrograph:**
```
FLOOR(field)
CEIL(field)
```

**PySpark:**
```python
from pyspark.sql.functions import floor, ceil
floor(col("field"))
ceil(col("field"))
```

---

## Date Functions

### CURRENT_DATE

**Hydrograph:**
```
CURRENT_DATE()
```

**PySpark:**
```python
from pyspark.sql.functions import current_date
current_date()
```

---

### DATE_FORMAT

**Hydrograph:**
```
DATE_FORMAT(field, "yyyy-MM-dd")
```

**PySpark:**
```python
from pyspark.sql.functions import date_format
date_format(col("field"), "yyyy-MM-dd")
```

---

### DATEDIFF

**Hydrograph:**
```
DATEDIFF(date1, date2)
```

**PySpark:**
```python
from pyspark.sql.functions import datediff
datediff(col("date1"), col("date2"))
```

---

## Null Handling

### COALESCE

**Hydrograph:**
```
COALESCE(field1, field2, defaultValue)
```

**PySpark:**
```python
from pyspark.sql.functions import coalesce, lit
coalesce(col("field1"), col("field2"), lit(defaultValue))
```

---

### ISNULL / ISNOTNULL

**Hydrograph:**
```
ISNULL(field)
ISNOTNULL(field)
```

**PySpark:**
```python
col("field").isNull()
col("field").isNotNull()
```

---

## Complex Expression Example

**Hydrograph:**
```
StringFunctions.stringMatch(city, name) ?
    (amount > 1000 ? "HIGH_MATCH" : "LOW_MATCH") :
    "NO_MATCH"
```

**PySpark:**
```python
when(
    col("city") == col("name"),
    when(col("amount") > 1000, "HIGH_MATCH").otherwise("LOW_MATCH")
).otherwise("NO_MATCH")
```

---

## Field References

### Simple Field

**Hydrograph:**
```
fieldName
```

**PySpark:**
```python
col("fieldName")
```

---

### Field from Specific Socket

**Hydrograph (in join/lookup):**
```xml
<field name="id" inSocketId="in0"/>
```

**PySpark:**
```python
df_left["id"]  # Reference specific DataFrame
```

---

## Literal Values

### String Literal

**Hydrograph:**
```
"value"
'value'
```

**PySpark:**
```python
from pyspark.sql.functions import lit
lit("value")
```

---

### Numeric Literal

**Hydrograph:**
```
100
3.14
```

**PySpark:**
```python
lit(100)
lit(3.14)
```

---

## Required Imports Summary

```python
from pyspark.sql.functions import (
    col, lit, when,
    # String functions
    concat, substring, trim, ltrim, rtrim, upper, lower, length, regexp_replace,
    # Numeric functions
    round as spark_round, abs as spark_abs, floor, ceil,
    # Date functions
    current_date, date_format, datediff,
    # Null handling
    coalesce,
    # Aggregate (aliased to avoid builtin conflicts)
    sum as spark_sum, min as spark_min, max as spark_max, count, avg, first, last
)
```
