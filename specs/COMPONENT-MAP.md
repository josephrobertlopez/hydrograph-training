# Component Mapping Specification

## Overview

This spec defines how Hydrograph XML components map to PySpark code patterns.

---

## Input Components

### textFileDelimited → spark.read.csv()

**Hydrograph XML:**
```xml
<inputs id="input1" xsi:type="it:textFileDelimited">
  <outSocket id="out0">
    <schema name="outSchema">
      <field name="id" type="java.lang.String"/>
      <field name="name" type="java.lang.String"/>
    </schema>
  </outSocket>
  <path uri="data/input.csv"/>
  <delimiter value=","/>
  <hasHeader value="true"/>
  <charset value="UTF-8"/>
</inputs>
```

**PySpark:**
```python
df_input1 = spark.read.csv(
    "data/input.csv",
    header=True,
    sep=",",
    encoding="UTF-8",
    schema=StructType([
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
    ])
)
```

**Property Mapping:**
| Hydrograph Property | PySpark Parameter |
|---------------------|-------------------|
| `<path uri="..."/>` | First positional arg |
| `<delimiter value="..."/>` | `sep=` |
| `<hasHeader value="true"/>` | `header=True` |
| `<charset value="..."/>` | `encoding=` |
| `<safe value="..."/>` | `mode="PERMISSIVE"` if true |
| `<strict value="..."/>` | `mode="FAILFAST"` if true |

---

### textFileFixedWidth → spark.read.text() + substring

**Hydrograph XML:**
```xml
<inputs id="input1" xsi:type="it:textFileFixedWidth">
  <outSocket id="out0">
    <schema name="outSchema">
      <field name="f1" type="java.lang.String" length="3"/>
      <field name="f2" type="java.lang.String" length="5"/>
    </schema>
  </outSocket>
  <path uri="data/fixed.txt"/>
</inputs>
```

**PySpark:**
```python
df_raw = spark.read.text("data/fixed.txt")
df_input1 = df_raw.select(
    substring(col("value"), 1, 3).alias("f1"),
    substring(col("value"), 4, 5).alias("f2"),
)
```

---

### parquet → spark.read.parquet()

**Hydrograph XML:**
```xml
<inputs id="input1" xsi:type="it:parquet">
  <outSocket id="out0">
    <schema name="outSchema">
      <field name="id" type="java.lang.Integer"/>
    </schema>
  </outSocket>
  <path uri="data/input.parquet"/>
</inputs>
```

**PySpark:**
```python
df_input1 = spark.read.parquet("data/input.parquet")
```

---

## Operation Components

### filter → .filter()

**Hydrograph XML:**
```xml
<operations id="filter1" xsi:type="op:filter">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <operation id="op1" class="custom.FilterClass">
    <inputFields>
      <field name="amount" inSocketId="in0"/>
    </inputFields>
    <properties>
      <property name="threshold" value="1000"/>
    </properties>
  </operation>
  <outSocket id="out0" type="out">
    <copyOfInsocket inSocketId="in0"/>
  </outSocket>
  <outSocket id="unused0" type="unused">
    <copyOfInsocket inSocketId="in0"/>
  </outSocket>
</operations>
```

**PySpark:**
```python
# Main output (matching rows)
df_filter1 = df_input1.filter(col("amount") > 1000)

# Unused output (non-matching rows) - if needed
df_filter1_unused = df_input1.filter(~(col("amount") > 1000))
```

**Notes:**
- `type="out"` socket = rows passing filter
- `type="unused"` socket = rows failing filter
- Custom class logic must be translated to PySpark expression

---

### filter with expression → .filter(expr)

**Hydrograph XML:**
```xml
<operations id="filter1" xsi:type="op:filter">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <expression expr="amount > 1000 AND status == 'ACTIVE'" id="e1">
    <inputFields>
      <field name="amount" inSocketId="in0"/>
      <field name="status" inSocketId="in0"/>
    </inputFields>
  </expression>
  <outSocket id="out0" type="out">
    <copyOfInsocket inSocketId="in0"/>
  </outSocket>
</operations>
```

**PySpark:**
```python
df_filter1 = df_input1.filter(
    (col("amount") > 1000) & (col("status") == "ACTIVE")
)
```

---

### transform → .withColumn() / .select()

**Hydrograph XML:**
```xml
<operations id="transform1" xsi:type="op:transform">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <expression expr="StringFunctions.stringMatch(city,name)?true:false" id="e1">
    <inputFields>
      <field name="name" inSocketId="in0"/>
      <field name="city" inSocketId="in0"/>
    </inputFields>
    <outputFields>
      <field name="is_match" type="java.lang.Boolean"/>
    </outputFields>
  </expression>
  <outSocket id="out0">
    <passThroughField name="id" inSocketId="in0"/>
    <mapField sourceName="city" name="location" inSocketId="in0"/>
    <expressionField name="is_match" expressionId="e1"/>
  </outSocket>
</operations>
```

**PySpark:**
```python
df_transform1 = df_input1.select(
    col("id"),                                    # passThroughField
    col("city").alias("location"),                # mapField
    (col("city") == col("name")).alias("is_match") # expressionField
)
```

**Field Mapping Types:**
| Hydrograph | PySpark |
|------------|---------|
| `<passThroughField name="x"/>` | `col("x")` |
| `<mapField sourceName="x" name="y"/>` | `col("x").alias("y")` |
| `<expressionField name="x" expressionId="e1"/>` | Translated expression `.alias("x")` |
| `<operationField name="x" operationId="op1"/>` | Custom UDF result `.alias("x")` |

---

### aggregate → .groupBy().agg()

**Hydrograph XML:**
```xml
<operations id="agg1" xsi:type="op:aggregate">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <operation id="op1" class="hydrograph.engine.transformation.userfunctions.aggregate.Sum">
    <inputFields>
      <field name="amount" inSocketId="in0"/>
    </inputFields>
    <outputFields>
      <field name="total_amount" type="java.math.BigDecimal"/>
    </outputFields>
  </operation>
  <primaryKeys>
    <field name="category"/>
  </primaryKeys>
  <outSocket id="out0">
    <passThroughField name="category" inSocketId="in0"/>
    <operationField name="total_amount" operationId="op1"/>
  </outSocket>
</operations>
```

**PySpark:**
```python
from pyspark.sql.functions import sum as spark_sum

df_agg1 = df_input1.groupBy("category").agg(
    spark_sum("amount").alias("total_amount")
)
```

**Aggregate Functions:**
| Hydrograph Class | PySpark Function |
|------------------|------------------|
| `...aggregate.Sum` | `spark_sum()` |
| `...aggregate.Count` | `count()` |
| `...aggregate.Average` | `avg()` |
| `...aggregate.Min` | `spark_min()` |
| `...aggregate.Max` | `spark_max()` |
| `...aggregate.First` | `first()` |
| `...aggregate.Last` | `last()` |

---

### join → .join()

**Hydrograph XML:**
```xml
<operations id="join1" xsi:type="op:join">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <inSocket fromComponentId="input2" fromSocketId="out0" id="in1"/>
  <outSocket id="out0" type="out">
    <mapField sourceName="id" name="id" inSocketId="in0"/>
    <mapField sourceName="name" name="name" inSocketId="in1"/>
  </outSocket>
  <keys inSocketId="in0">
    <field name="id"/>
  </keys>
  <keys inSocketId="in1">
    <field name="id"/>
  </keys>
</operations>
```

**PySpark:**
```python
df_join1 = df_input1.join(
    df_input2,
    df_input1["id"] == df_input2["id"],
    "inner"
).select(
    df_input1["id"],
    df_input2["name"]
)
```

**Join Types (from recordRequired):**
| in0 required | in1 required | Join Type |
|--------------|--------------|-----------|
| true | true | inner |
| true | false | left |
| false | true | right |
| false | false | outer |

---

### lookup → broadcast() + .join()

**Hydrograph XML:**
```xml
<operations id="lookup1" xsi:type="op:lookup">
  <inSocket fromComponentId="facts" fromSocketId="out0" id="driver"/>
  <inSocket fromComponentId="dim" fromSocketId="out0" id="lookup"/>
  <outSocket id="out0" type="out">
    <passThroughField name="*" inSocketId="driver"/>
    <mapField sourceName="name" name="customer_name" inSocketId="lookup"/>
  </outSocket>
  <keys inSocketId="driver">
    <field name="customer_id"/>
  </keys>
  <keys inSocketId="lookup">
    <field name="id"/>
  </keys>
</operations>
```

**PySpark:**
```python
from pyspark.sql.functions import broadcast

df_lookup1 = df_facts.join(
    broadcast(df_dim),
    df_facts["customer_id"] == df_dim["id"],
    "left"
).select(
    df_facts["*"],
    df_dim["name"].alias("customer_name")
)
```

**Notes:**
- Lookup always uses broadcast (assumes small dimension table)
- Driver socket = large fact table
- Lookup socket = small dimension table

---

## StraightPull Components

### clone → DataFrame reuse

**Hydrograph XML:**
```xml
<straightPulls id="clone1" xsi:type="spt:clone">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <outSocket id="out0">
    <copyOfInsocket inSocketId="in0"/>
  </outSocket>
  <outSocket id="out1">
    <copyOfInsocket inSocketId="in0"/>
  </outSocket>
</straightPulls>
```

**PySpark:**
```python
# Clone is implicit - just reuse the DataFrame
df_clone1_out0 = df_input1  # First downstream
df_clone1_out1 = df_input1  # Second downstream

# Or if caching needed for performance:
df_input1.cache()
```

---

### unionAll → .unionByName()

**Hydrograph XML:**
```xml
<straightPulls id="union1" xsi:type="spt:unionAll">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <inSocket fromComponentId="input2" fromSocketId="out0" id="in1"/>
  <outSocket id="out0">
    <copyOfInsocket inSocketId="in0"/>
  </outSocket>
</straightPulls>
```

**PySpark:**
```python
df_union1 = df_input1.unionByName(df_input2, allowMissingColumns=True)
```

---

### removeDups → .dropDuplicates()

**Hydrograph XML:**
```xml
<straightPulls id="dedup1" xsi:type="spt:removeDups">
  <inSocket fromComponentId="input1" fromSocketId="out0" id="in0"/>
  <outSocket id="out0" type="out">
    <copyOfInsocket inSocketId="in0"/>
  </outSocket>
  <keep value="first"/>
  <primaryKeys>
    <field name="id"/>
  </primaryKeys>
</straightPulls>
```

**PySpark:**
```python
df_dedup1 = df_input1.dropDuplicates(["id"])
```

**Notes:**
- `<keep value="first"/>` = first occurrence (default in Spark)
- `<keep value="last"/>` = requires window function

---

## Output Components

### textFileDelimited → .write.csv()

**Hydrograph XML:**
```xml
<outputs id="output1" xsi:type="ot:textFileDelimited">
  <inSocket fromComponentId="transform1" fromSocketId="out0" id="in0">
    <schema name="outSchema">
      <field name="id" type="java.lang.String"/>
      <field name="name" type="java.lang.String"/>
    </schema>
  </inSocket>
  <path uri="data/output"/>
  <delimiter value=","/>
  <hasHeader value="true"/>
  <overWrite value="true"/>
</outputs>
```

**PySpark:**
```python
df_transform1.write.csv(
    "data/output",
    header=True,
    sep=",",
    mode="overwrite"  # from overWrite=true
)
```

---

### parquet → .write.parquet()

**Hydrograph XML:**
```xml
<outputs id="output1" xsi:type="ot:parquet">
  <inSocket fromComponentId="transform1" fromSocketId="out0" id="in0"/>
  <path uri="data/output.parquet"/>
  <overWrite value="true"/>
</outputs>
```

**PySpark:**
```python
df_transform1.write.parquet(
    "data/output.parquet",
    mode="overwrite"
)
```

---

## Summary Table

| Hydrograph Type | PySpark Pattern |
|-----------------|-----------------|
| `it:textFileDelimited` | `spark.read.csv()` |
| `it:textFileFixedWidth` | `spark.read.text()` + `substring()` |
| `it:parquet` | `spark.read.parquet()` |
| `it:avro` | `spark.read.format("avro")` |
| `op:filter` | `.filter()` |
| `op:transform` | `.select()` / `.withColumn()` |
| `op:aggregate` | `.groupBy().agg()` |
| `op:join` | `.join()` |
| `op:lookup` | `broadcast()` + `.join()` |
| `spt:clone` | DataFrame reuse / `.cache()` |
| `spt:unionAll` | `.unionByName()` |
| `spt:removeDups` | `.dropDuplicates()` |
| `ot:textFileDelimited` | `.write.csv()` |
| `ot:parquet` | `.write.parquet()` |
