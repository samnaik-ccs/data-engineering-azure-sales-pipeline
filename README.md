# Sales Data Pipeline on Azure: Databricks, Delta Lake, and Synapse

> The Azure resources for this project were removed when my trial ended. This repo documents the design, key code, validation and lessons learned.

An end-to-end batch pipeline that takes raw sales CSV files in Azure Data Lake Storage, cleans and validates them in Azure Databricks, models them as a star schema in Delta Lake, and loads that model into an Azure Synapse Analytics dedicated SQL pool. Every run's data quality results are kept as an audit history.

![Azure](https://img.shields.io/badge/Azure-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![SQL](https://img.shields.io/badge/T--SQL-CC2927?logo=microsoftsqlserver&logoColor=white)

---

## Contents

- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Data](#data)
- [Pipeline steps](#pipeline-steps)
- [Data model](#data-model)
- [Data quality](#data-quality)
- [Incremental loading](#incremental-loading)
- [How to run it](#how-to-run-it)
- [Challenges and what I learned](#challenges-and-what-i-learned)
- [Limitations and next steps](#limitations-and-next-steps)

---

## Architecture

```mermaid
flowchart LR
    subgraph ADLS["Azure Data Lake Storage Gen2 (container: sales-data)"]
        RAW["Raw (bronze)<br/>raw/*.csv"]
        PROC["Processed (silver)<br/>processed/delta/"]
        GOLD["Gold<br/>gold/DimCustomer<br/>gold/DimProduct<br/>gold/FactSales"]
        AUDIT["Audit<br/>processed/audit/dq_results"]
    end

    DBX["Azure Databricks<br/>PySpark notebooks<br/>(serverless compute)"]
    SYN["Azure Synapse Analytics<br/>Dedicated SQL pool<br/>schema: gold"]

    RAW -->|read| DBX
    DBX -->|clean & validate| PROC
    DBX -->|surrogate keys, star schema| GOLD
    GOLD -->|append via sqlserver connector| SYN
    SYN -->|7 data quality checks| DBX
    DBX -->|PASS / FAIL per check| AUDIT
```

The lake follows a medallion layout. Raw CSVs land unchanged, cleaned and validated data is stored as Delta in the processed layer, and the analysis-ready star schema lives in gold. Synapse is the serving layer for SQL and BI tools.

Databricks reaches storage through **Unity Catalog** with an Azure managed identity, so no storage account keys or SAS tokens are stored in notebooks.

---

## Tech stack

| Area | Tools |
| --- | --- |
| Storage | Azure Data Lake Storage Gen2 (hierarchical namespace) |
| Processing | Azure Databricks, PySpark, serverless compute |
| Table format | Delta Lake |
| Governance and access | Unity Catalog: storage credential, external location, volume; Access Connector for Azure Databricks (managed identity) |
| Warehouse | Azure Synapse Analytics dedicated SQL pool (T-SQL) |
| Data modelling | Star schema with surrogate keys |

---

## Data

Three CSV files form the source system.

| File | Rows | Columns |
| --- | --- | --- |
| `sales.csv` | 20 | `sale_id`, `sale_date`, `customer_id`, `product_id`, `quantity`, `unit_price` |
| `customers.csv` | 10 | `customer_id`, `customer_name`, `email`, `city`, `state`, `country`, `signup_date` |
| `products.csv` | 10 | `product_id`, `product_name`, `category`, `unit_price`, `brand` |

The dataset is deliberately small so the pipeline logic is easy to follow and verify by hand.

---

## Pipeline steps

### 1. Ingest

Raw files are read through a Unity Catalog volume that points at the `raw` folder.

```python
df_sales = spark.read.csv(
    "/Volumes/<catalog>/<schema>/raw_files/sales.csv",
    header=True, inferSchema=True
)
```

### 2. Clean and validate sales

- Convert `sale_date` from text (`M/d/yyyy`) to a real date.
- Calculate `total_amount = quantity * unit_price`, rounded to 2 decimals.
- Split rows into valid and rejected sets. A row is valid only when `quantity` is present and greater than 0, and both `customer_id` and `product_id` are present.

```python
is_valid = (
    col("quantity").isNotNull() & (col("quantity") > 0) &
    col("customer_id").isNotNull() &
    col("product_id").isNotNull()
)

df_valid   = df_sales.filter(is_valid)
df_invalid = df_sales.filter(~is_valid)
```

Nulls are handled explicitly, because a filter such as `quantity <= 0` silently skips rows where `quantity` is null.

### 3. Build the dimensions

Customers and products are checked for duplicate IDs, fully duplicated rows, and nulls per column. Each then gets a surrogate key.

```python
df_customers = df_customers.withColumn(
    "CustomerKey", row_number().over(Window.orderBy("customer_id"))
)
```

### 4. Build the fact table

Cleaned sales are left-joined to each dimension on the source ID to pick up `CustomerKey` and `ProductKey`. Left joins keep any sale with an unknown customer or product so a check can catch it, instead of silently dropping it.

```python
fact_sales = (
    df_sales
    .join(df_customers.select("customer_id", "CustomerKey"), "customer_id", "left")
    .join(df_products.select("product_id", "ProductKey"), "product_id", "left")
    .select("sale_id", "sale_date", "CustomerKey", "ProductKey",
            "quantity", "unit_price", "total_amount")
)
```

### 5. Write the gold layer

The two dimensions and the fact table are written as Delta tables under `gold/` and read back to confirm row counts.

### 6. Load Synapse

Each gold table is appended into a pre-created table in the dedicated SQL pool, dimensions first. Serverless Databricks compute blocks generic JDBC writes, so the load uses the `sqlserver` connector.

```python
(df.write.format("sqlserver")
    .mode("append")
    .option("host", "<workspace>.sql.azuresynapse.net")
    .option("port", "1433")
    .option("database", "<dedicated_pool_name>")
    .option("dbtable", "gold.FactSales")
    .option("user", dbutils.secrets.get("<scope>", "sql-user"))
    .option("password", dbutils.secrets.get("<scope>", "sql-password"))
    .save())
```

`append` is used instead of `overwrite` because overwrite would drop and recreate the tables and lose their distribution and index settings.

---

## Data model

```mermaid
erDiagram
    DimCustomer ||--o{ FactSales : "CustomerKey"
    DimProduct  ||--o{ FactSales : "ProductKey"

    DimCustomer {
        int CustomerKey PK
        int customer_id
        nvarchar customer_name
        nvarchar email
        nvarchar city
        nvarchar state
        nvarchar country
        date signup_date
    }
    DimProduct {
        int ProductKey PK
        int product_id
        nvarchar product_name
        nvarchar category
        decimal unit_price
        nvarchar brand
    }
    FactSales {
        int sale_id
        date sale_date
        int CustomerKey FK
        int ProductKey FK
        int quantity
        decimal unit_price
        decimal total_amount
    }
```

### Synapse table design

| Table | Distribution | Storage | Reason |
| --- | --- | --- | --- |
| `DimCustomer` | `REPLICATE` | Clustered index | Small table copied to every node, so joins need no data movement |
| `DimProduct` | `REPLICATE` | Clustered index | Same as above |
| `FactSales` | `HASH(CustomerKey)` | Clustered columnstore index | Rows spread across nodes; columnar storage suits aggregations |

```sql
CREATE TABLE gold.FactSales
(
    sale_id        INT            NOT NULL,
    sale_date      DATE           NOT NULL,
    CustomerKey    INT            NOT NULL,
    ProductKey     INT            NOT NULL,
    quantity       INT            NOT NULL,
    unit_price     DECIMAL(10,2)  NOT NULL,
    total_amount   DECIMAL(18,2)  NOT NULL
)
WITH
(
    DISTRIBUTION = HASH(CustomerKey),
    CLUSTERED COLUMNSTORE INDEX
);
```

At this data volume these settings make no measurable difference. They are the patterns a production-sized fact table and dimensions would use.

---

## Data quality

A validation notebook reads the three tables back from Synapse and runs seven checks. Each check counts bad rows, and zero is a pass.

| Check | What it catches |
| --- | --- |
| Duplicate `CustomerKey` in `DimCustomer` | Repeated keys that would multiply fact rows in joins |
| Duplicate `ProductKey` in `DimProduct` | Same as above |
| Duplicate `sale_id` in `FactSales` | A sale counted twice, for example from a double load |
| Orphan `CustomerKey` in `FactSales` | Sales pointing to a missing customer |
| Orphan `ProductKey` in `FactSales` | Sales pointing to a missing product |
| `quantity <= 0` in `FactSales` | Invalid quantities that slipped past cleaning |
| `total_amount` mismatch | Amounts that do not equal `quantity * unit_price` |

The orphan-key checks matter because a Synapse dedicated SQL pool **does not enforce foreign keys**.

Results are collected into a DataFrame with a PASS or FAIL per check and an overall status:

```python
dq_df = spark.createDataFrame(
    [(name, failed, "PASS" if failed == 0 else "FAIL") for name, failed in checks],
    ["check_name", "failed_rows", "status"]
)

overall_status = "PASS" if dq_df.filter("status = 'FAIL'").count() == 0 else "FAIL"
```

Each run is stamped with `run_timestamp` and `pipeline_name` and appended to a Delta audit table, so the history shows when a check started failing.

Additional validation performed during development:

- Round-trip comparison of cleaned DataFrames against Delta read-backs, in both directions with `exceptAll`
- Revenue reconciliation between the fact table and the recalculated source total
- Schema, nullability, distribution, and index checks on the Synapse tables against their `CREATE TABLE` definitions

**Current result: all checks PASS** (10 customers, 10 products, 20 sales).

---

## Incremental loading

New data is processed dimensions first, then facts, because a new sale may refer to a customer or product that arrived in the same batch.

1. Keep only new rows, using a `left_anti` join against the existing dimension.
2. Continue the surrogate key sequence after the current highest key, so existing keys never change.
3. Build key lookups that combine existing and new dimension rows.
4. Build new fact rows against those combined lookups.
5. Count failed lookups before writing anything.

```python
max_key = df_customers.agg(spark_max("CustomerKey")).first()[0]

df_customer_incremental = df_customer_incremental.withColumn(
    "CustomerKey",
    row_number().over(Window.orderBy("customer_id")) + lit(max_key)
)
```

This logic has been tested with sample batches. Merging the new rows into gold and Synapse is listed under next steps.

---

## How to run it

**Prerequisites:** an Azure subscription with an ADLS Gen2 storage account, a Unity Catalog-enabled Databricks workspace, and a Synapse workspace with a dedicated SQL pool.

1. **Storage.** Create a container and upload the CSVs to a `raw/` folder. Make sure hierarchical namespace is enabled on the account.
2. **Access.** Create an Access Connector for Azure Databricks, grant its managed identity **Storage Blob Data Contributor** on the storage account, then create a Unity Catalog storage credential and an external location for the container.
3. **Volume.** Create a Unity Catalog volume over the `raw/` folder.
4. **Synapse.** Connect to the dedicated SQL pool (not the serverless "Built-in" pool) and create the `gold` schema, the two dimension tables and the fact table, using the design in [Synapse table design](#synapse-table-design).
5. **Secrets.** Store the Synapse SQL login in a Databricks secret scope.
6. **Notebooks.** Build notebooks that follow the [pipeline steps](#pipeline-steps) in order, then run the data quality checks.

Pause the dedicated SQL pool when you are not using it. It bills by the hour while running, even when idle.

---

## Challenges and what I learned

| Problem | Cause | Fix |
| --- | --- | --- |
| Spark could not write to storage | The first read used a SAS URL through `requests`, outside Spark, so Spark itself had no credentials | Set up a managed identity with a Unity Catalog storage credential and external location |
| Writing a "CSV" produced a folder of `part-` and marker files | Spark writes one file per partition plus commit markers | Used Delta for pipeline data; single small exports go through pandas |
| `UC_VOLUME_NOT_FOUND` | Wrong catalog, schema, or volume name in the path | Looked up exact names in `system.information_schema.volumes` |
| `CREATE TABLE` failed with "incorrect syntax near CLUSTERED" | The script was connected to the serverless pool, which cannot create distributed tables | Switched the connection to the dedicated pool |
| `UNSUPPORTED_DATA_SOURCE_WRITE` when loading Synapse | Serverless compute allows JDBC reads but blocks generic JDBC writes | Used the `sqlserver` connector |
| `DBR_FILE_NOT_EXIST` on a Delta table | A DataFrame in the session still referenced an older table version whose data file had been replaced | Reloaded from the gold layer and rebuilt dependent DataFrames |
| Region would not allow new SQL server provisioning | Subscription-level capacity restriction in East US | Deployed Synapse in another region |

Key takeaways:

- Spark DataFrames are lazy plans, not copies of data. When the files underneath change, everything built from them has to be re-read.
- Floating-point prices need rounding before comparison in Spark. In Synapse, `DECIMAL` columns compare exactly.
- Serverless and dedicated compute have different capabilities, in both Databricks and Synapse, and many errors come from being connected to the wrong one.

---

## Limitations and next steps

- [ ] **Orchestrate** the notebooks with a Databricks Job or Azure Data Factory pipeline, on a schedule
- [ ] **Make loads idempotent** by truncating or merging instead of appending, so a rerun does not duplicate rows
- [ ] **Fail the run** when `overall_status` is FAIL, instead of only printing it
- [ ] **Finish the incremental load** by merging new rows into gold and Synapse
- [ ] **Add a date dimension**
- [ ] **Build a Power BI report** on the Synapse star schema
- [ ] **Scale up** to a larger, messier public dataset so the distribution and storage choices are actually exercised

---

## Author

**Samarth Naik** · [GitHub](https://github.com/Sam5796)
