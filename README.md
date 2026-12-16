# dbt Incremental Models with MERGE Strategy on Snowflake

## Project Overview

This project demonstrates how to implement **dbt Incremental Models using the MERGE strategy on Snowflake**.

The main objective is to process only new and modified records instead of rebuilding the entire target table during every execution.

Using dbt and Snowflake, we implement an incremental data pipeline that supports:

- Initial data loading
- Updating existing records
- Inserting new records
- Handling duplicate source records
- Testing source deletion behaviour

This approach helps build efficient and reliable data transformation pipelines.

## Architecture

```text
       Snowflake RAW Schema
       
          RAW.ORDERS
               |
               |
               v
       dbt Incremental Model
       
       Unique Key: ORDER_ID
       Strategy: MERGE
       Change Detection: UPDATED_AT
       Duplicate Handling: ROW_NUMBER()
               |
               |
               v
      Snowflake ANALYTICS Schema
      
         ANALYTICS.FCT_ORDERS
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Snowflake | Cloud data warehouse |
| dbt Core | Data transformation |
| dbt-snowflake | Snowflake adapter |
| SQL | Transformation logic |
| Python | Local development environment |
| Visual Studio Code | Code editor |

## Snowflake Database Setup

Database:

`DBT_MERGE_DB`

Schemas:

- `RAW` – Stores source data.
- `ANALYTICS` – Stores transformed data.

### Source Table

Table name: `DBT_MERGE_DB.RAW.ORDERS`

```sql
CREATE TABLE DBT_MERGE_DB.RAW.ORDERS
(
    ORDER_ID NUMBER,
    CUSTOMER_ID VARCHAR(20),
    ORDER_STATUS VARCHAR(30),
    ORDER_AMOUNT NUMBER(10,2),
    UPDATED_AT TIMESTAMP_NTZ
);
```

### Source Columns

| Column | Description |
|---|---|
| ORDER_ID | Unique order identifier |
| CUSTOMER_ID | Customer identifier |
| ORDER_STATUS | Current order status |
| ORDER_AMOUNT | Order amount |
| UPDATED_AT | Last updated timestamp |

## dbt Project Structure

```text
dbt_incremental_merge/
│
├── models/
│   ├── sources/
│   │   └── sources.yml
│   │
│   └── marts/
│       └── fct_orders.sql
│
├── dbt_project.yml
│
└── README.md
```

## Source Configuration

File: `models/sources/sources.yml`

```yaml
version: 2

sources:
  - name: raw
    database: DBT_MERGE_DB
    schema: RAW
    tables:
      - name: orders
```

This configuration allows dbt to identify and reference the Snowflake source table.

## Incremental Model Implementation

File: `models/marts/fct_orders.sql`

```sql
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_id'
    )
}}

SELECT
    ORDER_ID,
    CUSTOMER_ID,
    ORDER_STATUS,
    ORDER_AMOUNT,
    UPDATED_AT

FROM {{ source('raw', 'orders') }}

{% if is_incremental() %}

WHERE UPDATED_AT >= DATEADD(
    DAY,
    -1,
    (SELECT MAX(UPDATED_AT) FROM {{ this }})
)

{% endif %}

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ORDER_ID
    ORDER BY UPDATED_AT DESC
) = 1
```

### How the Model Works

**1. Initial Load**

During the first execution, dbt creates the target table and loads the source records.

**2. Incremental Load**

During subsequent executions, dbt processes records within the 24-hour lookback window based on the maximum `UPDATED_AT` value in the target.

**3. MERGE Strategy**

The `unique_key='order_id'` configuration identifies matching records.

- If ORDER_ID already exists, dbt updates the matching record.
- If ORDER_ID does not exist, dbt inserts a new record.

**4. Duplicate Handling**

The `ROW_NUMBER()` window function identifies duplicate ORDER_ID values.

The latest record based on UPDATED_AT is selected using `QUALIFY`.

## Execution Steps

### 1. Create and activate Python virtual environment

Windows PowerShell:

```powershell
python -m venv .venv

.venv\Scripts\Activate.ps1
```

### 2. Install dbt Snowflake adapter

```powershell
python -m pip install dbt-snowflake
```

### 3. Initialize the dbt project

```powershell
dbt init dbt_incremental_merge
```

Configure your Snowflake connection in the dbt profile.

### 4. Validate Snowflake connection

```powershell
dbt debug
```

### 5. Validate dbt project

```powershell
dbt parse
```

### 6. Execute incremental model

```powershell
dbt run --select fct_orders
```

## Testing Scenarios

The following scenarios were implemented and tested.

| Test Scenario | Expected Behaviour |
|---|---|
| Initial Load | All initial source records are loaded |
| Update Existing Record | Matching target record is updated |
| Insert New Record | New order is inserted |
| Duplicate Source Records | Latest record is selected |
| Source Record Deletion | Deleted source record remains in target |

### Test 1: Update Existing Record

```sql
UPDATE DBT_MERGE_DB.RAW.ORDERS
SET
    ORDER_STATUS = 'SHIPPED',
    UPDATED_AT = '2026-12-10 09:00:00'
WHERE ORDER_ID = 101;
```

After running dbt, the existing target record is updated.

### Test 2: Insert New Record

```sql
INSERT INTO DBT_MERGE_DB.RAW.ORDERS
VALUES
(
    104,
    'C004',
    'PENDING',
    1500,
    '2026-12-10 10:00:00'
);
```

After running dbt, the new order is inserted into the target.

### Test 3: Duplicate Source Records

```sql
INSERT INTO DBT_MERGE_DB.RAW.ORDERS
VALUES
    (105, 'C005', 'PENDING', 2000, '2026-12-10 10:00:00'),
    (105, 'C005', 'SHIPPED', 2000, '2026-12-10 11:00:00');
```

The model selects the latest record using `ROW_NUMBER()`.

Expected target record:

```text
ORDER_ID: 105
ORDER_STATUS: SHIPPED
```

### Test 4: Source Deletion Behaviour

```sql
DELETE FROM DBT_MERGE_DB.RAW.ORDERS
WHERE ORDER_ID = 103;
```

After running dbt, ORDER_ID 103 still exists in the target.

**Why?**

The implemented incremental MERGE model handles inserts and updates. It does not automatically delete target records that are missing from the source.

Additional deletion-handling logic or CDC-based processing would be required if source deletions must be propagated.

## Important Implementation Notes

- The model uses ORDER_ID as its unique key.
- UPDATED_AT is used for incremental change detection.
- A 24-hour lookback window helps capture recent changes and late-arriving records.
- ROW_NUMBER() handles duplicate source keys by selecting the latest timestamp.
- If multiple records have identical UPDATED_AT values, an additional stable tie-breaker is recommended.
- Records arriving outside the lookback window may not be captured by the current filter.
- Source deletions are not automatically propagated to the target.

## Future Enhancements

- Add dbt data quality tests.
- Implement operational audit logging.
- Explore Snowflake query profiles and micro-partition pruning.
- Evaluate clustering based on actual query patterns.
- Explore CDC-based change detection for more reliable handling of late-arriving records and deletions.

## Key Learnings

Through this project, we understand:

1. How dbt incremental materialization works.
2. How the MERGE strategy performs inserts and updates.
3. How unique keys control matching records.
4. How to identify changes using timestamps.
5. How to handle duplicate source records.
6. How source deletion behaviour differs from normal incremental MERGE.

## Conclusion

This project demonstrates a practical implementation of dbt Incremental Models using the MERGE strategy on Snowflake.

It shows how to build an incremental data pipeline that processes new and modified records while avoiding unnecessary full-table rebuilds.

**Project: Data Engineers Academy – Since 2024**
