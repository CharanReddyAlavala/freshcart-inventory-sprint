# FreshCart Retail — Daily Inventory & Replenishment Pipeline

An end-to-end, parameterized **Azure Medallion Lakehouse Data Engineering Pipeline** built to automate daily stock reconciliation, anomaly quarantine, replenishment calculation, idempotent SQL serving, and executive BI reporting across FreshCart Retail's 6 regional warehouses (`WH01`–`WH06`).

---

## 1. Business Problem & Solution Overview

FreshCart Retail receives daily inventory snapshots, POS sales feeds, product master data, and warehouse master data across 6 warehouses. Manual reconciliation led to delayed restock alerts, unexpected stockouts, and inconsistent reporting.

**Our Solution:**
We architected a fully automated, metadata-driven data platform on Microsoft Azure:
* **Zero Hardcoded Secrets:** All storage keys, SQL credentials, and Databricks tokens are stored in **Azure Key Vault** and resolved dynamically at runtime.
* **Medallion Lakehouse Architecture:** Separates raw ingestion (**Bronze**), data quality & quarantine (**Silver**), and business KPI modeling (**Gold**) on **ADLS Gen2 + Delta Lake**.
* **Automated CI/CD & Testing:** Core business rules are modularized and verified via **`pytest`** and **GitHub Actions** on every Pull Request.
* **Idempotent Serving & Auditability:** **Azure SQL Database** uses atomic `MERGE` operations (`dbo.sp_MergeInventoryReplenishment`) and full pipeline run logging (`dbo.PipelineAuditLog`), feeding a **1-Page Executive Power BI Dashboard**.

---

## 2. End-to-End Architecture & Data Flow

```mermaid
flowchart TD
    subgraph Sources["1. Upstream Sources (Blob Storage: landing)"]
        S1["inventory_YYYY-MM-DD.csv"]
        S2["sales_YYYY-MM-DD.csv"]
        S3["products_master.csv"]
        S4["warehouses_master.csv"]
    end

    subgraph ADF_Ingest["2. ADF Bronze Ingestion"]
        P1["pl_ingest_landing_to_bronze<br/>(Parent Orchestrator)"]
        P2["pl_copy_folder_files<br/>(Parameterized Child Worker)"]
        P1 -->|ForEach Dataset| P2
    end

    subgraph ADLS["3. ADLS Gen2 Medallion Lakehouse (adlsfreshcartlake01)"]
        B["Bronze Container<br/>(Raw Immutable CSVs)"]
        S["Silver Container<br/>(Cleansed Delta Tables + Quarantine)"]
        G["Gold Container<br/>(Replenishment Delta + CSV Exports)"]
    end

    subgraph Databricks["4. Azure Databricks (PySpark & Delta Lake)"]
        NB1["silver_transformations<br/>Schema, Date/UOM Norm, Dedup, Rejects"]
        NB2["gold_transformations<br/>Available Stock & Reorder Logic"]
    end

    subgraph SQL["5. Azure SQL Database (db_freshcart_analytics)"]
        STG["dbo.Stg_InventoryReplenishment"]
        TGT["dbo.InventoryReplenishment<br/>(4,977 Active SKU-Warehouse Rows)"]
        REJ["dbo.InventoryRejects"]
        AUD["dbo.PipelineAuditLog"]
        SP["dbo.sp_MergeInventoryReplenishment"]
    end

    subgraph Governance["Security, CI/CD & BI"]
        KV["Azure Key Vault<br/>(kv-freshcart-sprint)"]
        CI["GitHub Actions CI<br/>(flake8 + pytest)"]
        PBI["Power BI Executive Dashboard<br/>(KPIs, Warehouse Summary, Top 10 SKUs)"]
    end

    Sources --> P1
    P2 --> B
    B --> NB1
    NB1 --> S
    S --> NB2
    NB2 --> G
    NB2 -->|JDBC Staging Load| STG
    STG --> SP
    SP -->|Idempotent MERGE| TGT
    S -->|Invalid Rows| REJ
    TGT --> PBI

    KV -.->|Dynamic Secrets| ADF_Ingest
    KV -.->|Secret Scope| Databricks
    CI -.->|PR Quality Gate| Databricks
```

---

## 3. Core Business Rules & Formulas

### Available Stock Calculation
$$\text{Available Stock} = \max\Big(0,\; \text{Opening Stock} + \text{Received Stock} - \text{Sold Quantity}\Big)$$

### Replenishment Order Quantity
$$\text{Reorder Quantity} = \begin{cases} \text{Reorder Level} - \text{Available Stock}, & \text{if } \text{Available Stock} < \text{Reorder Level} \\ 0, & \text{otherwise} \end{cases}$$

### Data Quality & Quarantine Rules (Silver Layer)
* **Standardization:** Normalizes column aliases (`wh_id` $\rightarrow$ `warehouse_id`), converts `DD-MM-YYYY` / `YYYY/MM/DD` dates to ISO `YYYY-MM-DD`, strips numeric formatting commas, and converts `CASE` units to `EACH` using product pack sizes.
* **Deduplication:** Removes duplicate records on composite key `(snapshot_date, warehouse_id, product_id)`.
* **Quarantine Routing:** Captures null IDs, malformed SKU formats, negative quantities, and orphan foreign keys with explicit `reject_reason` tags rather than silently dropping records.

---

## 4. Repository Structure

```text
freshcart-inventory-sprint/
├── .github/
│   └── workflows/
│       └── ci.yml                           # GitHub Actions CI (flake8 + pytest on PRs)
├── adf/                                     # Exported Azure Data Factory pipelines & datasets
├── docs/
│   ├── FreshCart_Executive_Dashboard.pbix   # Power BI Desktop report file
│   └── Sprint_Submission_Template.docx      # Final sprint evaluation document
├── notebooks/
│   ├── silver_transformations.ipynb         # PySpark Bronze -> Silver cleansing & quarantine
│   └── gold_transformations.ipynb           # PySpark Silver -> Gold KPI modeling & SQL load
├── sql/
│   ├── 01_create_tables.sql                 # DDL for Target, Staging, Rejects & Audit tables
│   └── 02_stored_procedures.sql             # Idempotent MERGE & Pipeline Audit procedures
├── src/
│   ├── __init__.py
│   └── inventory_rules.py                   # Modular, testable PySpark transformation functions
├── tests/
│   └── test_inventory_rules.py              # Automated pytest unit test suite (4 test cases)
├── requirements.txt                         # Python dependencies (pyspark, pytest, flake8)
└── README.md                                # Project documentation
```

---

## 5. Team Roles & Git Workflow

| Member | Sprint Role | Git Branch | Core Responsibilities |
| :--- | :--- | :--- | :--- |
| **Member 1** | **Infrastructure & Bronze Ingestion Lead** | `feat/infra-bronze-ingestion` | Provisioned Azure Resource Group, Source Blob & ADLS Gen2 Medallion containers, Key Vault, and built parent-child ADF ingestion (`pl_ingest_landing_to_bronze` $\rightarrow$ `pl_copy_folder_files`). |
| **Member 2** | **Silver Data Quality & Cleansing Lead** | `feat/silver-cleansing` | Built `silver_transformations` PySpark notebook for schema alignment, date/UOM normalization, deduplication, quarantine routing, and Silver Delta writes. |
| **Member 3** | **Gold Business Logic & KPI Modeling Lead** | `feat/gold-logic` | Built `gold_transformations` notebook implementing stock/reorder formulas, generating 4,977 Gold records, CSV exports, and JDBC staging writes. |
| **Member 4** | **Automated Unit Testing & CI/CD Lead** | `feat/unit-tests-ci` | Extracted modular logic into `src/inventory_rules.py`, authored 4 `pytest` unit tests, and configured `.github/workflows/ci.yml`. |
| **Member 5** | **Azure SQL Serving & Executive BI Lead** | `feat/sql-bi-dashboard` | Deployed `db_freshcart_analytics` schema, idempotent `sp_MergeInventoryReplenishment` & audit procedures, and built the Power BI Executive Dashboard. |
| **Member 6** | **ADF Master Orchestration & Docs Lead** | `feat/adf-orchestration` | Built parameterized `pl_master_inventory_orchestrator`, executed Success/Rerun/Failure validation runs, enforced FinOps cost rules, and compiled submission docs. |

---

## 6. Master Pipeline Orchestration & Validation Scenarios

The master ADF pipeline **`pl_master_inventory_orchestrator`** accepts runtime parameter `p_run_date` (default `ALL`, or specific `YYYY-MM-DD`) and executes:
1. **`act_ingest_bronze`**: Triggers `pl_ingest_landing_to_bronze` $\rightarrow$ `pl_copy_folder_files`.
2. **`act_silver_transform`**: Runs `notebooks/silver_transformations` on Databricks.
3. **`act_gold_transform`**: Runs `notebooks/gold_transformations` on Databricks.
4. **`act_merge_sql`**: Executes `dbo.sp_MergeInventoryReplenishment` in Azure SQL.
5. **`act_log_success` / `act_log_failure`**: Logs run telemetry (`pipeline_run_id`, row counts, status, and error details) into `dbo.PipelineAuditLog`.

### Verified Test Runs

| Scenario | Trigger Parameter | Expected Behavior | Verified Outcome |
| :--- | :--- | :--- | :--- |
| **Run 1: Standard Execution** | `p_run_date = ALL` | Processes all 30 days, loads latest snapshot into SQL, logs `SUCCESS`. | **4,977 rows** loaded into `dbo.InventoryReplenishment`; `SUCCESS` logged. |
| **Run 2: Idempotency Rerun** | `p_run_date = ALL` | Re-runs identical dataset; updates existing keys in place without duplicates. | Row count remained **4,977** (0 duplicates); second `SUCCESS` audit logged. |
| **Run 3: Controlled Failure** | `p_run_date = 2026-99-99` | Fails gracefully on empty date partition and triggers failure audit path. | Failure branch triggered; `FAILED` status recorded in `dbo.PipelineAuditLog`. |

---

## 7. How to Run Locally & Verify Unit Tests

1. **Clone the repository:**
   ```bash
   git clone https://github.com
   cd freshcart-inventory-sprint
   ```
2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```
3. **Run linter and `pytest` suite:**
   ```bash
   flake8 src tests --max-line-length=120
   pytest -v
   ```

---

## 8. FinOps & Cloud Cost Optimization
* **Single-Node Databricks Compute:** Configured with a **15-minute auto-termination** idle timeout.
* **On-Demand Execution:** Zero always-on scheduled triggers left active post-validation.
* **Right-Sized Storage & SQL:** Standard LRS storage tiers and Basic/Serverless Azure SQL compute inside a single Resource Group (`rg-freshcart-sprint`).
