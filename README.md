# SAP HANA Procure-to-Pay (P2P) Data Quality & Governance Framework

An enterprise-style, metadata-driven **PySpark Medallion Architecture (Bronze → Silver → Gold)** pipeline built on **Databricks** to detect financial leakage, enforce referential integrity, and deliver governed Data Quality scorecards for SAP HANA P2P data.

---

## 1. Business Context & P2P Process Flow
In enterprises running SAP HANA / S/4HANA, Procure-to-Pay (P2P) data flows across four core functional tables:
* **Vendor Master (`LFA1`):** Approved supplier IDs (`LIFNR`), names, country, and block flags.
* **Purchase Orders (`EKKO` / `EKPO`):** PO header & line items (`EBELN`, `MATNR`, `MENGE` qty, `NETPR` unit price).
* **Goods Receipt (`MKPF` / `MSEG`):** Warehouse confirmation that goods arrived (`MBLNR`, `EBELN`, `ERFMG` received qty).
* **Supplier Invoices (`RBKP` / `RSEG`):** Accounts Payable invoice headers & PO-linked line items (`BELNR`, `LIFNR`, `RMWWR` gross amount, `BUDAT` posting date).

**Business Objective:** Prevent financial leakage (duplicate payments, over-billing), enforce master data integrity before month-end close, and provide an auditable, self-service Data Quality Scorecard for Finance & Procurement leadership.

---

## 2. Architecture & Process Flow

```mermaid
flowchart LR
    subgraph Source["SAP HANA Extracts (Simulated CSV/JSON)"]
        A1[LFA1: Vendor Master]
        A2[EKKO/EKPO: Purchase Orders]
        A3[RBKP/RSEG: Invoices]
    end

    subgraph Bronze["BRONZE LAYER (Raw + Audit)"]
        B1[(bronze_p2p_vendors)]
        B2[(bronze_p2p_pos)]
        B3[(bronze_p2p_invoices)]
    end

    subgraph DQ["OOP Data Quality Framework"]
        D1[ContractLoader<br/>JSON Rules]
        D2[P2PDataQualityEngine<br/>Rules + Dedup + 3-Way Match]
    end

    subgraph Silver["SILVER LAYER (Cleansed & Split)"]
        S1[(silver_p2p_invoices_valid)]
        S2[(silver_p2p_dq_quarantine)]
    end

    subgraph Gold["GOLD LAYER (Curated & Governed)"]
        G1[(gold_p2p_vendor_scorecard)]
        G2[(gold_p2p_dq_metrics)]
    end

    A1 --> B1
    A2 --> B2
    A3 --> B3
    B1 & B2 & B3 --> D2
    D1 --> D2
    D2 -->|Valid Rows| S1
    D2 -->|DQ Failures + Reason| S2
    S1 --> G1
    S1 & S2 --> G2
```

---

## 3. Data Quality Challenges Addressed
| DQ Dimension | P2P Failure Scenario | How This Framework Handles It |
| :--- | :--- | :--- |
| **Completeness** | Missing invoice amounts (`RMWWR`), blank vendor IDs, or missing PO links | Flagged via declarative rules and routed to `silver_p2p_dq_quarantine` |
| **Uniqueness** | Duplicate invoice submissions or ERP retries with multiple timestamps | Window deduplication (`row_number()` ordered by latest `updated_ts`) |
| **Referential Integrity** | Orphan/maverick spend referencing a `LIFNR` missing from `LFA1` | Single Left Join flag check (`_vendor_exists`) without driver `.collect()` |
| **Validity & Formatting** | Leading/trailing whitespace in dates, zero/negative invoice amounts | Standardized `to_date(trim(...))` and rule-based `when()/otherwise()` tagging |
| **Fan-Out Prevention** | Double-counting spend when exploding PO arrays (`explode_outer`) | Spend aggregated at invoice grain *before* PO lineage explosion |
| **Auditability** | Tracing which POs (`EBELN`) rolled up into vendor spend | Dual lineage tracking using `collect_list` (audit trail) vs `collect_set` (distinct) |

---

## 4. Repository Structure
```text
sap-p2p-databricks-dq-framework/
├── README.md                          # Architecture, business ROI, challenges
├── configs/
│   └── p2p_dq_contract.json           # Declarative data quality & schema contract
├── src/
│   ├── dq_framework.py                # Reusable OOP classes (ContractLoader, P2PDataQualityEngine)
│   └── p2p_pipeline.py                # Orchestrator: Bronze -> Silver -> Gold
├── notebooks/
│   └── 01_run_p2p_pipeline.py         # Databricks Free Edition runner notebook
├── tests/
│   └── test_dq_rules.py               # Optional pytest unit tests
└── docs/                              # Screenshots of Gold DQ Scorecard & Quarantine tables
```

---

## 5. Key Engineering Decisions (ADRs)
* **Native Catalyst over Python UDFs:** Replaced `@F.udf` risk classification with native `F.when().otherwise()` to avoid JVM-to-Python serialization overhead and Spark Connect type-hint warnings.
* **Unity Catalog Volumes over DBFS `/tmp/`:** Supports `/Volumes/...` paths in modern UC-only/Serverless Databricks workspaces where public DBFS root is disabled, with a local Python `open()` fallback for VS Code testing.
* **Append-only Governance Metrics:** `gold_p2p_dq_metrics` uses `.mode("append")` to preserve daily DQ pass-rate history for executive Power BI trend reporting.

---

## 6. How to Run
1. Upload `configs/p2p_dq_contract.json` to a **Unity Catalog Volume** (e.g., `/Volumes/<catalog>/<schema>/<volume>/p2p_dq_contract.json`).
2. Import `notebooks/01_run_p2p_pipeline.py` into **Databricks Free Edition** (or attach your repo via Databricks Git Folders).
3. Update the contract path in the runner cell and execute all cells.