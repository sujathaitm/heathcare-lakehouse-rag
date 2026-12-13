# Enterprise Healthcare Financial Lakehouse & Clinical RAG Platform

An end-to-end Healthcare Data Engineering & Clinical AI platform built on **Databricks Delta Lake**, **PySpark**, **Unity Catalog**, **PostgreSQL**, **Power BI**, and **LangChain RAG**.

## Architecture
1. **Source Generation (`src/generate_synthetic_data.py`):** Generates 100K+ normalized synthetic healthcare records (`members`, `pharmacy_claims`, `medical_claims`) into PostgreSQL.
2. **Medallion ELT (`src/medallion_etl_pyspark.py`):**
   - **Bronze:** Raw ingestion with schema enforcement and ingestion audit timestamps.
   - **Silver:** Deduplication, ICD-10/NDC standardization, and referential integrity checks.
   - **Gold Star Schema:** `dim_member`, `dim_medication`, and `fact_healthcare_claims` partitioned for low-latency Power BI cost & care-gap analytics.
3. **Governance (`sql/unity_catalog_phi_masking.sql`):** Unity Catalog dynamic column-level PHI masking (SSN, Member Name, DOB) and row-level RBAC policies.
4. **Clinical RAG Assistant (`src/clinical_rag_assistant.py`):** LangChain + FAISS retrieval-augmented generation pipeline answering formulary coverage, prior authorization, and step-therapy queries.
5. **CI/CD & Quality (`tests/test_data_quality.py`, `.github/workflows/ci.yml`):** Automated Pytest data quality assertions and GitHub Actions CI workflow.
