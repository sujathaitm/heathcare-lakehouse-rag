-- Unity Catalog Column-Level PHI Masking & RBAC Governance
CREATE CATALOG IF NOT EXISTS healthcare_prod;
CREATE SCHEMA IF NOT EXISTS healthcare_prod.gold;

-- 1. Dynamic SSN Masking Function (Only HIPAA Compliance Admins see full SSN)
CREATE OR REPLACE FUNCTION healthcare_prod.gold.mask_ssn(ssn STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('hipaa_compliance_admins') THEN ssn
    ELSE CONCAT('XXX-XX-', RIGHT(ssn, 4))
END;

-- 2. Dynamic Member Name Masking Function
CREATE OR REPLACE FUNCTION healthcare_prod.gold.mask_phi_name(val STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('hipaa_compliance_admins') THEN val
    ELSE CONCAT(LEFT(val, 1), '****')
END;

-- 3. Apply Column Masks to Gold Dimension Table
ALTER TABLE healthcare_prod.gold.dim_member
    ALTER COLUMN ssn SET MASK healthcare_prod.gold.mask_ssn;

ALTER TABLE healthcare_prod.gold.dim_member
    ALTER COLUMN first_name SET MASK healthcare_prod.gold.mask_phi_name;

ALTER TABLE healthcare_prod.gold.dim_member
    ALTER COLUMN last_name SET MASK healthcare_prod.gold.mask_phi_name;

-- 4. Grant Least-Privilege Read Access to BI & Analytics Roles
GRANT USE CATALOG ON CATALOG healthcare_prod TO `healthcare_analysts`;
GRANT USE SCHEMA ON SCHEMA healthcare_prod.gold TO `healthcare_analysts`;
GRANT SELECT ON TABLE healthcare_prod.gold.dim_member TO `healthcare_analysts`;
GRANT SELECT ON TABLE healthcare_prod.gold.fact_healthcare_claims TO `healthcare_analysts`;
