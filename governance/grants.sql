-- Read-only analyst access to the Gold layer.
-- Principle: analysts see Gold only. No access to Bronze, Silver, or the raw Volume.
-- Replace `analysts` with the real account-level group.

-- Reach the catalog and the gold schema
GRANT USE CATALOG ON CATALOG rearc TO `analysts`;
GRANT USE SCHEMA  ON SCHEMA  rearc.gold TO `analysts`;

-- Read every current and future table/materialized view in gold
GRANT SELECT ON SCHEMA rearc.gold TO `analysts`;

-- Nothing is granted on rearc.bronze, rearc.silver, or the rearc.bls_raw Volume,
-- so those stay invisible to analysts (Unity Catalog is deny-by-default).

-- Verify
SHOW GRANTS ON SCHEMA rearc.gold;
SHOW GRANTS ON SCHEMA rearc.silver;   -- should not list `analysts`

-- To undo
-- REVOKE SELECT ON SCHEMA rearc.gold FROM `analysts`;
-- REVOKE USE SCHEMA ON SCHEMA rearc.gold FROM `analysts`;
-- REVOKE USE CATALOG ON CATALOG rearc FROM `analysts`;
