-- BigQuery MERGE script for incremental loading from Bronze to Silver
-- This script handles upserts: updating existing records and inserting new ones.

MERGE `{project_id}.{silver_dataset}.{table_name}` T
USING `{project_id}.{bronze_dataset}.{table_name}` S
ON T.id = S.id
WHEN MATCHED AND S.updated_at > T.updated_at THEN
  UPDATE SET 
    T.value = S.value, 
    T.updated_at = S.updated_at,
    T.pii_masked = FALSE -- Reset mask flag if value updated
WHEN NOT MATCHED THEN
  INSERT (id, value, updated_at, pii_masked) 
  VALUES (S.id, S.value, S.updated_at, FALSE);
