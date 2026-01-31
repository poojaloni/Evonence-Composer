import re
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from google.cloud import bigquery

class PIIMaskingOperator(BaseOperator):
    """
    Custom Operator to mask PII data in a BigQuery table.
    Scans specified columns and applies a mask (e.g., 'XXXX-XXXX').
    """
    @apply_defaults
    def __init__(
        self,
        project_id,
        dataset_id,
        table_id,
        columns_to_mask,
        mask_char="X",
        *args, **kwargs
    ):
        super(PIIMaskingOperator, self).__init__(*args, **kwargs)
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.table_id = table_id
        self.columns_to_mask = columns_to_mask
        self.mask_char = mask_char

    def execute(self, context):
        client = bigquery.Client(project=self.project_id)
        table_ref = f"{self.project_id}.{self.dataset_id}.{self.table_id}"
        
        self.log.info(f"Starting PII Masking on {table_ref} for columns: {self.columns_to_mask}")
        
        # Build the UPDATE query to mask data
        # Example: UPDATE `project.dataset.table` SET email = 'XXXXX' WHERE email IS NOT NULL
        set_clauses = [f"{col} = '{self.mask_char * 8}'" for col in self.columns_to_mask]
        query = f"""
            UPDATE `{table_ref}`
            SET {', '.join(set_clauses)}
            WHERE 1=1
        """
        
        query_job = client.query(query)
        query_job.result() # Wait for completion
        
        self.log.info(f"Successfully masked {query_job.num_dml_affected_rows} rows in {table_ref}")
