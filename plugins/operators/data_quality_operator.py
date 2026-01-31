from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.exceptions import AirflowException

class DataQualityOperator(BaseOperator):
    """
    Custom Operator to run SQL-based Data Quality checks.
    Fails the task if any check returns a non-zero row count (indicating errors).
    """
    @apply_defaults
    def __init__(
        self,
        sql_queries,
        gcp_conn_id='google_cloud_default',
        *args, **kwargs
    ):
        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.sql_queries = sql_queries
        self.gcp_conn_id = gcp_conn_id

    def execute(self, context):
        hook = BigQueryHook(gcp_conn_id=self.gcp_conn_id)
        
        for sql in self.sql_queries:
            self.log.info(f"Executing DQ Check: {sql}")
            records = hook.get_records(sql)
            
            if not records or len(records[0]) == 0:
                raise AirflowException(f"DQ Check failed: Query returned no results for {sql}")
            
            error_count = records[0][0]
            if error_count > 0:
                raise AirflowException(f"DQ Check failed: Found {error_count} records failing criteria in {sql}")
            
            self.log.info(f"DQ Check Passed for query: {sql}")
