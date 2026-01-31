import unittest
from unittest.mock import MagicMock, patch
from operators.pii_masking_operator import PIIMaskingOperator
from operators.data_quality_operator import DataQualityOperator

class TestCustomOperators(unittest.TestCase):

    @patch('google.cloud.bigquery.Client')
    def test_pii_masking_operator_logic(self, mock_bq_client):
        """Test the query construction of PII Masking Operator."""
        mock_client_instance = mock_bq_client.return_value
        operator = PIIMaskingOperator(
            task_id='test_pii',
            project_id='test-project',
            dataset_id='test_dataset',
            table_id='test_table',
            columns_to_mask=['email', 'ssn']
        )
        
        # Mock execution
        operator.execute(context={})
        
        # Check if query was called
        self.assertTrue(mock_client_instance.query.called)
        query = mock_client_instance.query.call_args[0][0]
        self.assertIn("UPDATE `test-project.test_dataset.test_table`", query)
        self.assertIn("email = 'XXXXXXXX'", query)
        self.assertIn("ssn = 'XXXXXXXX'", query)

    @patch('airflow.providers.google.cloud.hooks.bigquery.BigQueryHook')
    def test_data_quality_operator_pass(self, mock_hook):
        """Test that DQ operator passes when query returns 0 errors."""
        mock_hook_instance = mock_hook.return_value
        mock_hook_instance.get_records.return_value = [[0]] # 0 errors
        
        operator = DataQualityOperator(
            task_id='test_dq',
            sql_queries=["SELECT COUNT(*) FROM table WHERE col IS NULL"]
        )
        
        # This should not raise an exception
        operator.execute(context={})

if __name__ == '__main__':
    unittest.main()
