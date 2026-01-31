import unittest
from airflow.models import DagBag

class TestDagIntegrity(unittest.TestCase):
    """
    Tests that all DAGs in the dags folder are valid Airflow DAGs
    and don't have any syntax errors.
    """
    def setUp(self):
        self.dagbag = DagBag(dag_folder='dags/', include_examples=False)

    def test_dag_loading(self):
        """Test that the DagBag loads without errors."""
        self.assertFalse(
            len(self.dagbag.import_errors),
            f"DAG import errors: {self.dagbag.import_errors}"
        )

    def test_dynamic_dags_presence(self):
        """Test that at least one dynamic DAG is generated."""
        dag_ids = self.dagbag.dag_ids
        print(f"Generated DAGs: {dag_ids}")
        self.assertTrue(any(dag.startswith('dynamic_pipeline_') for dag in dag_ids))

if __name__ == '__main__':
    unittest.main()
