import os
import yaml
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowConfiguration
from airflow.providers.apache.beam.operators.beam import BeamRunPythonPipelineOperator
from operators.pii_masking_operator import PIIMaskingOperator
from operators.data_quality_operator import DataQualityOperator

# Directory where pipeline configs are stored
CONFIG_DIR = os.path.join(os.path.dirname(__file__), 'configs')

def create_dag(dag_id, config):
    default_args = {
        'owner': 'data-engineering',
        'depends_on_past': False,
        'start_date': datetime(2023, 1, 1),
        'email_on_failure': False,
        'email_on_retry': False,
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    }

    dag = DAG(
        dag_id,
        default_args=default_args,
        schedule_interval=config.get('schedule', '@daily'),
        catchup=False,
        tags=['dynamic', 'medallion'],
    )

    with dag:
        # 1. Bronze Load (Mocked for this example as a BigQuery job)
        bronze_load = BigQueryInsertJobOperator(
            task_id='load_to_bronze',
            configuration={
                "query": {
                    "query": f"SELECT * FROM `{config['source_table']}`",
                    "useLegacySql": False,
                    "destinationTable": {
                        "projectId": config['project_id'],
                        "datasetId": config['bronze_dataset'],
                        "tableId": config['table_name']
                    },
                    "writeDisposition": "WRITE_APPEND"
                }
            }
        )

        # 2. Data Quality Check (Bronze)
        dq_check_bronze = DataQualityOperator(
            task_id='dq_check_bronze',
            sql_queries=[
                f"SELECT COUNT(*) FROM `{config['project_id']}.{config['bronze_dataset']}.{config['table_name']}` WHERE id IS NULL"
            ]
        )

        # 3. Silver Merge (Incremental)
        # In a real environment, we would read from a separate SQL file
        silver_merge = BigQueryInsertJobOperator(
            task_id='merge_to_silver',
            configuration={
                "query": {
                    "query": f"""
                        MERGE `{config['project_id']}.{config['silver_dataset']}.{config['table_name']}` T
                        USING `{config['project_id']}.{config['bronze_dataset']}.{config['table_name']}` S
                        ON T.id = S.id
                        WHEN MATCHED THEN
                          UPDATE SET T.value = S.value, T.updated_at = S.updated_at
                        WHEN NOT MATCHED THEN
                          INSERT (id, value, updated_at) VALUES (S.id, S.value, S.updated_at)
                    """,
                    "useLegacySql": False
                }
            }
        )

        # 4. PII Masking (Custom Operator)
        if 'pii_columns' in config:
            mask_pii = PIIMaskingOperator(
                task_id='mask_pii_data',
                project_id=config['project_id'],
                dataset_id=config['silver_dataset'],
                table_id=config['table_name'],
                columns_to_mask=config['pii_columns']
            )
            silver_merge >> mask_pii

        # 5. Gold Transform (Dataflow)
        dataflow_transform = BeamRunPythonPipelineOperator(
            task_id='dataflow_gold_transform',
            py_file='/home/airflow/gcs/dataflow/gold_transform_beam.py', # Path in Composer
            pipeline_options={
                'input_table': f"{config['project_id']}:{config['silver_dataset']}.{config['table_name']}",
                'output_table': f"{config['project_id']}:{config['gold_dataset']}.{config['table_name']}_summary",
                'temp_location': f"gs://{config['project_id']}-composer-data-mesh-temp/temp",
                'staging_location': f"gs://{config['project_id']}-composer-data-mesh-temp/staging",
            },
            py_options=[],
            py_interpreter='python3',
            py_requirements=['apache-beam[gcp]==2.50.0'],
            dag=dag
        )

        # Connect dependencies
        if 'pii_columns' in config:
            mask_pii >> dataflow_transform
        else:
            silver_merge >> dataflow_transform

        bronze_load >> dq_check_bronze >> silver_merge

    return dag

# Iterate over configs and register DAGs
for filename in os.listdir(CONFIG_DIR):
    if filename.endswith('.yaml'):
        with open(os.path.join(CONFIG_DIR, filename), 'r') as f:
            dag_config = yaml.safe_load(f)
            dag_id = f"dynamic_pipeline_{dag_config['table_name']}"
            globals()[dag_id] = create_dag(dag_id, dag_config)
