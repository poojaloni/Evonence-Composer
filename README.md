# Expert GCP Data Engineering: Enterprise Mesh Orchestrator (Dataflow + BQ)

This project provides a production-grade, configuration-driven data orchestration framework built on **Google Cloud Composer (Airflow 2.x)**. It integrates **Cloud Dataflow**, **BigQuery**, and **Secret Manager**.

---

## 1. Project Objective
To implement a **Medallion Architecture** using Cloud Composer and Dataflow that automates the transition of raw data into secure, high-quality, business-ready datasets through dynamic orchestration and secure PII handling.

---
## Key Features
- **Dynamic DAG Generation**: Pipelines are automatically created from YAML configuration files.
- **Custom Airflow Operators**:
  - `PIIMaskingOperator`: Masks sensitive data in BigQuery columns.
  - `DataQualityOperator`: Executes SQL-based validation gates.
- **Incremental Loads**: Uses BigQuery `MERGE` for efficient, idempotent data updates.
- **Apache Beam (Dataflow)**: Handles high-volume, complex transformations from Silver to Gold datasets.
- **Medallion Architecture**: Organizes data into Bronze (Raw), Silver (Cleaned), and Gold (Aggregated) layers.

---
## Architecture Diagram

- **Orchestration**: Google Cloud Composer (Airflow 2.x).
- **Processing**: Apache Beam on Cloud Dataflow.
- **Storage**: Google BigQuery (Bronze, Silver, Gold datasets).
- **Security**: Google Cloud Secret Manager & custom PII masking logic.
- **Automation**: Configuration-driven (YAML) dynamic DAG generation.

---

## Project Structure
```text
.
├── dags/
│   ├── dynamic_dag_generator.py   # Main Airflow entry point
│   └── configs/                   # YAML configurations for pipelines
│       └── sales_pipeline.yaml
├── plugins/
│   └── operators/                 # Custom Airflow operators
│       ├── pii_masking_operator.py
│       └── data_quality_operator.py
├── dataflow/
│   └── gold_transform_beam.py     # Apache Beam pipeline (Python)
├── sql/
│   └── merge_silver.sql           # Incremental Load logic
├── scripts/
│   └── setup_infrastructure.sh    # Environment setup script
├── tests/                         # Unit tests
│   ├── test_dag_integrity.py
│   └── test_operators.py
└── requirements.txt               # Dependencies for Composer
```

## Execution Steps (Start to End)

### Phase 1: Preparation
1.  **Open Cloud Shell**: Click the terminal icon in the top right of the console.
2.  **Upload Files**: Use the "Upload" button in the Cloud Shell menu to upload your project folder or individual files.
3.  **Identify Project ID**: Copy the `Project ID` from the lab's connection details panel.

### Phase 2: Configuration
1.  **Update YAML Config**:
    - Open `dags/configs/sales_pipeline.yaml`.
    - Replace `"your-project-id"` with your actual Lab Project ID.

### Phase 2.5: Create Source Data (Important!)
> [!IMPORTANT]
> You must run **Phase 3 (Infrastructure Script)** first! If you haven't run the script, the BigQuery datasets (`mesh_bronze`, etc.) will not exist, and the SQL below will fail.

1.  **Go to BigQuery**: Search for "BigQuery" in the GCP search bar.
2.  **Run Mock Script**:
    - Locate the file `sql/create_source_data.sql` in your project.
    - Copy the entire SQL content.
    - In the BigQuery console, click **+ COMPOSE NEW QUERY**.
    - Paste the code and click **RUN**.
    - *Result*: This creates the `source_sales_mock` table.

### Phase 3: Infrastructure Setup
1.  **Run Setup Script**:
    ```bash
    cd project2-cloud-composer-orchestrator
    chmod +x scripts/setup_infrastructure.sh
    ./scripts/setup_infrastructure.sh
    ```
    - *Expected Result*: Success messages for API enablement, bucket creation, and BigQuery dataset creation.

### Phase 4: Deploying to Cloud Composer (Step-by-Step)

#### 4.0. Create the Composer Environment (If not already created)
If the screen says "Select the composer environment" and there are no environments listed, you must create one:
1.  Click **CREATE** at the top.
2.  Choose **Composer 2**.
3.  **Name**: `airflow-testing`
4.  **Location**: `us-central1`
5.  **Environment Size**: Select **Small** (This is crucial for lab costs and speed).
6.  Leave all other settings as default and click **CREATE** at the bottom.
7.  **🚨 IMPORTANT**: It takes **20-25 minutes** for the environment to be created. 
    - You will see a spinning circle ⏳ next to the name. 
    - **Wait** until it turns into a **Green Checkmark** ✅ before moving to the next step.

#### 4.1. Locate your Composer GCS Bucket
1.  Once you see the ✅ **Green Checkmark**, click the link under the **DAGs folder** column. 
    - This will open a Cloud Storage bucket usually named `us-central1-XXXX-bucket`.
    - You will see several system folders like `dags/`, `plugins/`, `logs/`.

#### 4.2. Upload DAGs and Configs
1.  Click into the **`dags/`** folder inside the bucket.
2.  Click **UPLOAD FILES** and select `dynamic_dag_generator.py` from your local folder.
3.  Click **CREATE FOLDER** and name it `configs`.
4.  Click into the new **`configs/`** folder and upload `sales_pipeline.yaml`.
    - *Final Path Verify*: `dags/dynamic_dag_generator.py` and `dags/configs/sales_pipeline.yaml`.

#### 4.3. Upload Custom Plugins (Operators)
1.  Go back to the **root** of the bucket (click the bucket name in the breadcrumb).
2.  Click into the **`plugins/`** folder.
3.  Click **CREATE FOLDER** and name it `operators`.
4.  Click into the new **`operators/`** folder and upload:
    - `pii_masking_operator.py`
    - `data_quality_operator.py`
    - *Final Path Verify*: `plugins/operators/pii_masking_operator.py`.

#### 4.4. Upload Dataflow Script
1.  Go back to the **root** of the bucket.
2.  Click **CREATE FOLDER** at the root level and name it `dataflow`.
3.  Click into the **`dataflow/`** folder and upload `gold_transform_beam.py`.
    - *Final Path Verify*: `dataflow/gold_transform_beam.py`.

#### 4.5. Install Python Dependencies
1.  Go back to the **Composer** page in the GCP Console.
2.  Click on the name of your environment (e.g., `airflow-testing`).
3.  Click on the **PYPI PACKAGES** tab.
4.  Click **EDIT** at the top.
5.  **Remove any failed packages** that have a red error icon.
6.  Click **ADD PACKAGE** and add these items **WITHOUT version numbers** (this avoids conflicts with the pre-installed Airflow):
    - `apache-beam[gcp]`
    - `apache-airflow-providers-apache-beam`
    - `google-cloud-bigquery`
    - `google-cloud-storage`
    - `google-cloud-secret-manager`
    - `PyYAML`
7.  Click **SAVE**. 
    - **Wait!** The environment will state "Updating..." for about **5-10 minutes**.

### Phase 5: Verification in Airflow
1.  **Open Airflow UI**: Once the environment is "Healthy", click the **Airflow Webserver** link.
2.  **Wait for the DAG**: The DAG `dynamic_pipeline_sales_data` will appear within 2-3 minutes.
3.  **Enable and Trigger**:
    - Click the toggle to "On".
    - Click the "Play" button (Trigger DAG) on the right.
4.  **Monitor Progress**:
    - Observe the Graph View. Each task should turn green.
    - If a task fails, click it and view the **Logs** for debugging.

---

## In-Depth File & Component Details

### Orchestration Layer (`dags/`)

#### 📂 `dynamic_dag_generator.py`
The core engine of the project. It scans the `configs/` directory and dynamically creates Airflow DAGs for every YAML file found.
- **Expert Logic**: It uses a factory pattern to instantiate DAGs, ensuring that adding a new pipeline requires **zero** Python code changes.
- **Task Order**: `Load to Bronze` → `DQ Check` → `Merge to Silver` → `PII Masking` → `Dataflow Gold Transform` → `Final DQ`.

#### 📂 `configs/sales_pipeline.yaml`
A sample configuration file that defines the parameters for a specific pipeline.
- **Fields**: `project_id`, `table_name`, `datasets` (Bronze/Silver/Gold), `pii_columns` (e.g., email, credit_card), and `schedule`.
- **Flexibility**: Allows non-developers to manage pipelines by simply editing text files.

---

### Custom Plugins & Logic (`plugins/`)

#### 📂 `operators/pii_masking_operator.py`
A custom-built Airflow operator that ensures data privacy.
- **Function**: Executes DML `UPDATE` statements in BigQuery to replace sensitive values (like emails or credit cards) with a mask (e.g., `XXXXXXXX`).
- **Impact**: Ensures that developers and analysts see seulement anonymized data in the Silver/Gold layers.

#### 📂 `operators/data_quality_operator.py`
An industrial-grade validation gate.
- **Function**: Takes a list of SQL "assertions" (queries that should return 0 results).
- **Behavior**: If any query returns a non-zero count (e.g., "Find rows where ID is NULL"), the operator raises an `AirflowException`, stopping the pipeline immediately to prevent bad data from leaking into production.

---

### Data Processing & Transformation (`dataflow/` & `sql/`)

#### 📂 `dataflow/gold_transform_beam.py`
An Apache Beam pipeline designed for high-performance transformations.
- **Logic**: Reads cleaned data from BigQuery Silver, applies a 10% tax/markup calculation, categorizes customers into 'PREMIUM' or 'REGULAR', and writes the result to the Gold summary table.
- **Scalability**: Runs on **Cloud Dataflow**, allowing it to scale from 100 rows to 100 million rows seamlessly.

#### 📂 `sql/merge_silver.sql`
The incremental loading logic.
- **Logic**: Uses BigQuery `MERGE` to compare Bronze (raw) and Silver (stable) tables. It updates existing records if they changed and inserts new ones if they don't exist.
- **Property**: This makes the pipeline **Idempotent** (running it multiple times results in the same correct state).

#### 📂 `sql/create_source_data.sql`
A utility script used for local and lab testing.
- **Action**: Automatically creates the four required datasets and populates a mock source table with dummy PII data to verify masking and quality logic.

---

### Infrastructure & Reliability (`scripts/` & `tests/`)

#### 📂 `scripts/setup_infrastructure.sh`
A bash script that automates the entire GCP environment setup.
- **Steps**: Enables 6+ Cloud APIs, creates GCS buckets, builds the BigQuery dataset hierarchy, and initializes a Secret Manager entry for secure webhook notifications.

#### 📂 `tests/test_dag_integrity.py`
A Python test suite using `unittest` and `airflow.models.DagBag`.
- **Verification**: Checks that the dynamic generator actually creates the expected DAGs and that there are no syntax or configuration errors that would crash the Airflow scheduler.

#### 📂 `tests/test_operators.py`
Unit tests with mocking for our custom plugins.
- **Verification**: Uses `unittest.mock` to ensure that the `PIIMaskingOperator` and `DataQualityOperator` generate correct SQL queries and handle failures as expected without actually needing a live BigQuery connection.

---

## Step-by-Step Implementation Flow

1.  **Environment Setup**: Run `setup_infrastructure.sh` to prepare GCP.
2.  **Mock Data Creation**: Run `create_source_data.sql` in the BigQuery console.
3.  **Deployment**: Upload the `dags/` and `plugins/` folders to the Composer GCS bucket.
4.  **Dependencies**: Install the libraries listed in `requirements.txt` via the Composer console.
5.  **Execution**: Enable and Trigger the `dynamic_pipeline_sales_data` DAG in the Airflow UI.


## Verification & Testing
To run local unit tests for the code:
```bash
pytest tests/
```
These tests verify:
- **DAG Integrity**: No syntax errors in generated DAGs.
- **Operator Logic**: Correct SQL query construction for PII masking and DQ checks.
