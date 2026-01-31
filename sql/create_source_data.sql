-- Run this script in the BigQuery Console to create dummy source data
-- for the Sales Pipeline project.

-- Ensure the datasets exist before creating tables
-- We remove the location option to allow BigQuery to use the default location
CREATE SCHEMA IF NOT EXISTS `mesh_bronze`;
CREATE SCHEMA IF NOT EXISTS `mesh_silver`;
CREATE SCHEMA IF NOT EXISTS `mesh_gold`;
CREATE SCHEMA IF NOT EXISTS `mesh_audit`;

-- 1. Create the source table structure
CREATE OR REPLACE TABLE `mesh_bronze.source_sales_mock` (
    id STRING,
    customer_email STRING,
    credit_card STRING,
    value FLOAT64,
    updated_at TIMESTAMP
);

-- 2. Insert dummy data (including PII)
INSERT INTO `mesh_bronze.source_sales_mock` (id, customer_email, credit_card, value, updated_at)
VALUES 
    ('TXN001', 'alice@example.com', '1234-5678-9012-3456', 1500.50, CURRENT_TIMESTAMP()),
    ('TXN002', 'bob@pvt.net', '9876-5432-1098-7654', 850.00, CURRENT_TIMESTAMP()),
    ('TXN003', 'charlie@gmail.com', '5555-4444-3333-2222', 2100.25, CURRENT_TIMESTAMP()),
    ('TXN004', 'admin@internal.io', '0000-0000-0000-0000', 45.00, CURRENT_TIMESTAMP());

SELECT 'Mock data successfully created!' as result;
