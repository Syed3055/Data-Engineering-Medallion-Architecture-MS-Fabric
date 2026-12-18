# 🚀 Microsoft Fabric Medallion Architecture
## End-to-End Healthcare Data Engineering Project

### 📌 Project Overview

This project demonstrates an end-to-end Data Engineering solution using Microsoft Fabric, PySpark, SQL, and Delta Lake.

The project processes healthcare data from HospitalDB using Medallion Architecture (Bronze, Silver, Gold).

### 🛠️ Technology Stack

- Microsoft Fabric
- Microsoft Fabric Data Factory
- Microsoft Fabric Lakehouse
- PySpark
- Spark SQL
- Delta Lake
- Power BI
- GitHub

### 🏗️ Architecture

HospitalDB (SQL Server)
        |
        v
Microsoft Fabric Data Pipeline
        |
        v
Bronze Layer (Raw Data)
        |
        v
Silver Layer (Cleaned & Validated Data)
        |
        v
Gold Layer (Business-Ready Data)
        |
        v
Power BI Reports

### 📂 Source Tables

The HospitalDB database contains four tables:

1. Doctors
2. Patients
3. Admissions
4. Bills

### 🥉 Bronze Layer

- Extract source data from SQL Server.
- Ingest raw data into Microsoft Fabric Lakehouse.
- Preserve source data for auditing and reprocessing.
- Store raw data using Delta tables.

### 🥈 Silver Layer

Data transformation and cleansing using PySpark.

Key operations:

- Remove special characters from column names.
- Convert column names to lowercase.
- Standardize date formats.
- Handle NULL values.
- Remove unwanted special characters.
- Convert columns into appropriate data types.
- Validate mandatory fields.
- Apply data quality rules.
- Separate invalid records into quarantine tables.

### 🥇 Gold Layer

Prepare business-ready datasets for analytics.

Potential analytics include:

- Total Patients
- Total Admissions
- Hospital Revenue
- Doctor Performance
- Insurance Payments
- Monthly Admissions
- Patient Demographics

### 🔄 Incremental Data Loading

Implemented using watermark-based processing.

Workflow:

1. Read the last watermark from the control table.
2. Identify new or modified source records.
3. Extract incremental records.
4. Apply PySpark transformations.
5. Perform data quality validation.
6. Load validated records into Delta tables.
7. Update the watermark after successful processing.

### ✅ Data Quality Framework

Table-specific validation rules are applied.

Examples:

Doctors:
- DoctorID must not be NULL.
- Consultation Fee must be valid.

Patients:
- PatientID must not be NULL.

Admissions:
- AdmissionID must not be NULL.
- PatientID must not be NULL.

Bills:
- BillID must not be NULL.
- Total Amount must be non-negative.
- Discount must be non-negative.

Invalid records are moved to quarantine for investigation.

### 📊 Pipeline Monitoring

The project uses operational control tables.

#### 1. control.watermark
Tracks the last successfully processed timestamp.

#### 2. control.pipeline_log
Tracks pipeline execution details.

- Run ID
- Start Time
- End Time
- Execution Status

#### 3. control.error_log
Captures processing failures and error details.

#### 4. control.notification_log
Stores pipeline warnings and notifications.

### ⚠️ Exception Handling

The ETL framework includes:

- Try-except exception handling.
- Error logging.
- Table-level failure tracking.
- Quarantine handling.
- Pipeline execution monitoring.
- Controlled continuation after table-level errors.

### 📁 Repository Structure

Microsoft-Fabric-Medallion-Architecture/
│
├── README.md
│
├── notebooks/
│   └── Hospital_ETL_Pipeline.ipynb
│
├── pipelines/
│
├── sql/
│
├── config/
│
└── docs/

### 🔐 Security Considerations

- Avoid hardcoding database credentials.
- Apply least-privilege access.
- Protect sensitive healthcare information.
- Use secure Microsoft Fabric connections.
- Do not commit real patient data to GitHub.

### 🎯 Project Objectives

- Build an end-to-end data engineering pipeline.
- Implement Medallion Architecture.
- Perform incremental data processing.
- Improve source data quality.
- Implement reusable ETL transformations.
- Track pipeline execution and errors.
- Prepare curated datasets for reporting.

### 📈 Future Enhancements

- Implement automated CI/CD using GitHub Actions.
- Introduce configuration-driven ETL processing.
- Implement Delta Lake MERGE operations.
- Add automated data quality testing.
- Integrate Power BI dashboards.
- Implement pipeline failure notifications.

### 👨‍💻 Author

**Syed SYED**

Data Analyst | Microsoft Fabric | PySpark | SQL | Power BI

### ⭐ Project Status

Work in Progress

This repository demonstrates practical Microsoft Fabric
data engineering concepts using a healthcare data processing
scenario.
