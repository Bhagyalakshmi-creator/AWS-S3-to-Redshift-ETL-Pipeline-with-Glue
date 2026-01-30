# AWS S3 → Glue → Athena ETL Pipeline

## Objective
Ingest CSV data from S3, transform using AWS Glue, and query via Athena.

## Steps to Run

1. Upload your CSV to an S3 bucket.
2. Create a Glue crawler to generate a Data Catalog table.
3. Create a Glue ETL job (Python, PySpark) using `sales_etl_job.py`.
4. Output transformed data to S3 in Parquet format.
5. Create an Athena table pointing to the Parquet folder.
6. Query data in Athena to verify results.

## Files
- `Online Sales Data.csv` : Example CSV dataset
- `sales_etl_job.py` : Glue ETL script
