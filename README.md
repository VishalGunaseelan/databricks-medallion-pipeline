# Databricks Medallion Architecture Pipeline

## Overview
This project implements an end-to-end Data Engineering pipeline using:

- PySpark
- Delta Lake
- Databricks
- Medallion Architecture (Bronze → Silver → Gold)

## Features
- Raw data ingestion (Bronze Layer)
- Data cleaning & transformation (Silver Layer)
- Business aggregations (Gold Layer)
- Incremental load using Delta MERGE
- Change Data Capture handling

## Tech Stack
- PySpark
- Delta Lake
- Databricks Community Edition

## Business Use Case
Simulated order processing system generating:
- Revenue per product
- Revenue per day

## Future Improvements
- Partitioning
- Z-Ordering
- Streaming ingestion
- Orchestration using Airflow
