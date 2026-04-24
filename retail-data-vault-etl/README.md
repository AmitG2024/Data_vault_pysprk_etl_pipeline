# Retail Data Vault ETL Pipeline

This project demonstrates a Data Engineering ETL pipeline using Python and Apache Spark, implementing Data Vault 2.0 modeling for a retail analytics use case. The pipeline processes CSV data sources and creates Data Vault structures (Hubs, Satellites, Links) stored as CSV files.

## Project Overview

Based on my experience as a Senior Cloud Data Engineer with expertise in AWS, Snowflake, Data Vault 2.0, and ETL pipelines, this project showcases:

- **Data Vault 2.0 Implementation**: Hubs for business keys, Satellites for descriptive attributes, and Links for relationships
- **PySpark ETL**: Data ingestion, transformation, and loading using Apache Spark
- **CSV-based Data Storage**: Simulating data lakehouse without database dependencies
- **Incremental Data Processing**: Handling new data (simulating CDC)
- **Data Quality and Auditing**: Hash keys for data integrity

## Architecture

```
Raw Data (CSV)
    ↓
PySpark ETL Pipeline
    ↓
Data Vault 2.0 Structures (CSV)
    - Hub_Customer
    - Satellite_Customer
    - Hub_Product
    - Satellite_Product
    - Link_Sale
    - Satellite_Sale
```

## Data Sources

- `customers.csv`: Customer master data
- `products.csv`: Product catalog
- `sales.csv`: Transaction data
- `customers_incremental.csv`: New customer data (simulating CDC)

## Setup and Run

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Ensure Java is installed (required for Spark)

3. Run the ETL pipeline:
   ```bash
   python src/etl_pipeline.py
   ```

4. Check processed data in `data/processed/`

## Key Features

- **Hash Key Generation**: Using SHA-256 for hub keys and MD5 for satellite hash diffs
- **Deduplication**: Ensuring unique business keys in hubs
- **Audit Trail**: Load timestamps and hash diffs for change tracking
- **Scalable Design**: Configuration-driven approach for adding new entities

## Technologies Used

- Python 3.x
- Apache Spark (PySpark)
- Data Vault 2.0 Methodology
- CSV for data persistence

## Future Enhancements

- Add Prepared and Curated layers
- Implement dimensional modeling (Kimball)
- Add data quality checks
- Containerize with Docker
- Add CI/CD pipeline

## Contact

Amit Gautam - agamitgautam1@gmail.com

LinkedIn: linkedin.com/in/amit-gautam