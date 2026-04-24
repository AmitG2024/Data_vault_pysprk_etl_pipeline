# Data Vault 2.0 Architecture

## Overview

This project implements a Data Vault 2.0 data warehouse architecture for retail analytics using CSV files as the persistence layer.

## Data Vault Components

### Hubs
- **Hub_Customer**: Contains business keys for customers
  - hub_customer_key (SHA-256 hash)
  - customer_id (business key)
  - load_date

- **Hub_Product**: Contains business keys for products
  - hub_product_key (SHA-256 hash)
  - product_id (business key)
  - load_date

### Satellites
- **Satellite_Customer**: Descriptive attributes for customers
  - hub_customer_key
  - name, email, address
  - created_date
  - load_date
  - hash_diff (MD5 for change detection)

- **Satellite_Product**: Descriptive attributes for products
  - hub_product_key
  - name, category, price
  - created_date
  - load_date
  - hash_diff

### Links
- **Link_Sale**: Relationships between customers and products via sales
  - link_sale_key (SHA-256 hash)
  - hub_customer_key
  - hub_product_key
  - sale_id
  - load_date

- **Satellite_Sale**: Transaction attributes
  - link_sale_key
  - quantity, sale_date, total_amount
  - load_date
  - hash_diff

## Data Flow

1. **Raw Layer**: Source CSV files
2. **ETL Processing**: PySpark transformations
3. **Data Vault Layer**: Structured CSV outputs
4. **Analytics Layer**: Aggregated reports

## Benefits

- **Auditability**: Full history of changes
- **Scalability**: Easy to add new sources and attributes
- **Flexibility**: Supports multiple business views
- **Data Quality**: Hash-based integrity checks