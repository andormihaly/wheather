# Weather Data Engineering Pipeline

An end-to-end Azure data engineering pipeline for ingesting, processing, transforming, and aggregating weather data using Azure cloud services.

The solution implements a layered data architecture with automated ingestion, distributed processing with Apache Spark, pipeline orchestration, and centralized secret management.

## Architecture

The platform separates data ingestion, transformation, aggregation, orchestration, and storage into dedicated Azure components.

```text
                    Weather API
                         │
                         ▼
                 ┌─────────────────┐
                 │ Azure Function  │
                 │     Python      │
                 └────────┬────────┘
                          │
                          ▼
                ┌───────────────────┐
                │     Raw Layer     │
                │   Weather JSON    │
                └─────────┬─────────┘
                          │
                          ▼
                 ┌─────────────────┐
                 │Azure Databricks │
                 │     PySpark     │
                 └────────┬────────┘
                          │
                          ▼
                ┌───────────────────┐
                │    Clean Layer    │
                │      Parquet      │
                └─────────┬─────────┘
                          │
                          ▼
                 ┌─────────────────┐
                 │Azure Databricks │
                 │   Aggregation   │
                 └────────┬────────┘
                          │
                          ▼
                ┌───────────────────┐
                │    Gold Layer     │
                │ Aggregated Data   │
                └───────────────────┘

                 Azure Data Factory
                         │
                         └── Pipeline Orchestration

                    Azure Key Vault
                         │
                         └── Secret Management
```

## Data Pipeline

### 1. Data Ingestion

Weather data is retrieved through a Python-based Azure Function and written into Azure Storage.

The ingestion process collects weather information for multiple European cities:

* Budapest
* London
* Berlin
* Bucharest
* Prague

Incoming data is stored as JSON in the **Raw** layer, preserving the original source data before transformation.

## 2. Raw Layer

The Raw layer acts as the landing zone for incoming weather data.

```text
Weather API
     │
     ▼
Azure Function
     │
     ▼
Raw Storage
     │
     └── JSON weather data
```

Raw source data is retained separately from transformed datasets so processing can be repeated without retrieving the source data again.

## 3. Data Transformation

Azure Databricks and PySpark are used to process the raw JSON datasets.

The transformation pipeline:

* recursively reads incoming JSON files
* extracts the required weather attributes
* converts timestamps into processing-friendly formats
* removes duplicate records
* prepares structured datasets
* writes processed data into the Clean layer

The resulting data is stored using **Parquet** for efficient analytical processing.

## 4. Clean Layer

The Clean layer contains normalized and structured weather observations.

```text
Raw JSON
    │
    ▼
Databricks / PySpark
    │
    ├── Schema transformation
    ├── Timestamp processing
    ├── Deduplication
    └── Data normalization
    │
    ▼
Clean Parquet
```

Data is partitioned to support incremental processing and efficient access to daily datasets.

## 5. Gold Layer

A second Databricks processing stage creates aggregated datasets from the cleaned weather data.

Daily weather statistics include:

* average temperature
* minimum temperature
* maximum temperature

The resulting datasets are stored in the **Gold** layer and are suitable for reporting, analytics, or downstream consumption.

```text
Clean Data
     │
     ▼
PySpark Aggregation
     │
     ├── AVG temperature
     ├── MIN temperature
     └── MAX temperature
     │
     ▼
Gold Data
```

## Pipeline Orchestration

**Azure Data Factory** orchestrates the transformation workflow.

The weather pipeline coordinates the Databricks processing stages:

```text
weather_pipeline
       │
       ▼
clean_weather_data
       │
       ▼
aggregate_weather_data
```

This separates orchestration from the individual data-processing implementations and allows the complete transformation workflow to be executed as a coordinated pipeline.

## Incremental Processing

The pipeline supports incremental processing rather than rebuilding the complete dataset during every execution.

Weather observations are organized by date and processed into the appropriate storage partitions.

PySpark deduplication prevents duplicate observations from being propagated into downstream datasets.

This approach allows the data platform to grow over time while keeping processing focused on newly ingested data.

## Secret Management

Sensitive configuration is stored in **Azure Key Vault** instead of being embedded directly in notebooks or source code.

Databricks accesses secrets through a configured Key Vault-backed secret scope.

```text
Azure Key Vault
       │
       ▼
Databricks Secret Scope
       │
       ▼
PySpark Notebooks
       │
       ▼
Azure Storage
```

This keeps storage credentials and other sensitive configuration outside the processing code.

## Azure Function Deployment

The Python ingestion component is deployed as an **Azure Function App**.

Deployment is automated using **GitHub Actions**, allowing updates to the ingestion code to be deployed from the repository.

```text
Push to main
      │
      ▼
GitHub Actions
      │
      ▼
Build Python Function
      │
      ▼
Azure Function App
```

## Storage Architecture

The data platform uses multiple logical storage layers:

```text
Storage Account
│
├── raw/
│   └── Original weather JSON
│
├── clean/
│   └── Structured Parquet datasets
│
├── gold/
│   └── Aggregated analytical datasets
│
└── historical/
    └── Historical weather data
```

Each layer has a clearly separated responsibility within the pipeline.

### Raw

Original source data exactly as received by the ingestion process.

### Clean

Validated and transformed datasets optimized for further processing.

### Gold

Aggregated datasets prepared for analytical consumption.

### Historical

Historical datasets retained separately from the active processing layers.

## Technology Stack

### Data Engineering

* Python
* PySpark
* Apache Spark
* Parquet

### Azure

* Azure Databricks
* Azure Data Factory
* Azure Functions
* Azure Storage
* Azure Key Vault

### DevOps

* Git
* GitHub
* GitHub Actions

## Key Architectural Characteristics

* End-to-end Azure data engineering pipeline
* Serverless weather data ingestion
* Layered Raw / Clean / Gold data architecture
* Distributed data processing with PySpark
* Incremental data processing
* Date-based data partitioning
* Duplicate-data handling
* Pipeline orchestration with Azure Data Factory
* Centralized secret management with Azure Key Vault
* Automated Azure Function deployment with GitHub Actions
* Separation of ingestion, transformation, aggregation, and orchestration responsibilities

## Repository

GitHub: https://github.com/andormihaly/wheather
