# Batch 16 Python Task 8

## Chunked Processing of Large Prescription Claims

This project implements a memory-efficient pharmaceutical
claims processing pipeline using Python generators,
Pandas chunking and PostgreSQL.

## Business Objective

Process large prescription claim files within limited memory
while validating commercial business rules, quarantining
invalid records and aggregating territory-level drug sales.

## Features

- Reproducible generation of 250,000 prescription claims
- Generator-based CSV ingestion
- Configurable chunk size
- Territory and drug-code normalization
- Missing rebate imputation
- Commercial business-rule validation
- Incremental quarantine CSV writing
- Running cross-chunk aggregation
- Transactional PostgreSQL persistence
- Idempotent database loading
- Record reconciliation
- Execution-time monitoring
- Peak traced memory monitoring
- Terminal and persistent disk logging

## Installation

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

## Configuration

Copy config/settings.example.ini to config/settings.ini
and provide the local PostgreSQL credentials.

## Generate Sample Data

```powershell
python src\generate_sample_claims.py
```

## Run Processor

```powershell
python src\chunked_claims_processor.py
```

## Expected Results

- Source records: 250,000
- Chunk size: 10,000
- Total chunks: 25
- Maximum summary records: 20
- Source records = Valid records + Quarantined records
- Sum of claim_count = Valid records
- Gross sales >= Net sales

## Database Table

stg_claims_territory_summary

## Quarantine Output

output/quarantined_claims.csv

## Application Logs

logs/chunked_processor.log