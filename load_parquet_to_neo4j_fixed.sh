#!/bin/bash
# Load existing Parquet files to Neo4j (FIXED version with linktarget support)

python3 src/parquet_to_neo4j.py \
  --page-parquet workspace/parquet/page.parquet \
  --pagelinks-parquet workspace/parquet/pagelinks.parquet \
  --linktarget-parquet workspace/parquet/linktarget.parquet \
  --neo4j-uri bolt://localhost:7687 \
  --neo4j-user neo4j \
  --neo4j-password wikipedia123 \
  --driver-memory 32g \
  --executor-memory 32g \
  --namespaces 0
