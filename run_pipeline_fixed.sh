#!/bin/bash
# Updated pipeline script with linktarget support to fix redirect resolution

# Configuration
NEO4J_URI="bolt://localhost:7687"
NEO4J_PASSWORD="wikipedia123"
DRIVER_MEMORY="32g"  # Adjust based on available RAM
EXECUTOR_MEMORY="32g"  # Adjust based on available RAM

# Data files
PAGE_SQL="data/enwiki-latest-page.sql"
PAGELINKS_SQL="data/enwiki-latest-pagelinks.sql"
LINKTARGET_SQL="data/enwiki-latest-linktarget.sql"

# Check if linktarget file exists
if [ ! -f "$LINKTARGET_SQL" ]; then
    echo "ERROR: Linktarget SQL file not found: $LINKTARGET_SQL"
    echo "This file is required to resolve Wikipedia redirects properly."
    echo ""
    echo "Download it with:"
    echo "  cd data && wget https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-linktarget.sql.gz"
    echo "  gunzip enwiki-latest-linktarget.sql.gz"
    exit 1
fi

# Run the pipeline
echo "Starting FIXED Wikipedia to Neo4j pipeline..."
echo "This version properly resolves redirects using the linktarget table"
echo "Using all 32 CPU cores with PySpark"
echo ""

python3 src/wiki_pipeline.py \
  --page-sql "$PAGE_SQL" \
  --pagelinks-sql "$PAGELINKS_SQL" \
  --linktarget-sql "$LINKTARGET_SQL" \
  --neo4j-uri "$NEO4J_URI" \
  --neo4j-password "$NEO4J_PASSWORD" \
  --driver-memory "$DRIVER_MEMORY" \
  --executor-memory "$EXECUTOR_MEMORY" \
  --namespaces 0

echo ""
echo "Pipeline complete! Your Wikipedia graph now has properly resolved connections."
echo "Expected: 300M+ relationships (vs 6M with the old schema)"
