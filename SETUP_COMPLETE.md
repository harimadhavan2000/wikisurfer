# Setup Complete! ✓

Neo4j is running and the pipeline is ready to use.

## Neo4j Status

**Container:** `wiki-neo4j` (Running)
- **HTTP UI:** http://localhost:7474
- **Bolt URI:** bolt://localhost:7687
- **Username:** neo4j
- **Password:** wikipedia123

## Quick Start

### Option 1: Run the complete pipeline

```bash
./run_example.sh
```

This will:
1. Convert SQL dumps to Parquet format (~5-10 min)
2. Load Parquet data to Neo4j (~5-10 min)
3. Total time: ~10-20 minutes for 38GB of data

### Option 2: Run manually with custom settings

```bash
python3 src/wiki_pipeline.py \
  --page-sql data/enwiki-latest-page.sql \
  --pagelinks-sql data/enwiki-latest-pagelinks.sql \
  --neo4j-uri bolt://localhost:7687 \
  --neo4j-password wikipedia123 \
  --driver-memory 32g \
  --executor-memory 32g \
  --namespaces 0
```

### Option 3: Install dependencies first

```bash
# Install PySpark and dependencies
pip install -r requirements.txt

# Verify installation
python3 -c "import pyspark; print(f'PySpark {pyspark.__version__} ready!')"

# Run pipeline
./run_example.sh
```

## Neo4j Management

### Access Neo4j Browser

Open in your browser: http://localhost:7474

- Username: `neo4j`
- Password: `wikipedia123`

### Check Neo4j Logs

```bash
docker logs wiki-neo4j -f
```

### Stop Neo4j

```bash
docker stop wiki-neo4j
```

### Start Neo4j Again

```bash
docker start wiki-neo4j
```

### Remove Neo4j (including data)

```bash
docker rm -f wiki-neo4j
docker volume rm wiki-neo4j-data wiki-neo4j-logs
```

## Expected Performance

With your 32-core system:

- **SQL → Parquet conversion:** ~5-10 minutes
- **Parquet → Neo4j loading:** ~5-10 minutes
- **Total throughput:** 50+ MB/s
- **CPU usage:** ~95%

## Verify Setup

```bash
# Check Neo4j is running
docker ps | grep wiki-neo4j

# Test Neo4j connection
python3 -c "
from neo4j import GraphDatabase
driver = GraphDatabase.driver('bolt://localhost:7687', auth=('neo4j', 'wikipedia123'))
with driver.session() as session:
    result = session.run('RETURN 1 as num')
    print(f'✓ Neo4j connection successful: {result.single()[0]}')
driver.close()
"
```

## Next Steps

1. **Install dependencies** (if not already done):
   ```bash
   pip install -r requirements.txt
   ```

2. **Run the pipeline**:
   ```bash
   ./run_example.sh
   ```

3. **Monitor progress**:
   - Watch terminal output for progress
   - Check Spark UI at http://localhost:4040 (while running)
   - Check Neo4j Browser at http://localhost:7474

4. **Query your Wikipedia graph**:
   ```cypher
   // Count all pages
   MATCH (p:Page) RETURN count(p)

   // Find most linked-to pages
   MATCH (p:Page)<-[r:LINKS_TO]-()
   RETURN p.title, p.display_title, count(r) as links
   ORDER BY links DESC
   LIMIT 10
   ```

## Files Overview

- `run_example.sh` - Quick start script (configured with password)
- `src/wiki_pipeline.py` - Main orchestration script
- `src/sql_to_parquet.py` - SQL → Parquet converter
- `src/parquet_to_neo4j.py` - Parquet → Neo4j loader
- `requirements.txt` - Python dependencies
- `docker-compose.yml` - Docker Compose config (alternative)
- `.env` - Environment variables
- `README_PYSPARK.md` - Full documentation

## Troubleshooting

**Neo4j not responding?**
```bash
docker logs wiki-neo4j
```

**Connection refused?**
```bash
# Wait 30 seconds for Neo4j to fully start
sleep 30
```

**Out of memory during pipeline?**
```bash
# Reduce memory in run_example.sh:
DRIVER_MEMORY="16g"
EXECUTOR_MEMORY="16g"
```

Ready to load Wikipedia to Neo4j! 🚀
