# Wikipedia Data Quality Fixes

## Problems Identified

### 1. Schema Change in Pagelinks Table (CRITICAL)
**Issue:** Wikipedia changed the pagelinks table schema in early 2024. The third field changed from `target_title` (string) to `target_id` (bigint), which is a foreign key to the new `linktarget` table.

**Impact:**
- Only 6.2M relationships loaded instead of 300M+
- 99% data loss during join operation
- Missing obvious connections (e.g., United States → California)

**Evidence:**
- United States had 2,034 pagelinks in Parquet but only 22 made it to Neo4j
- The "target_title" field contained numeric IDs like "327", "81198803"

### 2. No Redirect Filtering
**Issue:** Redirect pages were being loaded into Neo4j alongside actual articles.

**Impact:**
- Extra indirect paths through redirect pages
- Cluttered graph with non-article nodes

## Fixes Applied

### 1. Updated sql_to_parquet.py
- ✅ Added `LongType` import for bigint fields
- ✅ Changed pagelinks schema: `target_title (String)` → `target_id (Long)`
- ✅ Kept `is_redirect` field in page Parquet (was being dropped)
- ✅ Added `convert_linktarget_to_parquet()` function
- ✅ Added `--linktarget-sql` parameter

### 2. Updated parquet_to_neo4j.py
- ✅ Added redirect filtering: `df.filter(col("is_redirect") == 0)`
- ✅ Implemented 3-way join: pagelinks → linktarget → page
- ✅ Added `--linktarget-parquet` parameter
- ✅ Added progress logging for join operations

### 3. Updated wiki_pipeline.py
- ✅ Added `--linktarget-sql` parameter
- ✅ Updated validation to check for linktarget file
- ✅ Updated command building to include linktarget

### 4. Created New Run Scripts
- ✅ `run_pipeline_fixed.sh` - Complete pipeline with linktarget
- ✅ `load_parquet_to_neo4j_fixed.sh` - Load from existing Parquet

## How the Fix Works

### Old (Broken) Approach:
```
pagelinks (source_id, "327")
  → JOIN with page (page_id, "California")
  → FAIL (no match)
```

### New (Fixed) Approach:
```
pagelinks (source_id, 12345)
  → JOIN with linktarget (12345, 0, "California")
  → JOIN with page (page_id, "California")
  → SUCCESS
```

## Next Steps

### 1. Download Linktarget Dump (if not already)
```bash
cd data
wget https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-linktarget.sql.gz
gunzip enwiki-latest-linktarget.sql.gz
```

### 2. Clear Existing Neo4j Data
```bash
# Stop and restart Neo4j to clear the database
docker restart wiki-neo4j

# Or use Cypher to delete all data
docker exec -it wiki-neo4j cypher-shell -u neo4j -p wikipedia123 \
  "MATCH (n) DETACH DELETE n"
```

### 3. Run the Fixed Pipeline
```bash
# Option A: Full pipeline (SQL → Parquet → Neo4j)
./run_pipeline_fixed.sh

# Option B: Just reprocess Parquet → Neo4j (if Parquet already exists)
# First, regenerate Parquet files with linktarget:
rm -rf workspace/parquet/*
./run_pipeline_fixed.sh
```

## Expected Results

### Before Fix:
- **Pages:** 18.7M (including redirects)
- **Relationships:** 6.2M (99% lost)
- **Connections:** Missing most links

### After Fix:
- **Pages:** ~14-16M (redirects filtered out)
- **Relationships:** 300M+ (properly resolved)
- **Connections:** All major links present

### Verification Queries

```cypher
// Check page count (should be ~14-16M, down from 18.7M)
MATCH (p:Page) RETURN count(p)

// Check relationship count (should be 300M+, up from 6M)
MATCH ()-[r:LINKS_TO]->() RETURN count(r)

// Test specific connection (should now exist)
MATCH (us:Page {display_title: 'United States'})-[:LINKS_TO]->(ca:Page {display_title: 'California'})
RETURN us.display_title, ca.display_title

// Check United States outbound links (should be hundreds, not 22)
MATCH (us:Page {display_title: 'United States'})-[:LINKS_TO]->()
RETURN count(*) as links
```

## Files Modified

- `src/sql_to_parquet.py` - Schema fixes, linktarget parsing
- `src/parquet_to_neo4j.py` - 3-way join, redirect filtering
- `src/wiki_pipeline.py` - Linktarget support
- `run_pipeline_fixed.sh` - New run script (created)
- `load_parquet_to_neo4j_fixed.sh` - New load script (created)

## Technical Details

### Linktarget Table Schema
```
lt_id: BIGINT (Primary Key)
lt_namespace: INT
lt_title: STRING
```

### Join Strategy
1. **pagelinks → linktarget**: Match on `target_id = lt_id`
2. **linktarget → page**: Match on `(lt_namespace, lt_title) = (namespace, title)`
3. **Filter**: Only keep pages where `is_redirect = 0`

### Performance Considerations
- Linktarget table is broadcast for efficient joins (~1.1GB compressed)
- Page table is cached and broadcast (~2GB in memory)
- Expected processing time: 20-30 minutes for full pipeline

## References

- [MediaWiki Pagelinks Table](https://www.mediawiki.org/wiki/Manual:Pagelinks_table)
- [MediaWiki Linktarget Table](https://www.mediawiki.org/wiki/Manual:Linktarget_table)
- [SparkWiki Project](https://github.com/epfl-lts2/sparkwiki) (inspiration for approach)
