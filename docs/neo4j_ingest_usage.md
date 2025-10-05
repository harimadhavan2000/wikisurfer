# Loading the English Wikipedia link graph into Neo4j

This repository ships `src/wiki_to_neo4j.py`, a streaming tool that converts the `enwiki` SQL dumps into Neo4j bulk-import CSV files and (optionally) invokes `neo4j-admin` for you. The workflow below assumes Neo4j 5.x on Linux/macOS; adjust paths as needed for Windows.

## 1. Download required dumps (example paths)
```bash
wget https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-page.sql.gz
wget https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pagelinks.sql.gz
```

## 2. Generate CSVs and run the bulk import
```bash
python3 src/wiki_to_neo4j.py \
  --page-dump /path/to/enwiki-latest-page.sql.gz \
  --pagelinks-dump /path/to/enwiki-latest-pagelinks.sql.gz \
  --workspace /data/wiki-neo4j \
  --neo4j-home /var/lib/neo4j \
  --database wikipedia \
  --namespaces 0 14
```
- `--workspace` controls where the script writes `page_nodes.csv`, `page_links.csv`, and `page_index.sqlite`.
- `--namespaces` defaults to `0` (main articles). Add other namespace ids (e.g., `14` for categories) when you also want those nodes and links.
- Expect ~100 GB of temporary disk during CSV generation for the full English dump.
- The script invokes `neo4j-admin database import full` when `--neo4j-home` is supplied; omit it if you prefer to launch the import manually.

You can resume a previously interrupted run by re-using the same `--workspace` and adding `--resume` (the script will verify the CSVs exist and skip regeneration before triggering the Neo4j import).

If you want to generate CSVs without running `neo4j-admin` yet, add `--skip-import` to the command. The script will print the exact `neo4j-admin database import full` invocation you can run later.

> **Important:** Shut down the target database before running `neo4j-admin database import full`. The command replaces the database contents.

After the import succeeds, start Neo4j and create helpful constraints:
```cypher
CREATE CONSTRAINT page_id_unique IF NOT EXISTS
FOR (p:Page) REQUIRE p.page_id IS UNIQUE;

CREATE INDEX page_title_lookup IF NOT EXISTS
FOR (p:Page) ON (p.title);
```

## 4. Inspecting the data
With Neo4j running, a quick sanity check:
```cypher
MATCH (p:Page)-[r:LINKS_TO]->(q:Page)
RETURN p.title, count(r) AS outgoing
ORDER BY outgoing DESC
LIMIT 10;
```

## 5. Troubleshooting tips
- If `page_index.sqlite` grows beyond available disk, move the workspace to a larger volume or prune namespaces.
- The SQL parser streams line-by-line; nevertheless, extremely corrupted dumps will raise `ValueError`. Re-download the dump if that happens.
- When adding namespaces beyond `0`, ensure both `--namespaces` and Neo4j storage settings (`dbms.memory.heap.max_size`) are sized accordingly.

