# Neo4j Ingestion Strategy for Wikipedia Link Dump

## Data model
- Represent each article (namespace 0) as a `Page` node with `page_id` and `title` properties. Title is the canonical MediaWiki title (underscores preserved).
- Represent hyperlinks as `(:Page)-[:LINKS_TO]->(:Page)` relationships.
- Retain namespaces for non-main-space links by creating `Page` nodes only when a referenced title exists in the `page` dump. Links whose target is missing (e.g., redlinks) can be skipped or stored as stubs.

## Source dumps
- `enwiki-latest-page.sql.gz`: Provides `page_id`, `page_namespace`, and `page_title` needed for node creation and resolving link targets.
- `enwiki-latest-pagelinks.sql.gz`: Provides outgoing links for each page (`pl_from`, `pl_namespace`, `pl_title`).

## Processing pipeline
1. Stream the `page` dump, parsing INSERT batches and storing `(namespace, title) -> page_id` mappings in a disk-backed SQLite database. Simultaneously write a `page_nodes.csv` file containing `page_id,title,namespace` so it can be bulk imported.
2. Stream the `pagelinks` dump. For each tuple, look up the target page id in the SQLite mapping. When a target exists, append to a `links.csv` file with columns `source_id,target_id`. Skip self-links and unresolved redlinks.
3. Use `neo4j-admin database import` (offline, fastest) to create the database from the CSV pair. Alternatively, chunked `LOAD CSV` can be used against a running database when offline import is not possible.

## Neo4j preparation
- Ensure the target database is offline if using `neo4j-admin import`.
- Create uniqueness constraints after import for `Page(page_id)` and optionally on `Page(title)`.
- Tune `dbms.memory.heap.initial_size` and `dbms.memory.heap.max_size` to handle batch commits if using online import.

## Operational considerations
- The full English dump is large (~6.5GB compressed for `page`, ~22GB for `pagelinks`); expect >100GB transient disk usage for CSV and SQLite mapping.
- Parsing is CPU-bound; use gzip streaming + Python's `multiprocessing` only if profiling shows it is necessary.
- For repeated imports, retain the SQLite mapping to avoid reprocessing `page` dump.

