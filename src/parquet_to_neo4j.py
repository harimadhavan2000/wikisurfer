#!/usr/bin/env python3
"""Load Wikipedia Parquet data to Neo4j using PySpark for parallel processing."""
import argparse
import sys
import time
from pathlib import Path
from typing import Iterator

from neo4j import GraphDatabase
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, broadcast
import pyspark.sql.functions as F


def create_constraints(driver, database: str = "neo4j"):
    """Create Neo4j constraints and indexes."""
    print("[neo4j] Creating constraints and indexes...")
    with driver.session(database=database) as session:
        # Create constraint on Page(page_id)
        try:
            session.run("CREATE CONSTRAINT page_id_unique IF NOT EXISTS FOR (p:Page) REQUIRE p.page_id IS UNIQUE")
        except Exception as e:
            print(f"Warning: Could not create constraint: {e}", file=sys.stderr)

        # Create index on namespace for faster filtering
        try:
            session.run("CREATE INDEX page_namespace IF NOT EXISTS FOR (p:Page) ON (p.namespace)")
        except Exception as e:
            print(f"Warning: Could not create index: {e}", file=sys.stderr)
    print("[neo4j] Constraints and indexes created")


def batch_write_nodes(partition_iterator: Iterator, neo4j_uri: str, neo4j_user: str, neo4j_password: str, database: str) -> Iterator[int]:
    """Write a partition of nodes to Neo4j in batches."""
    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    batch = []
    batch_size = 5000
    total_written = 0

    try:
        for row in partition_iterator:
            batch.append({
                "page_id": int(row.page_id),
                "title": str(row.title),
                "display_title": str(row.display_title),
                "namespace": int(row.namespace),
            })

            if len(batch) >= batch_size:
                with driver.session(database=database) as session:
                    session.run(
                        """
                        UNWIND $batch AS node
                        MERGE (p:Page {page_id: node.page_id})
                        SET p.title = node.title,
                            p.display_title = node.display_title,
                            p.namespace = node.namespace
                        """,
                        batch=batch
                    )
                total_written += len(batch)
                batch = []

        # Write remaining batch
        if batch:
            with driver.session(database=database) as session:
                session.run(
                    """
                    UNWIND $batch AS node
                    MERGE (p:Page {page_id: node.page_id})
                    SET p.title = node.title,
                        p.display_title = node.display_title,
                        p.namespace = node.namespace
                    """,
                    batch=batch
                )
            total_written += len(batch)

    finally:
        driver.close()

    yield total_written


def batch_write_relationships(partition_iterator: Iterator, neo4j_uri: str, neo4j_user: str, neo4j_password: str, database: str) -> Iterator[int]:
    """Write a partition of relationships to Neo4j in batches with retry logic."""
    import time
    from neo4j.exceptions import TransientError

    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    batch = []
    batch_size = 5000  # Reduced from 10000 to avoid overwhelming Neo4j
    total_written = 0
    max_retries = 10  # Increased from 5 for 300M+ relationships

    def write_batch_with_retry(session, batch_data, retries=0):
        """Write batch with exponential backoff retry for deadlocks."""
        try:
            session.run(
                """
                UNWIND $batch AS rel
                MATCH (source:Page {page_id: rel.source_id})
                MATCH (target:Page {page_id: rel.target_id})
                CREATE (source)-[r:LINKS_TO]->(target)
                SET r.target_namespace = rel.target_namespace
                """,
                batch=batch_data
            )
            return True
        except TransientError as e:
            if retries < max_retries and "Deadlock" in str(e):
                wait_time = (2 ** retries) * 0.5  # Exponential backoff: 0.5, 1, 2, 4, 8s (increased for large dataset)
                time.sleep(wait_time)
                return write_batch_with_retry(session, batch_data, retries + 1)
            else:
                raise

    try:
        for row in partition_iterator:
            batch.append({
                "source_id": int(row.source_id),
                "target_id": int(row.target_id),
                "target_namespace": int(row.target_namespace),
            })

            if len(batch) >= batch_size:
                with driver.session(database=database) as session:
                    write_batch_with_retry(session, batch)
                total_written += len(batch)
                batch = []

        # Write remaining batch
        if batch:
            with driver.session(database=database) as session:
                write_batch_with_retry(session, batch)
            total_written += len(batch)

    finally:
        driver.close()

    yield total_written


def load_pages_to_neo4j(
    spark: SparkSession,
    page_parquet: Path,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    database: str,
    namespaces: list,
) -> DataFrame:
    """Load page nodes from Parquet to Neo4j (excluding redirects)."""
    print(f"[pages] Loading pages from {page_parquet}...")
    start_time = time.time()

    df = spark.read.parquet(str(page_parquet))

    # Filter by namespace if specified
    if namespaces:
        df = df.filter(col("namespace").isin(namespaces))

    # Filter out redirect pages (only load actual articles)
    df = df.filter(col("is_redirect") == 0)
    print(f"[pages] Filtered to non-redirect pages only")

    # Repartition for optimal parallelism (reduced to avoid Neo4j deadlocks with large dataset)
    df = df.repartition(4)

    # Write to Neo4j in parallel
    result_rdd = df.rdd.mapPartitions(
        lambda partition: batch_write_nodes(
            partition, neo4j_uri, neo4j_user, neo4j_password, database
        )
    )

    total_written = result_rdd.reduce(lambda a, b: a + b)
    elapsed = time.time() - start_time

    print(f"[pages] Loaded {total_written:,} pages in {elapsed:.1f}s ({total_written/elapsed:.0f} pages/s)")

    return df


def load_pagelinks_to_neo4j(
    spark: SparkSession,
    pagelinks_parquet: Path,
    linktarget_parquet: Path,
    page_df: DataFrame,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    database: str,
    namespaces: list,
) -> None:
    """Load pagelinks relationships from Parquet to Neo4j using 3-way join (pagelinks → linktarget → page)."""
    print(f"[pagelinks] Loading pagelinks from {pagelinks_parquet}...")
    start_time = time.time()

    # Read pagelinks (pl_from, pl_target_id, pl_from_namespace)
    links_df = spark.read.parquet(str(pagelinks_parquet))
    print(f"[pagelinks] Total pagelinks: {links_df.count():,}")

    # Read linktarget (lt_id, lt_namespace, lt_title)
    linktarget_df = spark.read.parquet(str(linktarget_parquet))
    print(f"[pagelinks] Total linktargets: {linktarget_df.count():,}")

    # Filter linktarget by namespace if specified
    if namespaces:
        linktarget_df = linktarget_df.filter(col("lt_namespace").isin(namespaces))

    # Step 1: Join pagelinks with linktarget to resolve target_id to (namespace, title)
    # pagelinks.target_id = linktarget.lt_id
    links_with_target = links_df.join(
        broadcast(linktarget_df),
        links_df.target_id == linktarget_df.lt_id,
        "inner"
    ).select(
        links_df.source_id,
        linktarget_df.lt_namespace.alias("target_namespace"),
        linktarget_df.lt_title.alias("target_title")
    )
    print(f"[pagelinks] After linktarget join: {links_with_target.count():,}")

    # Step 2: Join with page table to get actual target page_ids
    # We need to match both namespace and title
    page_lookup = page_df.select(
        col("namespace").alias("lookup_namespace"),
        col("title").alias("lookup_title"),
        col("page_id").alias("target_id")
    )

    # Join to resolve target page IDs
    resolved_links = links_with_target.join(
        broadcast(page_lookup),
        (links_with_target.target_namespace == page_lookup.lookup_namespace) &
        (links_with_target.target_title == page_lookup.lookup_title),
        "inner"
    ).select(
        links_with_target.source_id,
        page_lookup.target_id,
        links_with_target.target_namespace
    )

    # Filter out self-links
    resolved_links = resolved_links.filter(col("source_id") != col("target_id"))

    # Remove duplicates
    resolved_links = resolved_links.distinct()

    # Repartition for optimal parallelism (reduced to 2 to avoid Neo4j deadlocks with 300M+ relationships)
    resolved_links = resolved_links.repartition(2)

    print(f"[pagelinks] Resolved links, writing to Neo4j...")

    # Write to Neo4j in parallel
    result_rdd = resolved_links.rdd.mapPartitions(
        lambda partition: batch_write_relationships(
            partition, neo4j_uri, neo4j_user, neo4j_password, database
        )
    )

    total_written = result_rdd.reduce(lambda a, b: a + b)
    elapsed = time.time() - start_time

    print(f"[pagelinks] Loaded {total_written:,} relationships in {elapsed:.1f}s ({total_written/elapsed:.0f} rels/s)")


def main():
    parser = argparse.ArgumentParser(description="Load Wikipedia Parquet data to Neo4j")
    parser.add_argument("--page-parquet", required=True, type=Path, help="Path to page Parquet directory")
    parser.add_argument("--pagelinks-parquet", required=True, type=Path, help="Path to pagelinks Parquet directory")
    parser.add_argument("--linktarget-parquet", required=True, type=Path, help="Path to linktarget Parquet directory")
    parser.add_argument("--neo4j-uri", required=True, help="Neo4j URI (e.g., bolt://localhost:7687)")
    parser.add_argument("--neo4j-user", default="neo4j", help="Neo4j username")
    parser.add_argument("--neo4j-password", required=True, help="Neo4j password")
    parser.add_argument("--database", default="neo4j", help="Neo4j database name")
    parser.add_argument(
        "--namespaces",
        nargs="*",
        default=["0"],
        help="Namespace IDs to include (default: 0 for main namespace)",
    )
    parser.add_argument("--master", default="local[*]", help="Spark master URL (default: local[*])")
    parser.add_argument("--driver-memory", default="16g", help="Spark driver memory (default: 16g)")
    parser.add_argument("--executor-memory", default="16g", help="Spark executor memory (default: 16g)")
    parser.add_argument("--skip-constraints", action="store_true", help="Skip creating constraints/indexes")
    args = parser.parse_args()

    namespaces = [int(ns) for ns in args.namespaces if ns]

    # Create Spark session with optimized configuration
    spark = (SparkSession.builder
             .appName("WikipediaParquetToNeo4j")
             .master(args.master)
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.executor.memory", args.executor_memory)
             .config("spark.sql.shuffle.partitions", "200")
             .config("spark.default.parallelism", "128")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
             .config("spark.sql.autoBroadcastJoinThreshold", "52428800")  # 50MB
             .config("spark.driver.maxResultSize", "4g")
             .getOrCreate())

    try:
        # Create constraints first
        if not args.skip_constraints:
            driver = GraphDatabase.driver(args.neo4j_uri, auth=(args.neo4j_user, args.neo4j_password))
            try:
                create_constraints(driver, args.database)
            finally:
                driver.close()

        # Load pages
        page_df = load_pages_to_neo4j(
            spark,
            args.page_parquet,
            args.neo4j_uri,
            args.neo4j_user,
            args.neo4j_password,
            args.database,
            namespaces,
        )

        # Cache the page DataFrame for the join
        page_df.cache()
        page_df.count()  # Force caching

        # Load pagelinks
        load_pagelinks_to_neo4j(
            spark,
            args.pagelinks_parquet,
            args.linktarget_parquet,
            page_df,
            args.neo4j_uri,
            args.neo4j_user,
            args.neo4j_password,
            args.database,
            namespaces,
        )

        print("\n[SUCCESS] Wikipedia data loaded to Neo4j")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
