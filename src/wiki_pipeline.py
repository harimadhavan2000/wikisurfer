#!/usr/bin/env python3
"""
Orchestration script for Wikipedia to Neo4j pipeline using PySpark.
Combines SQL→Parquet conversion and Parquet→Neo4j loading.
"""
import argparse
import subprocess
import sys
import time
from pathlib import Path


def run_command(cmd: list, description: str) -> None:
    """Run a command and handle errors."""
    print(f"\n{'='*80}")
    print(f"[STEP] {description}")
    print(f"{'='*80}")
    print(f"Command: {' '.join(str(c) for c in cmd)}\n")

    start = time.time()
    result = subprocess.run(cmd, capture_output=False)
    elapsed = time.time() - start

    if result.returncode != 0:
        print(f"\n[ERROR] {description} failed with exit code {result.returncode}", file=sys.stderr)
        sys.exit(result.returncode)

    print(f"\n[SUCCESS] {description} completed in {elapsed:.1f}s")


def main():
    parser = argparse.ArgumentParser(
        description="Wikipedia to Neo4j pipeline using PySpark",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Full pipeline with default settings (namespace 0 only)
  python wiki_pipeline.py \\
    --page-sql data/enwiki-latest-page.sql \\
    --pagelinks-sql data/enwiki-latest-pagelinks.sql \\
    --neo4j-uri bolt://localhost:7687 \\
    --neo4j-password your-password

  # High-performance with all namespaces and tuned resources
  python wiki_pipeline.py \\
    --page-sql data/enwiki-latest-page.sql \\
    --pagelinks-sql data/enwiki-latest-pagelinks.sql \\
    --neo4j-uri bolt://localhost:7687 \\
    --neo4j-password your-password \\
    --namespaces 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 \\
    --driver-memory 32g \\
    --executor-memory 32g

  # Skip SQL→Parquet conversion if already done
  python wiki_pipeline.py \\
    --skip-parquet-conversion \\
    --parquet-dir workspace/parquet \\
    --neo4j-uri bolt://localhost:7687 \\
    --neo4j-password your-password
        """
    )

    # Input files
    parser.add_argument("--page-sql", type=Path, help="Path to page SQL file (e.g., enwiki-latest-page.sql)")
    parser.add_argument("--pagelinks-sql", type=Path, help="Path to pagelinks SQL file")
    parser.add_argument("--linktarget-sql", type=Path, help="Path to linktarget SQL file")

    # Output directory
    parser.add_argument(
        "--parquet-dir",
        type=Path,
        default=Path("workspace/parquet"),
        help="Directory for Parquet files (default: workspace/parquet)",
    )

    # Neo4j connection
    parser.add_argument("--neo4j-uri", required=True, help="Neo4j URI (e.g., bolt://localhost:7687)")
    parser.add_argument("--neo4j-user", default="neo4j", help="Neo4j username (default: neo4j)")
    parser.add_argument("--neo4j-password", required=True, help="Neo4j password")
    parser.add_argument("--database", default="neo4j", help="Neo4j database name (default: neo4j)")

    # Pipeline control
    parser.add_argument(
        "--skip-parquet-conversion",
        action="store_true",
        help="Skip SQL→Parquet conversion (use existing Parquet files)",
    )
    parser.add_argument(
        "--skip-neo4j-load",
        action="store_true",
        help="Only convert to Parquet, skip Neo4j loading",
    )

    # Data filtering
    parser.add_argument(
        "--namespaces",
        nargs="*",
        default=["0"],
        help="Namespace IDs to include (default: 0 for main articles)",
    )

    # Spark configuration
    parser.add_argument("--master", default="local[*]", help="Spark master URL (default: local[*])")
    parser.add_argument("--driver-memory", default="16g", help="Spark driver memory (default: 16g)")
    parser.add_argument("--executor-memory", default="16g", help="Spark executor memory (default: 16g)")

    args = parser.parse_args()

    # Validate inputs
    if not args.skip_parquet_conversion:
        if not args.page_sql or not args.pagelinks_sql or not args.linktarget_sql:
            parser.error("--page-sql, --pagelinks-sql, and --linktarget-sql are required unless --skip-parquet-conversion is set")
        if not args.page_sql.exists():
            parser.error(f"Page SQL file not found: {args.page_sql}")
        if not args.pagelinks_sql.exists():
            parser.error(f"Pagelinks SQL file not found: {args.pagelinks_sql}")
        if not args.linktarget_sql.exists():
            parser.error(f"Linktarget SQL file not found: {args.linktarget_sql}")

    # Get script directory
    script_dir = Path(__file__).parent

    # Step 1: Convert SQL to Parquet
    if not args.skip_parquet_conversion:
        sql_to_parquet_cmd = [
            sys.executable,
            str(script_dir / "sql_to_parquet.py"),
            "--page-sql", str(args.page_sql),
            "--pagelinks-sql", str(args.pagelinks_sql),
            "--linktarget-sql", str(args.linktarget_sql),
            "--output-dir", str(args.parquet_dir),
            "--namespaces", *args.namespaces,
            "--master", args.master,
            "--driver-memory", args.driver_memory,
            "--executor-memory", args.executor_memory,
        ]
        run_command(sql_to_parquet_cmd, "SQL → Parquet Conversion")
    else:
        print(f"[SKIP] SQL → Parquet conversion (using existing files in {args.parquet_dir})")

    # Step 2: Load Parquet to Neo4j
    if not args.skip_neo4j_load:
        page_parquet = args.parquet_dir / "page.parquet"
        pagelinks_parquet = args.parquet_dir / "pagelinks.parquet"
        linktarget_parquet = args.parquet_dir / "linktarget.parquet"

        if not page_parquet.exists():
            print(f"[ERROR] Page Parquet not found: {page_parquet}", file=sys.stderr)
            sys.exit(1)
        if not pagelinks_parquet.exists():
            print(f"[ERROR] Pagelinks Parquet not found: {pagelinks_parquet}", file=sys.stderr)
            sys.exit(1)
        if not linktarget_parquet.exists():
            print(f"[ERROR] Linktarget Parquet not found: {linktarget_parquet}", file=sys.stderr)
            sys.exit(1)

        parquet_to_neo4j_cmd = [
            sys.executable,
            str(script_dir / "parquet_to_neo4j.py"),
            "--page-parquet", str(page_parquet),
            "--pagelinks-parquet", str(pagelinks_parquet),
            "--linktarget-parquet", str(linktarget_parquet),
            "--neo4j-uri", args.neo4j_uri,
            "--neo4j-user", args.neo4j_user,
            "--neo4j-password", args.neo4j_password,
            "--database", args.database,
            "--namespaces", *args.namespaces,
            "--master", args.master,
            "--driver-memory", args.driver_memory,
            "--executor-memory", args.executor_memory,
        ]
        run_command(parquet_to_neo4j_cmd, "Parquet → Neo4j Loading")
    else:
        print("[SKIP] Neo4j loading")

    print(f"\n{'='*80}")
    print("[PIPELINE COMPLETE]")
    print(f"{'='*80}")


if __name__ == "__main__":
    main()
