#!/usr/bin/env python3
"""Convert Wikipedia SQL dumps to Parquet format using PySpark for parallel processing."""
import argparse
import re
import sys
from pathlib import Path
from typing import Iterator, List, Optional

from pyspark.sql import SparkSession, Row
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, LongType
from pyspark.sql.functions import col, regexp_replace


ESCAPE_RE = re.compile(r"\\.")
INSERT_PATTERN = re.compile(
    r"INSERT\s+(?:IGNORE\s+)?INTO\s+`?(?P<table>\w+)`?\s+VALUES\s*(?P<values>.+);",
    re.IGNORECASE | re.DOTALL,
)


def unescape_mysql(value: str) -> str:
    """Translate MySQL style escape sequences into raw characters."""
    def replace(match: re.Match[str]) -> str:
        seq = match.group(0)
        return {
            "\\0": "\0",
            "\\b": "\b",
            "\\n": "\n",
            "\\r": "\r",
            "\\t": "\t",
            "\\Z": "\x1A",
            "\\\\": "\\",
            "\\'": "'",
            '\\"': '"',
        }.get(seq, seq[1])
    return ESCAPE_RE.sub(replace, value)


def parse_token(token: str) -> Optional[object]:
    """Parse a single SQL token value."""
    token = token.strip()
    if not token or token.upper() == "NULL":
        return None
    try:
        return int(token)
    except ValueError:
        try:
            return float(token)
        except ValueError:
            return token


def parse_values_segment(segment: str) -> Iterator[List[Optional[object]]]:
    """Parse SQL INSERT VALUES segment into rows."""
    idx = 0
    end = len(segment)
    while idx < end:
        ch = segment[idx]
        if ch.isspace() or ch == ',':
            idx += 1
            continue
        if ch != '(':
            idx += 1
            continue
        idx += 1
        row: List[Optional[object]] = []
        current: List[str] = []
        value_from_string: Optional[str] = None
        in_string = False
        while idx <= end:
            if idx >= end:
                raise ValueError("Unexpected end of segment while parsing INSERT values")
            ch = segment[idx]
            if in_string:
                if ch == '\\':
                    idx += 1
                    if idx >= end:
                        raise ValueError("Backslash at end of segment")
                    current.append(segment[idx])
                    idx += 1
                    continue
                if ch == "'":
                    value_from_string = unescape_mysql(''.join(current))
                    current = []
                    in_string = False
                    idx += 1
                    continue
                current.append(ch)
                idx += 1
                continue
            if value_from_string is not None and ch.isspace():
                idx += 1
                continue
            if ch == "'":
                in_string = True
                current = []
                idx += 1
                continue
            if ch == ',':
                row.append(value_from_string if value_from_string is not None else parse_token(''.join(current)))
                value_from_string = None
                current = []
                idx += 1
                continue
            if ch == ')':
                row.append(value_from_string if value_from_string is not None else parse_token(''.join(current)))
                value_from_string = None
                current = []
                idx += 1
                yield row
                break
            current.append(ch)
            idx += 1


def parse_sql_partition(iterator: Iterator[str]) -> Iterator[Row]:
    """Parse SQL INSERT statements from a partition and yield Row objects."""
    buffer: List[str] = []
    for line in iterator:
        if not buffer and 'INSERT' not in line:
            continue
        buffer.append(line)
        if line.rstrip().endswith(';'):
            statement = ''.join(buffer).strip()
            buffer = []
            match = INSERT_PATTERN.match(statement)
            if not match:
                continue
            values_segment = match.group('values')
            try:
                for row in parse_values_segment(values_segment):
                    yield Row(*row)
            except Exception as e:
                # Skip malformed rows
                print(f"Warning: Failed to parse row: {e}", file=sys.stderr)
                continue


def convert_page_to_parquet(spark: SparkSession, sql_path: Path, output_path: Path, namespaces: List[int]) -> None:
    """Convert page SQL dump to Parquet format."""
    print(f"[page] Converting {sql_path} to Parquet...")

    # Define schema for page table (12 fields matching actual Wikipedia SQL structure)
    schema = StructType([
        StructField("page_id", IntegerType(), False),
        StructField("namespace", IntegerType(), False),
        StructField("title", StringType(), False),
        StructField("is_redirect", IntegerType(), True),
        StructField("is_new", IntegerType(), True),
        StructField("random", StringType(), True),
        StructField("touched", StringType(), True),
        StructField("links_updated", StringType(), True),
        StructField("latest", IntegerType(), True),
        StructField("len", IntegerType(), True),
        StructField("content_model", StringType(), True),
        StructField("lang", StringType(), True),
    ])

    # Read SQL file as text and parse
    rdd = spark.sparkContext.textFile(str(sql_path))
    parsed_rdd = rdd.mapPartitions(parse_sql_partition)
    df = spark.createDataFrame(parsed_rdd, schema)

    # Filter by namespace if specified
    if namespaces:
        df = df.filter(df.namespace.isin(namespaces))

    # Select and rename columns for Neo4j, keep is_redirect for filtering
    df = df.select(
        df.page_id.alias("page_id"),
        df.namespace.alias("namespace"),
        df.title.alias("title"),
        df.is_redirect.alias("is_redirect"),
    ).withColumn("display_title",
                 regexp_replace(col("title"), "_", " "))

    # Write to Parquet with aggressive compression and partitioning
    df.write.mode("overwrite").parquet(
        str(output_path),
        compression="snappy",
    )

    count = df.count()
    print(f"[page] Converted {count:,} pages to {output_path}")


def convert_pagelinks_to_parquet(spark: SparkSession, sql_path: Path, output_path: Path) -> None:
    """Convert pagelinks SQL dump to Parquet format (2024+ schema with linktarget)."""
    print(f"[pagelinks] Converting {sql_path} to Parquet...")

    # Define schema for pagelinks table (3 fields - new 2024 schema)
    # Fields: pl_from, pl_target_id (FK to linktarget), pl_from_namespace
    schema = StructType([
        StructField("source_id", IntegerType(), False),
        StructField("target_namespace", IntegerType(), False),
        StructField("target_id", LongType(), False),  # Changed from target_title to target_id
    ])

    # Read SQL file as text and parse
    rdd = spark.sparkContext.textFile(str(sql_path))
    parsed_rdd = rdd.mapPartitions(parse_sql_partition)
    df = spark.createDataFrame(parsed_rdd, schema)

    # Write to Parquet with aggressive compression
    df.write.mode("overwrite").parquet(
        str(output_path),
        compression="snappy",
    )

    count = df.count()
    print(f"[pagelinks] Converted {count:,} pagelinks to {output_path}")


def convert_linktarget_to_parquet(spark: SparkSession, sql_path: Path, output_path: Path) -> None:
    """Convert linktarget SQL dump to Parquet format."""
    print(f"[linktarget] Converting {sql_path} to Parquet...")

    # Define schema for linktarget table (3 fields)
    # Fields: lt_id (PK), lt_namespace, lt_title
    schema = StructType([
        StructField("lt_id", LongType(), False),
        StructField("lt_namespace", IntegerType(), False),
        StructField("lt_title", StringType(), False),
    ])

    # Read SQL file as text and parse
    rdd = spark.sparkContext.textFile(str(sql_path))
    parsed_rdd = rdd.mapPartitions(parse_sql_partition)
    df = spark.createDataFrame(parsed_rdd, schema)

    # Write to Parquet with aggressive compression
    df.write.mode("overwrite").parquet(
        str(output_path),
        compression="snappy",
    )

    count = df.count()
    print(f"[linktarget] Converted {count:,} linktargets to {output_path}")


def main():
    parser = argparse.ArgumentParser(description="Convert Wikipedia SQL dumps to Parquet")
    parser.add_argument("--page-sql", required=True, type=Path, help="Path to page SQL file")
    parser.add_argument("--pagelinks-sql", required=True, type=Path, help="Path to pagelinks SQL file")
    parser.add_argument("--linktarget-sql", required=True, type=Path, help="Path to linktarget SQL file")
    parser.add_argument("--output-dir", required=True, type=Path, help="Output directory for Parquet files")
    parser.add_argument(
        "--namespaces",
        nargs="*",
        default=["0"],
        help="Namespace IDs to include (default: 0 for main namespace)",
    )
    parser.add_argument("--master", default="local[*]", help="Spark master URL (default: local[*])")
    parser.add_argument("--driver-memory", default="8g", help="Spark driver memory (default: 8g)")
    parser.add_argument("--executor-memory", default="8g", help="Spark executor memory (default: 8g)")
    args = parser.parse_args()

    namespaces = [int(ns) for ns in args.namespaces if ns]
    output_dir = args.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)

    # Create Spark session with optimized configuration
    spark = (SparkSession.builder
             .appName("WikipediaSQLToParquet")
             .master(args.master)
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.executor.memory", args.executor_memory)
             .config("spark.sql.shuffle.partitions", "200")
             .config("spark.default.parallelism", "64")
             .config("spark.sql.files.maxPartitionBytes", "134217728")  # 128MB
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
             .getOrCreate())

    try:
        # Convert page dump
        page_parquet = output_dir / "page.parquet"
        convert_page_to_parquet(spark, args.page_sql, page_parquet, namespaces)

        # Convert linktarget dump
        linktarget_parquet = output_dir / "linktarget.parquet"
        convert_linktarget_to_parquet(spark, args.linktarget_sql, linktarget_parquet)

        # Convert pagelinks dump
        pagelinks_parquet = output_dir / "pagelinks.parquet"
        convert_pagelinks_to_parquet(spark, args.pagelinks_sql, pagelinks_parquet)

        print(f"\n[SUCCESS] Parquet files created in {output_dir}")
        print(f"  - {page_parquet}")
        print(f"  - {linktarget_parquet}")
        print(f"  - {pagelinks_parquet}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
