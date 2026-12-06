
import argparse
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery
from tqdm import tqdm


SCHEMA = pa.schema([
    ("uuid", pa.string()),
    ("test_time", pa.timestamp("us", tz="UTC")),
    ("start_time", pa.timestamp("us", tz="UTC")),
    ("end_time", pa.timestamp("us", tz="UTC")),
    ("client_ip", pa.string()),
    ("server_ip", pa.string()),
    ("throughput_mbps", pa.float64()),
    ("direction", pa.string()),
])


def main():
    parser = argparse.ArgumentParser(
        description="Export BigQuery SQL results to Parquet."
    )
    parser.add_argument("sql_file", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--project", default="measurement-lab")
    parser.add_argument("--day", default="2026-09-15", help="Value of the @day SQL parameter")
    parser.add_argument("--max-gb", type=float, default=80)
    parser.add_argument("--page-size", type=int, default=10000)
    parser.add_argument("--max-rows", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    sql = args.sql_file.read_text(encoding="utf-8")
    client = bigquery.Client(project=args.project)

    config = bigquery.QueryJobConfig(
        use_legacy_sql=False,
        maximum_bytes_billed=int(args.max_gb * 1024**3),
        dry_run=args.dry_run,
        use_query_cache=not args.dry_run,
        query_parameters=[bigquery.ScalarQueryParameter("day", "DATE", args.day)] if "@day" in sql else [],
    )

    job = client.query(sql, job_config=config)

    if args.dry_run:
        gib = job.total_bytes_processed / 1024**3
        print(f"Estimated scan: {gib:.2f} GiB")
        return

    print(f"Job ID: {job.job_id}", flush=True)
    print("Waiting for query results...", flush=True)

    result = job.result(page_size=args.page_size)
    total_rows = result.total_rows

    if args.max_rows is not None:
        if args.max_rows < 0:
            parser.error("--max-rows must be non-negative")
        target_rows = min(total_rows, args.max_rows)
    else:
        target_rows = total_rows

    print(f"Total query rows: {total_rows:,}")
    print(f"Rows to export:   {target_rows:,}")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.output.with_name(args.output.name + ".tmp")

    count = 0

    try:
        with pq.ParquetWriter(
            str(tmp),
            SCHEMA,
            compression="zstd",
        ) as writer:
            with tqdm(
                total=target_rows,
                desc="Downloading",
                unit="rows",
                unit_scale=True,
                dynamic_ncols=True,
            ) as progress:

                for page in result.pages:
                    records = [dict(row.items()) for row in page]

                    remaining = target_rows - count
                    records = records[:remaining]

                    if not records:
                        break

                    table = pa.Table.from_pylist(
                        records,
                        schema=SCHEMA,
                    )
                    writer.write_table(table)

                    count += len(records)
                    progress.update(len(records))

                    size_mb = (
                        tmp.stat().st_size / 1024**2
                    )
                    progress.set_postfix(
                        file=f"{size_mb:.1f} MiB"
                    )

                    if count >= target_rows:
                        break

        if count != target_rows:
            raise RuntimeError(
                f"Incomplete export: "
                f"expected {target_rows:,}, "
                f"got {count:,}"
            )

        tmp.replace(args.output)

    except BaseException:
        tmp.unlink(missing_ok=True)
        raise

    size_gib = args.output.stat().st_size / 1024**3

    print("\nExport complete!")
    print(f"Rows: {count:,}")
    print(f"File: {args.output}")
    print(f"Size: {size_gib:.3f} GiB")


if __name__ == "__main__":
    main()
