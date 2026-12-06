
import argparse
from pathlib import Path

from google.cloud import bigquery


def main():
    parser = argparse.ArgumentParser(
        description="Run a SQL file on Google BigQuery."
    )
    parser.add_argument(
        "sql_file",
        type=Path,
        help="Path to the SQL file",
    )
    parser.add_argument(
        "--project",
        default="measurement-lab",
        help="BigQuery billing/job project",
    )
    parser.add_argument(
        "--no-print",
        action="store_true",
        help="Do not print query results",
    )
    parser.add_argument("--day", default="2026-09-15", help="Value of the @day SQL parameter")
    parser.add_argument(
        "--save",
        type=Path,
        help="Save results to .csv or .parquet",
    )
    parser.add_argument(
        "--max-gb",
        type=float,
        default=10,
        help="Maximum billed query size in GiB (default: 10)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Estimate query size without executing",
    )

    args = parser.parse_args()

    sql = args.sql_file.read_text(encoding="utf-8")

    client = bigquery.Client(project=args.project)

    job_config = bigquery.QueryJobConfig(
        use_legacy_sql=False,
        maximum_bytes_billed=int(args.max_gb * 1024**3),
        query_parameters=[bigquery.ScalarQueryParameter("day", "DATE", args.day)] if "@day" in sql else [],
    )

    print(f"Running: {args.sql_file}")

    if args.dry_run:
        dry_config = bigquery.QueryJobConfig(
            use_legacy_sql=False,
            dry_run=True,
            use_query_cache=False,
            query_parameters=job_config.query_parameters,
        )

        dry_job = client.query(sql, job_config=dry_config)

        gib = dry_job.total_bytes_processed / (1024**3)

        print(f"Estimated scan: {gib:.2f} GiB")
        return

    job = client.query(sql, job_config=job_config)
    rows = job.result()

    print(f"Job ID: {job.job_id}")

    if args.no_print and args.save is None:
        return

    df = rows.to_dataframe()

    if not args.no_print:
        print(df.to_string(index=False))

    if args.save is not None:
        output = args.save
        output.parent.mkdir(parents=True, exist_ok=True)

        if output.suffix.lower() == ".csv":
            df.to_csv(output, index=False)
        elif output.suffix.lower() == ".parquet":
            df.to_parquet(output, index=False)
        else:
            parser.error(
                "Output must end with .csv or .parquet"
            )

        print(f"Saved {len(df)} rows to {output}")


if __name__ == "__main__":
    main()
