"""Export full-day slim path tables with a combined BigQuery scan budget.

Example: python -m processing.export_paths_day --execute --max-gb 2
Both queries are dry-run before either executes. Defaults to estimates only.
"""
import argparse
import hashlib
import json
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery
from tqdm import tqdm


ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = {
    "revtr": pa.schema([
        ("uuid", pa.string()), ("measurement_id", pa.int64()),
        ("measured_at", pa.int64()), ("src", pa.string()), ("dst", pa.string()),
        ("stop_reason", pa.string()), ("is_fallback", pa.bool_()),
        ("hops", pa.list_(pa.struct([
            ("hop_number", pa.int64()), ("hop_ip", pa.string()),
            ("hop_type", pa.int64()), ("measurement_id", pa.int64()),
            ("asn", pa.int64()), ("cidr", pa.string()),
        ]))),
    ]),
    "trace": pa.schema([
        ("measurement_id", pa.int64()), ("measured_at", pa.int64()),
        ("src", pa.string()), ("dst", pa.string()),
        ("hops", pa.list_(pa.struct([
            ("ttl", pa.int64()), ("ip", pa.string()), ("rtt", pa.int64()),
        ]))),
    ]),
}


def write_pages(pages, schema, output, expected_rows, progress=None):
    """Publish only a complete, schema-stable download; preserve prior output."""
    tmp = output.with_name(output.name + ".tmp")
    count = 0
    try:
        with pq.ParquetWriter(tmp, schema, compression="zstd") as writer:
            for page in pages:
                records = [dict(row.items()) for row in page]
                if not records:
                    continue
                writer.write_table(pa.Table.from_pylist(records, schema=schema))
                count += len(records)
                if progress is not None:
                    progress.update(len(records))
                    progress.set_postfix(MiB=round(tmp.stat().st_size / 1024**2, 1), refresh=False)
        actual = pq.read_metadata(tmp).num_rows
        if count != expected_rows or actual != count:
            raise RuntimeError(f"Incomplete export: expected {expected_rows}, wrote {count}, file {actual}")
        tmp.replace(output)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", default="2026-09-15")
    parser.add_argument("--project", default="measurement-lab")
    parser.add_argument("--max-gb", type=float, default=2)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if args.max_gb <= 0:
        parser.error("--max-gb must be positive")
    out = ROOT / "data" / "paths" / args.day
    out.mkdir(parents=True, exist_ok=True)
    client = bigquery.Client(project=args.project)
    parameters = [bigquery.ScalarQueryParameter("day", "DATE", args.day)]
    budget = int(args.max_gb * 1024**3)
    pending = []
    for kind in SCHEMAS:
        sql_path = ROOT / "sql" / f"export_{kind}_paths_day.sql"
        sql = sql_path.read_text()
        signature = hashlib.sha256((args.day + sql + str(SCHEMAS[kind])).encode()).hexdigest()
        output = out / f"{kind}.parquet"
        meta_path = out / f"{kind}_export.json"
        old = json.loads(meta_path.read_text()) if meta_path.exists() else {}
        if (output.exists() and old.get("signature") == signature
                and pq.read_metadata(output).num_rows == old.get("rows")
                and output.stat().st_size == old.get("file_bytes")):
            print(f"{kind}: verified local export, {old['rows']:,} rows", flush=True)
            continue
        dry = client.query(sql, job_config=bigquery.QueryJobConfig(
            dry_run=True, use_query_cache=False, query_parameters=parameters))
        estimated = dry.total_bytes_processed or 0
        print(f"{kind}: estimated scan {estimated / 1024**3:.3f} GiB", flush=True)
        pending.append((kind, sql, signature, output, meta_path, estimated))
    # Include each query's MiB billing rounding and 10 MiB minimum.
    estimated_billed = sum(max(10 * 1024**2, ((item[5] + 1024**2 - 1) // 1024**2) * 1024**2)
                           for item in pending)
    if estimated_billed > budget:
        raise RuntimeError("Combined dry-run estimate exceeds scan budget; no query submitted")
    if not args.execute:
        print("Dry runs only. Add --execute to download.")
        return
    for kind, sql, signature, output, meta_path, estimated in pending:
        started = time.monotonic()
        job = client.query(sql, job_config=bigquery.QueryJobConfig(
            query_parameters=parameters, maximum_bytes_billed=budget))
        # Persist job identity before downloading; a retry can reuse query cache.
        (out / f"{kind}_query.json").write_text(json.dumps({
            "job_id": job.job_id, "signature": signature, "sql": sql,
            "day": args.day, "estimated_bytes": estimated}, indent=2) + "\n")
        print(f"{kind}: job {job.job_id}", flush=True)
        result = job.result(page_size=5000)
        print(f"{kind}: downloading {result.total_rows:,} rows", flush=True)
        with tqdm(total=result.total_rows, desc=kind, unit="rows", mininterval=10) as progress:
            count = write_pages(result.pages, SCHEMAS[kind], output, result.total_rows, progress)
        budget -= job.total_bytes_billed or 0
        metadata = {
            "day": args.day, "signature": signature, "job_id": job.job_id,
            "rows": count, "estimated_bytes": estimated,
            "processed_bytes": job.total_bytes_processed, "billed_bytes": job.total_bytes_billed,
            "cache_hit": job.cache_hit, "file_bytes": output.stat().st_size,
            "elapsed_seconds": round(time.monotonic() - started, 2),
        }
        meta_path.write_text(json.dumps(metadata, indent=2) + "\n")
        print(json.dumps(metadata), flush=True)


if __name__ == "__main__":
    main()
