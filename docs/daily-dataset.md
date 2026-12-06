# Data processing workflow

All commands run from the repository root using `python -m processing.<module>`.

1. **Plan/download sources.** `build_day --day YYYY-MM-DD --dry-run` estimates missing daily NDT, RevTr, and scamper queries. `--fetch-only` downloads them; `--offline` assembles existing inputs without contacting BigQuery. `build_month --month YYYY-MM` plans daily bounded exports and `--execute` downloads and packages the whole month. The month downloader preserves endpoint covariates and source-coverage statistics.
2. **Quality selection.** Require endpoint-reaching RevTr, no fallback, and no hop type 12 under the standard profile; type 4 remains allowed. Scamper exports are scoped by selected RevTr UUIDs. Cache signatures include date, query, and configuration. A changed signature cannot silently reuse a prior export.
3. **Pairing.** Require identical client/server IPs, upload start 3–20 seconds after download start and 0–5 seconds after download end, with mutual candidate uniqueness. Keep sessions with at least one quality RevTr anchor. Pairing stays within an archive day.
4. **Normalize paths.** Reconstruct only unambiguous forward IP chains, preserve unknown AS segments, collapse consecutive repeated ASNs, and store reconstruction/inference provenance. RevTr direction is client→server; scamper is server→client. Some server/proxy-head AS labels are inferred from same-site evidence; they are not independent ground truth.
5. **Associate paths.** Check UUIDs, endpoints/proxy rules, and time differences within 300 seconds. Raw and corrected timestamps remain auditable. Default RevTr correction is zero; the separately named research profile subtracts four hours. Ambiguous candidates are not selected arbitrarily.
6. **Define eligible sessions.** Both speeds must be finite and positive, and at least one connection must have one unique passing path in each direction. This broad cohort permits incomplete mapping; strict complete bidirectional AS paths are a later symmetry-analysis gate.
7. **Write daily builds.** `data/datasets/YYYY-MM-DD/current/` points to a complete generation with sessions, observations, associated paths, audits, configuration, and hashes. Build signatures include input/configuration/code fingerprints.
8. **Package the month.** Store `sessions/day=.../data.parquet`, `paths/day=.../data.parquet`, and `audit/day=.../` with endpoint metadata, source counts, and original generation provenance. `processing.verify_month_package` checks checksums, exact dates, duplicate session IDs, associations, and retained-source counts.

## Configuration

`config/dataset.toml` contains checked defaults. `--config` accepts a partial TOML override; unknown or invalid fields are rejected. For cloud work supply your own `[bigquery].project`. To reproduce the timestamp profile, start from `config/revtr_4h_assumption.toml`; the upstream cause of the offset has not been established. Limits are per archive day, not a free-download allowance.

See `README.md` for commands and `data-format.md` / `analysis-metadata.md` for detailed field definitions. Raw observations, metadata, and generated audit outputs are ignored by Git and must not be added to a code-only release.
