# SymAS

Code for studying AS-path asymmetry and upload/download throughput in M-Lab measurements. The repository contains three research modules; datasets, trained models, graph snapshots, figures, papers, and presentation materials are intentionally excluded.

| Module | Responsibility | Main entry points |
| --- | --- | --- |
| `processing/` | Per-day BigQuery downloads, pairing, IP/AS path normalization, audits, and month packages | `build_day`, `build_month`, `verify_month_package` |
| `symmetry/` | Intermediate-AS overlap statistics and CPU CatBoost baseline/extended comparisons | `analyze_as_overlap`, `analyze_as_overlap_month`, `analyze_path_predictive_value` |
| `graph/` | Observed AS graph, online RMS weights, opposing-edge cancellation, Hodge decomposition, temporal and random-direction controls, SCC condensation | `build_as_rms_graph`, `build_as_residual_graph`, `analyze_as_hodge`, `analyze_as_temporal_stability`, `analyze_as_random_control` |

## Setup

Run commands from the repository root with Python 3.12. All workflows use the CPU.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
```

`requirements.txt` records the dependency versions used for validation. SQL files and TOML profiles are source resources and must remain alongside the modules. Run modules with `python -m ...`; direct file execution is not the supported entry point.

## 1. Download and process measurements

Public source tables are `measurement-lab.ndt.ndt7_union`, `measurement-lab.revtr_raw.revtr1`, and `measurement-lab.ndt_raw.scamper1`. BigQuery needs your own authenticated job/billing project and access to these tables. For example, authenticate with `gcloud auth application-default login`, then override `[bigquery].project` in a local TOML file. No credentials are included or stored by this repository.

```toml
# local.toml (ignored by git)
[bigquery]
project = "YOUR_BILLING_PROJECT"
max_scan_gib = 80.0
```

Inspect/download individual days before local assembly:

```sh
python -m processing.build_day --day 2026-09-15 --config local.toml --dry-run
python -m processing.build_day --day 2026-09-15 --config local.toml --fetch-only
python -m processing.build_day --day 2026-09-15 --config local.toml --offline
python -m processing.summarize_day --day 2026-09-15
```

For the September research profile, copy `config/revtr_4h_assumption.toml` to `local.toml` and add your billing project. That profile applies an empirical **−14,400 s RevTr timestamp correction** and is a research assumption. The default `config/dataset.toml` applies no correction. Forward timestamps are unchanged.

```sh
# Plan the whole month; omit --execute to avoid executing download/build jobs.
python -m processing.build_month --month 2026-09 --config local.toml
# Reuse the saved preflight; execute bounded queries, build daily partitions, package.
python -m processing.build_month --month 2026-09 --config local.toml \
  --preflight-file data/monthly_work/2026-09/approved_preflight.json --execute
python -m processing.verify_month_package data/packages/2026-09-minimal
```

Preflight submits estimation queries; actual downloads incur BigQuery usage. Per-day limits, query signatures, source checksums, and resumable outputs are retained. Month downloads preselect full-universe mutually unique D/U pairs and preserve endpoint metadata for CatBoost. The simpler day downloader is useful for path/association audits; use the **month package** for the full metadata-enriched analysis chain. Pairing does not cross day boundaries. No previously downloaded reference day is required.

See [processing workflow](docs/daily-dataset.md), [data schema](docs/data-format.md), and [metadata semantics](docs/analysis-metadata.md).

## 2. AS symmetry and CatBoost

```sh
python -m symmetry.analyze_as_overlap --day 2026-09-15
python -m symmetry.analyze_as_overlap_month --month 2026-09
python -m symmetry.analyze_path_predictive_value --threads 4 --iterations 600 --bootstrap 2000
```

The monthly overlap experiment requires the **−14,400 s research profile**, including when analyzing another month. Monthly overlap verifies the month package before writing `data/summaries/2026-09/as_overlap_sessions.parquet` and its result/provenance files. CatBoost consumes these newly generated files; it verifies their hashes and session joins and does not require a historical sample count. The prediction experiment is deliberately **September 2026 specific**: train days 1–18, validate 19–23, refit 1–23, test 24–30. It predicts natural-log download and upload speeds with CPU MultiRMSE; the log ratio is derived from the two outputs. The baseline uses endpoint/server metadata, country/region, and time; the extension adds eleven AS-path structure features. Client IP is used to identify held-out endpoint novelty, not as a predictor. Cluster bootstrap intervals assess paired prediction gains. A per-target training-median constant is also reported.

## 3. Graph analysis

Run in this dependency order after the month package exists:

```sh
python -m graph.analyze_as_graph --month 2026-09
python -m graph.build_as_rms_graph --month 2026-09
python -m graph.analyze_as_edge_bias --month 2026-09
python -m graph.build_as_residual_graph --month 2026-09
OPENBLAS_NUM_THREADS=2 python -m graph.analyze_as_hodge --month 2026-09
OPENBLAS_NUM_THREADS=2 python -m graph.analyze_as_hodge_original --month 2026-09
OPENBLAS_NUM_THREADS=2 python -m graph.analyze_as_temporal_stability --min-count 26 --min-degree 5
OPENBLAS_NUM_THREADS=2 python -m graph.analyze_as_random_control --draws 10000 --seed 395
python -m graph.condense_as_residual --month 2026-09
python -m graph.analyze_as_dag_backbone --month 2026-09
```

Each observed adjacent AS pair contributes only in its measured direction. Download speeds label server→client paths, upload speeds label client→server paths. Unknown AS segments break a chain. RMS aggregation maintains squared-speed sum and count and deduplicates session/edge/speed-kind contributions. The default directional-difference graph keeps pairs whose **both** directional counts reach the monthly upper-quartile threshold, then retains the faster direction with weight equal to the RMS difference. The implementation retains its historical `residual` filename; this is not a maximum-flow residual network or an estimate of link capacity.

Hodge uses an unweighted edge signal and fills undirected triangles. Temporal controls use three ten-day periods on fixed common support. Random controls independently reverse edges, with a shared-sign temporal mode that preserves pair agreement. Those two control workflows are September-specific. DAG/backbone utilities are exploratory intermediate analyses. End-to-end speeds assigned to AS edges do not isolate physical AS-link bottlenecks.

## Tests and generated files

```sh
make test
make check-cli
```

Tests construct disposable synthetic measurements, exercise daily processing and packaging, actually fit small CPU CatBoost models, and test RMS deduplication, cancellation, Hodge identities, and random controls. No cloud downloads or archived measurements are needed for tests. `make test` puts temporary data under `.test-tmp/` and removes it on exit, including on failure. All research runs write to ignored `data/` and `results/`; no generated data belongs in commits.

The repository preserves the original study's algorithms and explicit research assumptions. Changing the timestamp profile, month, cohort, path mapping, or graph support changes the interpretation; fixed September experiments should not be described as a general all-month model without adapting their split/period definitions.
