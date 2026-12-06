# Analysis dependency map

```text
processing.build_month → processing.verify_month_package
  ├─ symmetry.analyze_as_overlap_month → symmetry.analyze_path_predictive_value
  └─ graph.analyze_as_graph → graph.build_as_rms_graph
       → graph.analyze_as_edge_bias → graph.build_as_residual_graph
          ├─ graph.analyze_as_hodge → graph.analyze_as_hodge_original
          ├─ graph.analyze_as_temporal_stability → graph.analyze_as_random_control
          └─ graph.condense_as_residual → graph.analyze_as_dag_backbone
```

Random controls consume both the monthly Hodge artifacts and temporal outputs. Build both first. Daily `processing.build_day` and `symmetry.analyze_as_overlap` can be used separately for auditing an individual date; they do not replace the month package needed for covariate-enriched prediction.

**AS symmetry:** remove endpoints from both intermediate-AS sets, define `k = |A ∪ B| + 2`, and compare `|A △ B|/(k−2)` with `|D−U|/(D+U)` for k=3–6. The analysis prefers complete download-connection paths, otherwise upload, before restricting k. k=2 has no intermediate AS and is excluded.

**Graph signal:** known adjacent AS pairs carry directional end-to-end RMS observations. After requiring both counts to qualify, subtract opposing RMS weights and retain the positive difference. Filled-triangle Hodge decomposition separates gradient/curl/harmonic energy. These are descriptive edge-signal statistics rather than conserved traffic, speed prediction R², or physical link capacities.

**Fixed experiments:** prediction date splits, ten-day temporal comparisons, and their null controls remain bound to September 2026. General download/pairing/month-package entry points accept other valid archive dates. Reusing other months requires adapting and validating the fixed experiment definitions.
