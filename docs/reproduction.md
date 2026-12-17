# Reproducing the ArborShard results

Run commands from the repository root. The analysis scripts read frozen measurements or archived transfers. Running the native system again requires separate setup and produces new timings.

## Check the published measurements

```sh
python scripts/summarize_runs.py
```

This standard-library command reads 12 baseline runs and three ArborShard runs. It reports the mean and sample standard deviation of each metric. Compute P99 within each run before averaging. Cross-shard ratios in these tables are percentages. Latencies are in seconds.

| Paper results | Inputs and checks |
| --- | --- |
| 6.2 and Appendix A | [Provenance evaluation](../reproductions/provenance/README.md) |
| 6.3, Table 4 | [Baseline runs](../reference/baseline_triplicate.csv), [ArborShard runs](../reference/full_triplicate.csv), [SPRING](../reproductions/spring/README.md), [SwiftShard](../reproductions/swiftshard/README.md) |
| 6.4 | [Shard counts and scheduled loads](../reference/scale_load.csv) |
| 6.5, Table 5 | [Period results](../reference/cross_period.csv) and [trace definitions](datasets.md) |
| 6.6, Table 6 | [Component ablations](../reference/ablation.csv) |
| 6.7, Table 7 and half-life grid | [Group size and tolerance](../reference/sensitivity.csv), [half-lives](../reference/halflife.csv) |
| 6.8 | [Recorded overhead metrics](../reference/overhead.csv) |

The baseline table uses Monoxide (Relay), dynamic CLPA, the SPRING port and SwiftShard-static. The static runs are the three historical warm-up rows in [SwiftShard results](../reproductions/swiftshard/results.csv). The dynamic SwiftShard record is outside this comparison. Use the Full row in the ablation batch as the control in Section 6.6. Substituting the three-run mean would mix batches.

## Run new system measurements

Follow [installation and data preparation](../README.md) and [experiment recipes](experiments.md). Use a new run directory per repetition. The common CLI runs ArborShard, Monoxide and CLPA. External ports have their own execution environments. The supplied CSV files support checking aggregates independently of those environments. Trace boundaries and filters differ across experiments, as documented in [datasets](datasets.md).
