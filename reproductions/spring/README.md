# SPRING comparison

The baseline uses a third-party [implementation at ca13451](https://github.com/LXINY-111/blockchain-spring/tree/ca13451) with a frozen policy adapted to BlockEmulator. The [configuration](config.json) identifies the historical model, executable, input definition and common evaluation settings. The upstream checkout alone does not recreate the native port.

From the repository root run `python scripts/summarize_runs.py` to check the three SPRING records in [baseline_triplicate.csv](../../reference/baseline_triplicate.csv). Each replay completed 979,572 transfers. The records allow independent aggregation. The port binary and trained policy are not distributed here.
