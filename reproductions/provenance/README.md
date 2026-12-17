# First-admission provenance evaluation

This analysis uses six independent Ethereum traces. It compares subsequent activity across matched historical accounts, then compares scores within the positive-demand population. It does not require a running blockchain node.

## Replay from XBlock

Run from the repository root in a dedicated Python 3.12 environment. Install NumPy separately from the system simulator. Download the six Block Transaction ZIP files listed in the [trace manifest](../../configs/datasets/provenance.json) from [XBlock](https://xblock.pro/xblock-eth.html) and place them, unmodified, in `data/xblock/`.

```sh
python -m pip install -r reproductions/provenance/requirements.txt
python -B reproductions/provenance/scripts/prepare.py data/xblock
python -B reproductions/provenance/scripts/compare.py
```

The first command after installation reads the prefixes, checks their SHA-256 hashes and constructs `runs/provenance/inputs.npz` with local account indices. For an existing cache, omit the directory argument. The script validates 24 four-hour windows and three daily cases, including the input digests, activity totals, matched comparisons, age stratification and exclusion checks. Each hourly case is also checked against a second implementation. Run without Python optimization to keep assertions active.

The last command recomputes the historical scores and writes three CSV files under `runs/provenance/`. It checks each row against the frozen CSVs with relative tolerance 1e-10 and absolute tolerance 1e-12 for numeric differences. The analysis uses the [shared fusion model](../../models/fusion.json). No coefficients are fitted on these traces.

## Read the results

| Paper evidence | Reference records |
| --- | --- |
| Table 2 and Tables A.1–A.2 | [Hourly windows](results/hourly.json), including counts and matched means |
| Table 3 and Tables A.3–A.6 | [Scores per window](results/windows.csv) and [paired comparisons](results/summary.csv) |
| Tables A.7–A.8 | Hourly exclusion checks and the `trimPositive` population in the CSVs |
| Table A.9 | [Daily cases](results/daily.json) |
| Additional diagnostics | [Quintiles](results/quintiles.csv) and [checksums](results/manifest.json) |

Each four-hour case uses the first three hours as history and the fourth as evaluation. The daily checks use two or three historical days followed by one evaluation day. They overlap the hourly data. Treat them as sensitivity checks. See [data definitions](../../docs/datasets.md).

In the JSON files, `main` matches on the three direct activity rates, `age` also matches on admission period, and `trim` drops accounts above the 99th percentile of summed direct rates before matching. In the CSVs, `count` counts direct admissions, `full` scores provenance-derived demand and `rho` denotes Spearman correlation. Coverage columns are fractions. For Table 3 use positive-demand accounts, subsequent sends and equal weight per window. Compare the two scores within each window before rounding. These are ranking comparisons, separate from the system placement ablation.
