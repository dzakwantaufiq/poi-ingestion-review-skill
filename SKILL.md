---
name: poi-ingestion-review
model: claude-sonnet-5-6
description: Review a POI ingestion input parquet file before it is uploaded to the pipeline and return only the rows likely to be rejected at the PRELIMINARY validation stage (missing values, invalid characters, profanity, too short/long fields, bad postal code or RT/RW, missing or low-precision coordinates, status, gate/address/AOI tag requirements, service area vs city) or that have a value written in the wrong column (e.g. "Blok A" in street). Use whenever the user wants to check, validate, pre-screen or find rows to fix in a POI parquet/input file before upload or ingestion.
---
# POI ingestion pre-upload review

Finds the rows of an input parquet that would probably fail the pipeline's PRELIMINARY checks, plus rows where a value looks like it belongs in a different column. Column names are the pipeline's input names (`street`, `compound_name_en`, `compound_name_id`, ...).

## How to run

1. Get the parquet path from the user.
2. Run (no extra flags needed; CSV is written next to the input unless `--out` is given):

```bash
python3 "<skill_dir>/scripts/check_rows.py" "<input.parquet>" [--out flagged.csv|flagged.parquet] [--min-confidence low|medium|high]
```

Needs `pyarrow` or `duckdb` to read the parquet. Do not use `python3 -I` (it hides user-installed packages).

3. Report to the user: rows flagged vs total, counts per reason, the output path, and a few example rows per reason (value + why). Do not paste the whole file.

## Output

Only flagged input rows, original columns unchanged, plus:
`input_row_number` (1-based position in the input), `review_reasons`, `review_columns`, `review_confidence` (highest of the row), `review_details` (value and explanation per finding).

- `high` / `medium`: matches a historical rejection rule or a clear misplaced value. Fix before upload.
- `low`: possible misplaced value; triage by eye.
- Reason names are the pipeline's failure reasons. `suspected_misplaced_value` details read `<column> -> <likely correct column>`.

## What is and is not checked

Checked offline: PRELIMINARY rules only (see `references/rules.md` for every rule and threshold), plus misplaced-value heuristics and `not_in_city_boundary` (service area vs city/province, conservative: flags only clear mismatches, e.g. service area JABODETABEK with city Kota Bandung, or an empty service area).

Not checked: DUPLICATION and ADVANCED stages (snap-to-road, street name within 500m, address coherence), and whether a non-empty `parent_place_id` actually exists in the reference table (only "tag `gate` but `parent_place_id` empty" is checked). Say so in the summary.

## Caveats to tell the user when relevant

- Thresholds and the profanity list are inferred from historical rejected rows, not the pipeline's source; they live as constants at the top of `scripts/check_rows.py` and in `references/rules.md`. Adjust them if the pipeline disagrees.
- No flag does not guarantee acceptance; extra flags are possible (false positives), especially `low` confidence ones.
- This skill never edits the input or auto-fixes values.

## Extending

New rejected examples: add the rule to `scripts/check_rows.py` (one function per rule family, returns `F(reason, columns, confidence, detail)`), document it in `references/rules.md`, and re-check against the rejected rows (rename their columns to the parquet names first). Service-area coverage lives in `references/service_areas.json`.
