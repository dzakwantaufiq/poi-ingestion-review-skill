# poi-ingestion-review

A [Claude Code](https://claude.com/claude-code) skill that reviews a POI (point of interest) ingestion parquet file **before** you upload it. It returns only the rows that are likely to be rejected at the preliminary validation stage, or that have a value written in the wrong column.

It runs locally and never edits your input file.

## What it checks

- **Missing values:** address, city, district, sub-district, province, coordinates and names
- **Text quality:** invalid characters, non-Latin script, emoji, profanity (mostly Indonesian), too-short compound names, street prefixes (`Jl.`, `Jalan`, `Gg.`, `Gang`)
- **Formats:** house number length, RT/RW, postal code (5 digits, or 6 for Singapore), coordinate precision, status
- **Tag requirements:** `address`, `gate` and `aoi` rows have the fields they need
- **Service area:** clear mismatches between service area and city or province
- **Misplaced values:** for example `Blok A` in `street`, or swapped latitude and longitude

The full list of rules and thresholds is in [`references/rules.md`](references/rules.md).

## Requirements

- Python 3
- `pyarrow` or `duckdb` to read parquet files (`pyarrow` is needed to write parquet output)

```bash
pip install pyarrow
```

## Installation

Clone into your Claude Code skills folder:

```bash
git clone https://github.com/dzakwantaufiq/poi-ingestion-review-skill.git ~/.claude/skills/poi-ingestion-review
```

To install it for a single project, clone into `<project>/.claude/skills/poi-ingestion-review` instead. Start a new Claude Code session afterwards.

## Usage

### In Claude Code

```
/poi-ingestion-review path/to/input.parquet
```

Or ask in plain language: "Check this POI parquet file before I upload it."

### From the command line

The script also works without Claude:

```bash
python3 scripts/check_rows.py input.parquet
python3 scripts/check_rows.py input.parquet --out flagged.csv --min-confidence medium
```

| Option | Description |
|---|---|
| `--out` | Output path, `.csv` or `.parquet`. Default: `<input>_flagged.csv` |
| `--min-confidence` | `low` (default), `medium` or `high` |
| `--json-summary` | Print the summary as JSON |

## Input columns

```
name_id, name_en, outlet_name_id, outlet_name_en,
compound_name_id, compound_name_en, address, street,
block, house_number, neighbourhood, hamlet,
sub_district, district, city, province, postal_code, country_code,
latitude, longitude, goto_service_area_name,
status, tags, geometry, parent_place_id
```

The script warns about missing columns. A missing column is read as empty, so some rules will flag every row.

## Output

The output contains only flagged rows, with the original columns plus:

| Column | Description |
|---|---|
| `input_row_number` | Position in the input file, starting at 1 |
| `review_reasons` | Failure reasons |
| `review_columns` | Columns involved |
| `review_confidence` | Highest confidence among the row's findings |
| `review_details` | Value and explanation for each finding |

Fix `high` and `medium` rows before uploading. Check `low` rows by eye.

## Limitations

- Duplicate detection and advanced checks (snap-to-road, street name proximity, address coherence) are not covered.
- A non-empty `parent_place_id` is not checked against any reference table.
- Thresholds and the profanity list are inferred from past rejections, not taken from the pipeline source. A clean result does not guarantee acceptance, and false positives are possible.
- Street names must start with an Indonesian prefix, so Singapore-style street names are flagged.

## Project structure

```
├── SKILL.md                    # Instructions Claude follows
├── scripts/check_rows.py       # Validation logic
└── references/
    ├── rules.md                # Rules and thresholds
    └── service_areas.json      # Service area coverage
```

## Customising

Thresholds and word lists are constants at the top of `scripts/check_rows.py`. To cover more cities, edit `references/service_areas.json`. When you change a rule, update `references/rules.md` too.
