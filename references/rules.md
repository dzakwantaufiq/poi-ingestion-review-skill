# Rules implemented in `scripts/check_rows.py`

Source of truth: 341 historical PRELIMINARY rejections (`skills/preliminary_error_example.csv`) and `skills/input_example.parquet`. Thresholds are inferred; change the constants at the top of the script if the pipeline differs.

## Missing values
| Reason | Condition |
|---|---|
| `address/city/district/sub_district/province_missing_value_error` | empty or null |
| `latitude/longitude_missing_value_error` | empty, null, blank or NaN (not derived from the historical rejections) |
| `name_both_languages_empty_error` | `name_id` and `name_en` both empty |
| `name_id_missing_value_error` | `name_id` empty (name_en present) |

## Text fields (`name_id name_en outlet_name_id outlet_name_en compound_name_id compound_name_en address street`)
| Reason suffix | Condition |
|---|---|
| `_invalid_chars_error` | control chars (newline, backspace), any of `| < > { } [ ] _ : ? * # 《 》`, non-Latin script (Arabic, CJK...), emoji. Street field uses prefix `street_name_` |
| `_profanity_error` | whole-word or affixed match on an Indonesian-first list (`PROFANITY_STRONG` also matches inside longer words; `PROFANITY_WORDS` only whole words), repeat-letter collapsing (kontooool). Deliberately excluded: babi, monyet, setan, homo, sex. Replace with the pipeline list when available |
| `compound_name_*_too_short_error` | length < 3 (`Q2` rejected) |
| `street_name_missing_identifiers_error` | street does not start with Jl./Jln/Jalan/Gg./Gang (Singapore-style street names fail too) |
| `street_name_invalid_chars_error` (medium) | street is only generic words (`Jl. Raya`, `Jalan`, `Jl. Jalan`) |

## Formats / lengths
| Reason | Condition |
|---|---|
| `house_number_too_long_error` | > 8 chars after stripping a `no`/`nomor`/`#` prefix (`Nomor 164` passes, `BLOK C2/14` fails). Hyphenated ranges (`No. 23-24`, `17-18`, `1-5`) are expected and exempt; comma lists (`13, 14, 15`) are still flagged |
| `hamlet_invalid_rw_number_error` / `hamlet_too_long_error` | must match `RW` + 1-3 digits (`RW03`, `RW.5`) |
| `neighbourhood_invalid_rt_number_error` / `neighbourhood_too_long_error` | must match `RT` + 1-3 digits |
| `postal_code_invalid_format_error` | 5 digits (6 for `country_code` SG); `15810.0` fails |
| `latitude/longitude_low_precision_error` | fewer than 5 decimals |
| `status_invalid_value_error` | not in {ACTIVE, INACTIVE} (`IN_REVIEW` fails) |

## Conditional
| Reason | Condition |
|---|---|
| `house_number_required_for_point_address` | tag `address` and `house_number` empty |
| `parent_place_id_not_found` | tag `gate` and `parent_place_id` empty (existence in the reference table is NOT checked) |
| `aoi_missing_geometry` | tag `aoi` and `geometry` empty |
| `street_name_required_when_no_compound` | `street`, `compound_name_id`, `compound_name_en` all empty |

## not_in_city_boundary (conservative)
`goto_service_area_name` empty -> flag (medium). Otherwise, when the area is known in `references/service_areas.json` and the city is not listed for it, flag only if (a) the row's province is a recognised province not allowed for that area, or (b) the city is a "Kota <service area>" city (e.g. Kota Bandung, Kota Jakarta *) belonging to a different area. Unknown areas/cities are never flagged.

## suspected_misplaced_value (`<column> -> <likely column>`)
- `street`: block pattern (`Blok A`), `No. 12`, RT/RW, Kel./Kec., 5-digit postal code, or equal to city/province/district/sub_district.
- `house_number`: contains Blok/Blk, a street (Jl./Jalan/Gg.), RT/RW; no digits (low); 5-digit postal-like (low).
- `block`: looks like `No. 12` or a street; bare number (low).
- `compound_name_*`: full-address look (RT/RW, Kel./Kec., newline, No.+Blok); street prefix (low).
- `name_*` / `outlet_name_*`: phone number; or at least 2 address signals (RT/RW, Kel./Kec., No., postal code, 2+ commas, Jl. prefix). A plain "Kantor Kelurahan X" name is not flagged. **Rows tagged `address` are exempt from the address-like check** (their names are expected to look like an address, without admin boundary data); only the phone-number check still applies.
- `hamlet` holding RT, `neighbourhood` holding RW (swap); place names in either (low).
- `sub_district` with Kec., `district` with Kel./Desa, city that is a province name, province that is a city/regency or unrecognised (low).
- `latitude`/`longitude` swapped or outside Indonesia (ID rows only).

## Calibration result (historical rejected rows)
Every rejected row is flagged by at least one rule except 1 `parent_place_id_not_found` row (non-empty parent ID that is absent from the reference table; not checkable offline). Exact-reason matches are 100% for most reasons; the rest are rows that carry several problems or an ambiguous label (hamlet/RT/RW "too long" vs "invalid", `name_id_missing` vs `name_both_languages_empty`).
