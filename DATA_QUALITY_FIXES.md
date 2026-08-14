# Data Quality Fixes Log

Bugs found while writing the pytest suite in `tests/`, and what was done
about each one. Ordered by when they were fixed.

---

## 1. `calculate_revenue()` — null `discount_pct` produced null revenue

**File:** `src/transform.py`
**Found by:** `tests/test_transform.py::test_calculate_revenue_null_discount_defaults_to_zero`, `tests/test_data_quality.py::test_no_null_revenue_when_price_and_quantity_present`

**Problem:** `revenue = unit_price * quantity * (1 - discount_pct)`. If `discount_pct` was null (167 rows in `data/raw/retail_sales_dataset.csv`, ~4% of the dataset), the whole multiplication became null instead of just treating the order as undiscounted. Since `spark_sum()` ignores nulls, every one of those orders silently vanished from every revenue aggregate (`total_revenue`, `revenue_by_region`, etc.) without any error or warning.

**Fix:** Wrapped `discount_pct` in `coalesce(col("discount_pct"), lit(0))` before using it in the formula — a missing discount now means "0% off," not "unknown revenue."

**Tests updated:** `test_calculate_revenue_null_discount_yields_null_revenue` (asserted the old broken behavior) renamed to `test_calculate_revenue_null_discount_defaults_to_zero` and now asserts `revenue == 1000.0`. Removed the `xfail` marker from `test_no_null_revenue_when_price_and_quantity_present` since it now genuinely passes.

---

## 2. `age_groups()` — null age mislabeled as "Senior"

**File:** `src/transform.py`
**Found by:** `tests/test_transform.py::test_age_groups_null_age_stays_unclassified`, `tests/test_data_quality.py::test_null_age_does_not_get_mislabeled_as_senior`

**Problem:** `when(age < 18, "Minor").when(18 <= age < 40, "Adult").otherwise("Senior")`. In Spark, any comparison against a null value evaluates to null, not `True` or `False`. A null age (from `check_age()` nulling out an out-of-range value, or just missing from the source data) made every `when()` condition null, which `when()` treats as not-satisfied — so it fell all the way through to `.otherwise("Senior")`. Every row with an unknown age was quietly counted as a senior citizen.

**Fix:** Added `when(col("age").isNull(), None)` as the first condition, so a null age now correctly produces a null `age_group` instead of a default bucket.

**Tests updated:** `test_age_groups_null_age_is_mislabeled_as_senior` (asserted the old broken behavior) renamed to `test_age_groups_null_age_stays_unclassified`, now asserts `age_group is None`. Removed the `xfail` marker from `test_null_age_does_not_get_mislabeled_as_senior`. `test_age_group_domain_is_constrained` updated to allow `None` as a valid `age_group` value (previously only `{Minor, Adult, Senior}`).

---

## 3. `clean_data()` — no deduplication on `order_id`

**File:** `src/clean.py`
**Found by:** `tests/test_clean.py::test_clean_data_deduplicates_order_ids`, `tests/test_data_quality.py::test_no_duplicate_order_ids_in_curated_output`

**Problem:** The raw CSV has 109 exact duplicate rows (same `order_id` appearing more than once). `clean_data()` never deduplicated, so every duplicate order got double-counted in every downstream aggregate (revenue, quantity sold, order counts, etc.) once loaded into `curated_sales`.

**Fix:** Added `drop_duplicate_order_ids()`, which calls `df.dropDuplicates(["order_id"])`, and inserted it into `clean_data()` right after `drop_missing_ids()`. Order matters here: it has to run *after* dropping null-id rows, not before — Spark treats nulls as equal for deduplication grouping, so deduping first would have collapsed all null-id rows into a single surviving null-id row instead of dropping all of them.

**Tests added/updated:** New test `test_clean_data_deduplicates_order_ids` in `test_clean.py`. Removed the `xfail` marker from `test_no_duplicate_order_ids_in_curated_output` in `test_data_quality.py`.

---

## Still open (not fixed, deliberately left as-is)

### `standardize_date()` doesn't support `yyyy/MM/dd`

**File:** `src/clean.py`
Tries five formats (`yyyy-MM-dd`, `MM/dd/yyyy`, `dd-MM-yyyy`, `dd/MM/yyyy`, `MM-dd-yyyy`) but not `yyyy/MM/dd`. A date like `"2023/09/08"` silently becomes null instead of parsing. Documented and covered by `tests/test_clean.py::test_standardize_date_unsupported_format_becomes_null`, which currently asserts the null (broken) behavior. Left unfixed for now — flag if you want this format added to the `coalesce(try_to_date(...))` chain in `standardize_date()`.
