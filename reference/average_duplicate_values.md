# Average each duplicate with its primary where the two agree

Reads the pairs from
[`pair_duplicate_samples()`](https://calcofi.io/calcofi4db/reference/pair_duplicate_samples.md)
and the long values of both members, then per pair and measurement type
decides one `status`:

## Usage

``` r
average_duplicate_values(
  con,
  values_sql,
  qual_ok_sql,
  pair_tbl = "dup_pair",
  prob = 0.9,
  types_exclude = character(0),
  min_pairs = 10L,
  round_digits = 6L,
  prefix = "dup_"
)
```

## Arguments

- con:

  DuckDB connection.

- values_sql:

  SQL yielding `dataset_key`, `sample_key`, `measurement_type`,
  `measurement_value`, `measurement_qual` by name, for the primaries and
  the duplicates.

- qual_ok_sql:

  the quality predicate over alias `v` (columns `dataset_key`,
  `measurement_qual`), e.g. `calcofi4r::cc_qual_ok_sql("v")`; passed in
  so this package never carries a second copy of it.

- pair_tbl:

  the pairs table written by
  [`pair_duplicate_samples()`](https://calcofi.io/calcofi4db/reference/pair_duplicate_samples.md).

- prob:

  the quantile of the pair differences that sets each type's limit.

- types_exclude:

  measurement types never averaged.

- min_pairs:

  the fewest unflagged pairs with both values a type needs for a limit.

- round_digits:

  decimal places the absolute difference is rounded to before the
  quantile and the comparison, so a difference the source records as
  0.04 is not split by binary noise.

- prefix:

  prefix of the three output tables, replaced: `{prefix}value_pair` (one
  row per paired duplicate x type with a value on either side: the two
  values, `abs_diff`, `diff_limit`, `status`), `{prefix}limit` (per
  type: `n_pairs`, `diff_limit`, `max_diff`, and the count of each
  status) and `{prefix}mean` (per primary x type averaged:
  `primary_value`, `mean_value`, `n_averaged`, the bottles in the mean,
  the primary included).

## Value

Invisibly, the `{prefix}limit` table as a data frame.

## Details

- `flagged`: a member's quality flag is one `qual_ok_sql` rejects. **A
  flag outranks everything**: the pair is not averaged, the primary's
  value stands as it was (with its flag), and the pair is not counted
  towards the limit.

- `averaged`: both have a value, neither is flagged and
  `|duplicate - primary|` (rounded to `round_digits`) is at or within
  the type's limit.

- `beyond_limit`: both have a value, neither is flagged, the difference
  exceeds the limit: the primary alone.

- `primary_missing` / `duplicate_missing`: only one member has a value
  of the type; nothing is filled or averaged.

- `excluded_type`: a type in `types_exclude` (a coordinate such as a
  reported depth).

- `too_few_pairs`: both have an unflagged value, but the type has fewer
  than `min_pairs` such pairs, so no percentile can say what
  "substantially" means: the primary alone. (With one pair, the 90th
  percentile is that pair's own difference, so every pair would pass.)

The **limit** of a type is the `prob` quantile (DuckDB `quantile_cont`,
R's type 7) of the rounded absolute differences over every pair of that
type where both have an unflagged value, computed from the data handed
in. The published value of a primary with at least one `averaged` pair
is the mean of its own value and those duplicates' values.
