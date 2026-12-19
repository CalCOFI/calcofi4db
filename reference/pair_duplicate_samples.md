# Pair each duplicate sample with the primary it duplicates

Within a group (a cast), every sample that is not a primary is paired
with the **nearest primary within `max_dz` metres** of depth. Ties go to
the primary at the same depth first (it is the nearest), then to the
**shallower** primary, then to the smaller `sample_key`, so the pairing
never depends on row order. A duplicate with no primary within `max_dz`
is kept in the output with `primary_key` NULL (a *lone* duplicate), so a
caller can count what is left out.

## Usage

``` r
pair_duplicate_samples(con, samples_sql, max_dz = 1, tbl = "dup_pair")
```

## Arguments

- con:

  DuckDB connection.

- samples_sql:

  SQL yielding `sample_key`, `group_key`, `depth_m` and `is_primary`
  (BOOLEAN) by name; one row per sample.

- max_dz:

  the largest depth difference, in metres, between a duplicate and its
  primary (inclusive).

- tbl:

  output table, replaced: `dup_key`, `group_key`, `dup_depth_m`,
  `primary_key`, `primary_depth_m`, `dz` (primary depth minus duplicate
  depth; NULL when lone).

## Value

Invisibly, a one-row data frame: `n_dup`, `n_paired`, `n_lone`.

## Examples

``` r
if (FALSE) { # \dontrun{
pair_duplicate_samples(con, "
  SELECT bottle_id::VARCHAR AS sample_key, cast_id::VARCHAR AS group_key, depth_m,
         rec_ind IS DISTINCT FROM 6 AS is_primary
  FROM bottle WHERE rec_ind IS NULL OR rec_ind IN (3, 5, 6)")
} # }
```
