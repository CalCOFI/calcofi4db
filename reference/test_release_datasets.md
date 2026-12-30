# Test every dataset of a release, the same way

Runs one fixed set of tests on each dataset in the release's `dataset`
table, against the tables as published, and returns a row per dataset
and test. The per-dataset checks of the ingest notebooks run while the
source is open and can be asked about; these run on what a reader will
download, so a dataset whose ingest skipped a check, or whose rows
changed between staging and release, is caught here.

## Usage

``` r
test_release_datasets(
  con,
  tbl = identity,
  datasets = NULL,
  known = NULL,
  date_min = "1900-01-01",
  today = Sys.Date()
)
```

## Arguments

- con:

  DuckDB connection that can read what `tbl` returns

- tbl:

  a function of a table name returning SQL that can stand after `FROM`
  (a table name, or
  [`calcofi4r::cc_read_parquet_sql()`](https://calcofi.io/calcofi4r/reference/cc_read_parquet_sql.html)
  of a release's objects). Default: the name itself

- datasets:

  dataset keys to test; default every row of `dataset`

- known:

  failures already understood, a data frame of `dataset_key`, `test` and
  `n_max`: the test passes while `n_bad` is no larger. A ratchet: lower
  `n_max` as rows are repaired, never raise it to let a release through.
  A row that names no dataset or test is an error

- date_min:

  the earliest plausible sample date

- today:

  the date after which a sample is in the future

## Value

a tibble: `dataset_key`, `test`, `status` (`pass` / `fail`), `n_bad`,
`detail`

## Details

The tests: it has rows; every observation belongs to a sample; no value
lies outside the range declared for its measurement type; no value is
infinite or not-a-number; every measurement type and every taxon is
described; every position is on the globe and has both its latitude and
its longitude; no sample is dated in the future or before `date_min`. A
measurement type with no declared range cannot fail the range test, so
its `detail` says how many there are.

## See also

[`run_test_suites()`](https://calcofi.io/calcofi4db/reference/run_test_suites.md),
[`check_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/check_measurement_bounds.md)

## Examples

``` r
if (FALSE) { # \dontrun{
cat <- calcofi4r::cc_catalog("latest")
test_release_datasets(con, \(t) calcofi4r::cc_read_parquet_sql(calcofi4r::cc_release_sources(cat, t)))
} # }
```
