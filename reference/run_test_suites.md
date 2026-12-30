# Run the unit tests of the CalCOFI repositories, side by side

Runs each suite in its own process, the R ones split into parts, and
returns a row per suite. A suite that runs no test at all, times out or
skips everything **fails**: a filter that matched nothing looks exactly
like a pass otherwise.

## Usage

``` r
run_test_suites(
  dir,
  suites = cc_test_suites(dir),
  workers = max(1L, parallel::detectCores()%/%2L),
  timeout = 900
)
```

## Arguments

- dir:

  folder holding the sibling checkouts

- suites:

  a named list as
  [`cc_test_suites()`](https://calcofi.io/calcofi4db/reference/cc_test_suites.md)
  returns

- workers:

  how many processes at once

- timeout:

  seconds before a process is stopped and counted as a failure

## Value

a tibble: `suite`, `status` (`pass` / `fail`), `n_test`, `n_fail`,
`n_skip`, `ms`, `detail` (what failed)

## Details

The suites are tested as they are on disk, like the packages' README
examples in `test_release.qmd`, so pull the checkouts first. The README
tests are left out here because that notebook runs them against the
release under test.

## See also

[`test_release_datasets()`](https://calcofi.io/calcofi4db/reference/test_release_datasets.md)

## Examples

``` r
if (FALSE) { # \dontrun{
run_test_suites(here::here(".."))
} # }
```
