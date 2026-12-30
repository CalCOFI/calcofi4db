# The unit test suites a release depends on

`calcofi4db`, `calcofi4r`, `calcofi4py`, the Explorer (`explore`) and
the ingest helpers (`workflows`), as the commands
[`run_test_suites()`](https://calcofi.io/calcofi4db/reference/run_test_suites.md)
runs. Every checkout is required: a missing one is an error, never a
suite quietly left out.

## Usage

``` r
cc_test_suites(dir, parts = 5L, python = Sys.getenv("CALCOFI_PY", ""))
```

## Arguments

- dir:

  folder holding the sibling checkouts

- parts:

  how many processes the `calcofi4db` tests are split over

- python:

  the Python that has `calcofi4py` and `pytest`; default `CALCOFI_PY`,
  else the checkout's `.venv`

## Value

a named list, one element per suite, each a list of jobs (`cmd`, `args`,
`wd`, `env`, `read`)
