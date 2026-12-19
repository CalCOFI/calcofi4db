# Does every dataset have its METHODS.md, with every section

Does every dataset have its METHODS.md, with every section

## Usage

``` r
check_dataset_methods(dataset_keys, metadata_dir)
```

## Arguments

- dataset_keys:

  the datasets to check

- metadata_dir:

  the workflows `metadata/` directory

## Value

A data frame, one row per dataset: `dataset_key`, `path`, `exists`,
`sections` (how many of
[METHODS_SECTIONS](https://calcofi.io/calcofi4db/reference/METHODS_SECTIONS.md)
it holds as `##` headings), `missing_sections` (their names,
`; `-joined), `unwritten` (how many sections hold only
[METHODS_TODO](https://calcofi.io/calcofi4db/reference/METHODS_SECTIONS.md))
and `ok` (present with every section). A publisher stops on any row that
is not `ok`.
