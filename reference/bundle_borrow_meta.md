# Describe borrowed columns with their store table's metadata

`metadata.json` describes a borrowed column under its store table
(`obs_bio.density_per_10m2`); the bundle's column dictionary looks it up
under the bundle table (`obs.density_per_10m2`). This copies the first
store's description across wherever the bundle table has none.

## Usage

``` r
bundle_borrow_meta(meta_columns, borrow)
```

## Arguments

- meta_columns:

  `metadata.json`'s `columns` block

- borrow:

  the list given to
  [`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md)

## Value

`meta_columns`, with the borrowed columns described under the bundle
table.
