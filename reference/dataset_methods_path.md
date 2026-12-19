# Where a dataset's METHODS.md is

Where a dataset's METHODS.md is

## Usage

``` r
dataset_methods_path(dataset_key, metadata_dir)
```

## Arguments

- dataset_key:

  e.g. `calcofi_bottle`

- metadata_dir:

  the workflows `metadata/` directory

## Value

The path `{metadata_dir}/{provider}/{dataset}/METHODS.md` (whether or
not it exists).
