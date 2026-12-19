# A dataset's METHODS.md, as a bundle carries it

A dataset's METHODS.md, as a bundle carries it

## Usage

``` r
read_dataset_methods(dataset_key, metadata_dir)
```

## Arguments

- dataset_key:

  e.g. `calcofi_bottle`

- metadata_dir:

  the workflows `metadata/` directory

## Value

Character, the file's text. Stops when the file is missing or empty: a
download without its methods is not published.
