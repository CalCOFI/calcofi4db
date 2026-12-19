# Borrow the store's own columns back onto a bundle's `obs`

The catalog's `obs` view projects the columns every observation shares;
the standardized values and the effort they come from live on `obs_bio`
alone. `BUNDLE_OBS_BORROW` names them: `density_per_10m2`,
`density_per_1000m3` (the standard counts), `std_haul_factor`,
`prop_sorted`, `volume_sampled_m3`, `tow_type`. `bundle_obs_borrow()` is
the `borrow` argument of
[`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md)
that joins them back from the store tables (`obs_bio`, `obs_env`) by
`obs_id`, each only where one of the dataset's rows fills it.

## Usage

``` r
BUNDLE_OBS_BORROW

bundle_obs_borrow(from, columns = BUNDLE_OBS_BORROW)
```

## Arguments

- from:

  named character, store table -\> a `FROM` expression
  (`read_parquet('…')`)

- columns:

  the columns to borrow

## Value

A list for `borrow`: `obs = list(from, by, columns)`.
