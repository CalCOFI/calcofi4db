# Check a release's declared keys on a bundle's own tables

A bundle is a cut of the release, so a key the release declares is
written into `datapackage.json` only when it holds on the bundle's rows:
a primary key only when its columns are present, never NULL and unique;
a foreign key only when both tables and columns are in the bundle and
every non-NULL value finds its referenced row (zero orphans). Everything
else is reported with why it was left out.

## Usage

``` r
bundle_key_checks(con, tables, relationships = NULL, prefix = "bundle_")
```

## Arguments

- con:

  the connection
  [`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md)
  wrote into

- tables:

  the bundle's table names

- relationships:

  the release's `relationships.json` (a list with `primary_keys`, a
  named list table -\> column(s), and `foreign_keys`, a list of `table`,
  `column`, `ref_table`, `ref_column`), or NULL for none

- prefix:

  the prefix
  [`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md)
  used

## Value

A data frame, one row per declared key that touches the bundle: `kind`
(`primaryKey` \| `foreignKey`), `table`, `fields`, `ref_table`,
`ref_fields` (comma-separated), `n_bad` (duplicate keys, NULL keys or
orphan values found), `written` (logical) and `reason`.

## See also

[`bundle_datapackage()`](https://calcofi.io/calcofi4db/reference/bundle_datapackage.md)
