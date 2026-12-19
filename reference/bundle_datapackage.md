# The `datapackage.json` of a dataset's bundle

A Frictionless Data Package v2 descriptor
([CC_DATAPACKAGE_PROFILE](https://calcofi.io/calcofi4db/reference/CC_DATAPACKAGE_PROFILE.md))
built from the same inputs as the bundle's other documents, so the
tables open with their types, units and descriptions in one call
([`frictionless::read_package()`](https://docs.ropensci.org/frictionless/reference/read_package.html)
in R, `frictionless.Package()` in Python):

## Usage

``` r
bundle_datapackage(
  con,
  record,
  release,
  format,
  tables,
  columns,
  license,
  citation,
  files,
  relationships = NULL,
  key_checks = NULL,
  meta_tables = list(),
  prefix = "bundle_",
  documents = NULL
)
```

## Arguments

- con:

  the connection
  [`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md)
  wrote into

- record:

  one dataset record from `datasets.json`

- release:

  a list: `version`, `release_date`, `citation`, `doi`, `concept_doi`

- format:

  one of
  [`bundle_formats()`](https://calcofi.io/calcofi4db/reference/bundle_formats.md)

- tables:

  the data frame from
  [`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md)

- columns:

  the data frame from
  [`bundle_columns()`](https://calcofi.io/calcofi4db/reference/bundle_columns.md)

- license:

  the list from
  [`bundle_license()`](https://calcofi.io/calcofi4db/reference/bundle_license.md)

- citation:

  the list from
  [`bundle_citation()`](https://calcofi.io/calcofi4db/reference/bundle_citation.md)

- files:

  a data frame of the data files written: `table`, `path` (relative to
  the package folder), `bytes`, `sha256` (a workbook: one row per sheet,
  the same file)

- relationships:

  the release's `relationships.json` as a list, or NULL

- key_checks:

  the data frame from
  [`bundle_key_checks()`](https://calcofi.io/calcofi4db/reference/bundle_key_checks.md);
  computed when NULL

- meta_tables:

  `metadata.json`'s `tables` block, for table descriptions

- prefix:

  the prefix
  [`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md)
  used

- documents:

  NULL, or a data frame of the bundle's text documents (`name`, `path`,
  `description`, `bytes`, `sha256`): each becomes a resource after the
  tables, `format: md`, with no `type` (not a table).
  [`write_bundle()`](https://calcofi.io/calcofi4db/reference/write_bundle.md)
  lists `README.md` (`readme`) and `METHODS.md` (`methods`).

## Value

The descriptor, a named list in a fixed key order, with attribute
`key_checks` (the
[`bundle_key_checks()`](https://calcofi.io/calcofi4db/reference/bundle_key_checks.md)
table: which keys were written, which were dropped and why).

## Details

- the package: `$schema`, `name` (the zip's stem, lower case), `id` (the
  dataset's DOI URL, else its calcofi.io page), `title`, `description`,
  `homepage`, `version` (the release), `created` (the release's fixed
  instant, the one every zip member carries, so the zip stays
  byte-reproducible), `licenses` (from
  [`bundle_license()`](https://calcofi.io/calcofi4db/reference/bundle_license.md);
  none written when no licence is established), `contributors`
  (creators, associated parties, the provider as `dataCurator`, the
  contact), `sources` (the release, and the provider's own publication
  where the record links one), `keywords`, and `citation` (a custom
  property: the dataset's and the release's citation text, from
  [`bundle_citation()`](https://calcofi.io/calcofi4db/reference/bundle_citation.md));

- one resource per table: `name`, `path`, `type: table`, `format`,
  `mediatype`, `encoding` (CSV), `bytes`, `hash` (`sha256:…`) and a
  Table Schema whose fields come from
  [`bundle_columns()`](https://calcofi.io/calcofi4db/reference/bundle_columns.md)
  — `type` by
  [`bundle_field_type()`](https://calcofi.io/calcofi4db/reference/bundle_field_type.md),
  `description`, and the units as the custom field property `unit` (left
  out when there are none; a long table's `measurement_value`, whose
  units vary by row, says so in its description). A CSV resource has
  `missingValues: [""]` (the writer's `NULLSTR ''`); an Excel workbook
  is one resource per sheet, all at the workbook's path, with
  `dialect.sheetName`;

- `primaryKey` / `foreignKeys` from the release's declared
  relationships, only those
  [`bundle_key_checks()`](https://calcofi.io/calcofi4db/reference/bundle_key_checks.md)
  verified on the bundle's own rows.

## See also

[`write_bundle()`](https://calcofi.io/calcofi4db/reference/write_bundle.md),
[`bundle_field_type()`](https://calcofi.io/calcofi4db/reference/bundle_field_type.md),
[`bundle_key_checks()`](https://calcofi.io/calcofi4db/reference/bundle_key_checks.md)
