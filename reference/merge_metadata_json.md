# Merge Per-Ingest metadata.json into a Release-Level Sidecar

Combines per-ingest `metadata.json` files (produced by
[`build_metadata_json()`](https://calcofi.io/calcofi4db/reference/build_metadata_json.md))
into a single release-level `metadata.json`. Adds release-only tables
and columns from CSV registries plus optional `dataset.csv` and
`measurement_type.csv` blocks. Emits schema version `"1.1"` alongside
`catalog.json` and `relationships.json` in a frozen release directory.

## Usage

``` r
merge_metadata_json(
  paths,
  output_path,
  release_version = NULL,
  release_tables_csv = NULL,
  release_columns_csv = NULL,
  measurement_type_csv = NULL,
  dataset_csv = NULL,
  ingest_yaml = NULL,
  table_rows = NULL,
  measurement_datasets = NULL
)
```

## Arguments

- paths:

  Character vector of paths to per-ingest `metadata.json` files.

- output_path:

  Path for the merged output file.

- release_version:

  Optional release version string (e.g. `"v2026.05.14"`) written to the
  top-level `release_version` field.

- release_tables_csv:

  Optional path to a CSV with columns
  `table, name_long, description_md, provider, dataset` describing
  tables built inside `release_database.qmd` that have no per-ingest
  metadata.json (e.g. `cruise_summary`, `spatial`).

- release_columns_csv:

  Optional path to a CSV with columns
  `table, column, name_long, units, description_md` for release-only
  columns. Its values fill only what the ingests left empty, except on a
  row whose optional `replace` column is `TRUE`: there its non-empty
  values replace an ingest's (a description that is wrong, not missing).

- measurement_type_csv:

  Optional path to `metadata/measurement_type.csv`. When supplied,
  populates the `measurement_types` block with one entry per canonical
  type: `description`, `units`, `is_canonical`, `datasets`, the value
  range (`valid_min`/`valid_max`), the depth range over which the type
  is defined (`valid_depth_min_m`/`valid_depth_max_m`) and the free-text
  `derivation`. Every optional field is omitted when the registry cell
  is empty — an emitted `null` would read as an assertion ("no upper
  bound") rather than an absence.

- dataset_csv:

  Optional path to `metadata/dataset.csv`. Deprecated fallback for the
  `datasets` block; superseded by `ingest_yaml`. When both are supplied,
  `ingest_yaml` wins.

- ingest_yaml:

  Optional named list from
  [`read_ingest_yaml()`](https://calcofi.io/calcofi4db/reference/read_ingest_yaml.md)
  (keyed by `provider_dataset`). When supplied, the `datasets` block and
  the `erd_legend` are built from each ingest's `calcofi` YAML
  (authoritative source) rather than `dataset_csv`.

- table_rows:

  Optional named numeric vector (table name → release-final row count,
  e.g. from freeze stats). Used as the denominator when computing
  per-dataset contribution percentages.

- measurement_datasets:

  Optional named list,
  `measurement_type -> character vector of provider_datasets` (typically
  from
  [`derive_measurement_type_datasets()`](https://calcofi.io/calcofi4db/reference/derive_measurement_type_datasets.md)).
  When supplied, it supersedes the per-type `_source_datasets` hint in
  `measurement_type_csv`, giving the true one-to-many membership (e.g.
  `temperature` reported by both `calcofi_bottle` and
  `calcofi_ctd-cast`).

## Value

Path to the merged `metadata.json` file (invisibly returns
`output_path`).

## Details

Conflict rule: when the same `table` or `table.column` key appears in
multiple per-ingest files, the last path wins, but a warning lists the
duplicates so genuine drift between ingests is surfaced.

## Examples

``` r
if (FALSE) { # \dontrun{
merge_metadata_json(
  paths = c(
    "data/parquet/swfsc_ichthyo/metadata.json",
    "data/parquet/calcofi_bottle/metadata.json",
    "data/parquet/calcofi_ctd-cast/metadata.json",
    "data/parquet/calcofi_dic/metadata.json"),
  output_path          = "data/releases/v2026.05.14/metadata.json",
  release_version      = "v2026.05.14",
  release_tables_csv   = "metadata/release_tables.csv",
  release_columns_csv  = "metadata/release_columns.csv",
  measurement_type_csv = "metadata/measurement_type.csv",
  dataset_csv          = "metadata/dataset.csv")
} # }
```
