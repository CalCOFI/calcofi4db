# Changelog

## calcofi4db 4.50.0

- **New
  [`run_test_suites()`](https://calcofi.io/calcofi4db/reference/run_test_suites.md)**
  runs the unit tests of `calcofi4db`, `calcofi4r`, `calcofi4py`, the
  Explorer and the ingest helpers side by side and returns a row per
  suite;
  [`cc_test_suites()`](https://calcofi.io/calcofi4db/reference/cc_test_suites.md)
  lists the commands. A suite that runs no test fails.
  `test_release.qmd` calls it, so a release is not promoted while a unit
  test is red.
- **New
  [`test_release_datasets()`](https://calcofi.io/calcofi4db/reference/test_release_datasets.md)**
  runs one set of tests on every public dataset, read from the published
  files: observations belong to samples, values are numbers inside their
  declared range, types and taxa are described, and positions and dates
  are possible.

## calcofi4db 4.49.0

- **[`assemble_core()`](https://calcofi.io/calcofi4db/reference/assemble_core.md)
  builds the full-resolution tables one cruise at a time.**
  `obs_ctd_full`, `obs_mets_full` and `obs_bottle_full` are now views
  over compressed per-cruise files (`assemble_core_table(chunk_by = )`)
  instead of one uncompressed table each. Rows, ids and content hashes
  are unchanged; `obs_ctd_full` no longer spills ~100 GB to disk.
- **[`export_release_parquet()`](https://calcofi.io/calcofi4db/reference/export_release_parquet.md)
  sorts, checks and writes one partition value at a time.**
- **New
  [`gcs_copy_many()`](https://calcofi.io/calcofi4db/reference/gcs_copy_many.md)**:
  several `gcloud storage cp` at once, each destination’s size checked
  afterwards, a failed one retried once.
  [`upload_release_objects()`](https://calcofi.io/calcofi4db/reference/upload_release_objects.md)
  uses it (`workers = 8`).
- **New
  [`publish_release_shared()`](https://calcofi.io/calcofi4db/reference/publish_release_shared.md)**:
  writes the STAC catalog, `versions.json` and `RELEASES.md`, so a
  release can be built once, tested where it sits, and change shared
  files only after it is promoted.
- **[`zenodo_metadata()`](https://calcofi.io/calcofi4db/reference/zenodo_metadata.md)
  and
  [`citation_cff()`](https://calcofi.io/calcofi4db/reference/zenodo_metadata.md)
  no longer state a number of datasets**; the text said “sixteen” while
  22 shipped. Cetacean surveys, environmental DNA and dissolved iron are
  now named.

## calcofi4db 4.48.2

- **[`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)
  removes and rewrites the partition of rows without a value.** It
  looked for that folder under the wrong name, so rows that gained a
  cruise stayed in the “no cruise” file as well and were staged twice
  (7,838 bottle values). Any partition folder the data no longer holds
  is now removed.

## calcofi4db 4.48.1

- **[`match_by_site_datetime()`](https://calcofi.io/calcofi4db/reference/match_by_site_datetime.md)
  and
  [`match_nearest_by_depth()`](https://calcofi.io/calcofi4db/reference/match_nearest_by_depth.md)
  break ties by the lowest reference id.** Two casts on one date, or two
  bottles equally near in depth, were picked at random, so re-rendering
  `calcofi_dic` moved about 20 values to another bottle with no change
  in the data.

## calcofi4db 4.48.0

- **calcofi_2022-edna’s own table gets a key** (download audit
  2026-12-16, finding 31).
  [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  declares `edna_library` (key `library_id`, the provider’s eventID: one
  sequencing library) with an FK to `sample`;
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  orders it by `library_id`. The table carries the provider’s NCBI
  BioSample accession per library, which no release held. No change to
  the bundle: a table reached through `sample_key` is already carried
  (rule `linked`), the way `fish` and `ichthyo_net` are.
- **[`derive_cruise_key_on_casts()`](https://calcofi.io/calcofi4db/reference/derive_cruise_key_on_casts.md)
  adds a ship that `ship_renames.csv` accepts under its own code but the
  `ship` reference lacks** (download audit 2026-12). 38 bottle casts
  gain a `cruise_key`: 34 of David Phillip Dolphin (33DP, 1973-05) and 4
  of Argo (31AR, 1962-01). An override that re-codes to a ship the
  reference lacks still adds nothing.
- **[`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  never uploads a `.tmp/` folder.** A killed render leaves DuckDB’s
  spill files beside the parquet, and the mirror had copied 44 GB of
  them to the public bucket.

## calcofi4db 4.47.0

- **A bundle’s `obs` carries the standard counts again** (download audit
  2026-12-16, finding 40). The catalog’s `obs` view projects only the
  columns every observation shares, so the bundle, which reads that
  view, never carried `obs_bio`’s own columns.
  `bundle_build_tables(borrow = )` joins named columns back from other
  release tables by a unique key, each only where one of the dataset’s
  rows fills it (a repeated key stops the build);
  [`bundle_obs_borrow()`](https://calcofi.io/calcofi4db/reference/bundle_obs_borrow.md)
  and `BUNDLE_OBS_BORROW` name them for `obs`: `density_per_10m2`,
  `density_per_1000m3`, `std_haul_factor`, `prop_sorted`,
  `volume_sampled_m3`, `tow_type`.
  [`bundle_borrow_meta()`](https://calcofi.io/calcofi4db/reference/bundle_borrow_meta.md)
  describes them in `columns.csv` / `datapackage.json` from their
  `obs_bio` metadata.

- **`data_stage` beside `sample_key`** (finding 18): a table whose rows
  sit on staged events (the sample’s `data_stage`, else its root
  event’s) gains `data_stage`, so a preliminary CTD value says so in
  `obs.csv`. Added only where a row has a stage.

- **`source_label` beside `taxon_key`** (findings 37 and 46): the
  provider’s own name from the bundle’s `dataset_taxon`
  (`ds_common_name`, else `ds_scientific_name`; several joined by `;`,
  never fanning rows out). A class the provider counts that is not a
  taxon (bacteria, picoeukaryotes, eggs, nauplii) is named there; it
  never goes into `common_name`.

- These ride in zip format 2 (`CC_PUBLISH_FORMAT`), which no published
  zip carries yet.

- **[`append_obs_attribute()`](https://calcofi.io/calcofi4db/reference/append_obs_attribute.md)
  refuses a fractional `count` instead of rounding it.** The column is
  `INTEGER`, and DuckDB rounded on insert without a word: the phyllosoma
  source’s tow 679 gives stages 1 and 2 as 6.55 and 1.09 (a subsample
  count scaled to the whole sample) and they were published as 7 and 1
  (download audit, 2026-12-16). The column type is unchanged; a scaled,
  fractional count goes in `bin_value` with `count` NULL, as a measured
  quantity on an attribute row already does.

## calcofi4db 4.46.0

- **Every download bundle is a Frictionless Data Package (v2).**
  [`write_bundle()`](https://calcofi.io/calcofi4db/reference/write_bundle.md)
  writes `datapackage.json` into every zip (after `LICENSE.txt`), built
  by the new
  [`bundle_datapackage()`](https://calcofi.io/calcofi4db/reference/bundle_datapackage.md)
  from the same inputs as `columns.csv`, `LICENSE.txt` and
  `CITATION.md`: package `name`, `id` (dataset DOI, else its calcofi.io
  page), `version`, `created` (the release’s fixed instant, so zips stay
  byte-reproducible), `licenses`, `contributors`, `sources`, `keywords`,
  the citation text; one resource per table with a Table Schema whose
  fields carry `description` and the units as the custom property
  `unit`. R
  ([`frictionless::read_package()`](https://docs.ropensci.org/frictionless/reference/read_package.html)
  / `read_resource()`) and Python (`frictionless.Package()`) read the
  CSV tables with their types in one call. The README gains “Open it
  with its types and units”.
- [`bundle_field_type()`](https://calcofi.io/calcofi4db/reference/bundle_field_type.md):
  the tested DuckDB → Table Schema type map (CSV timestamps declare the
  exact strptime format the writer emits; a sub-second or zoned
  timestamp is now written with a fixed format, in UTC; a Parquet UUID
  is `any`, a Parquet integer column with a NULL `number`, both for
  frictionless-py’s pyarrow/pandas reader). An Excel workbook is one
  resource per sheet (`dialect.sheetName`, plus frictionless-py’s
  `excel.sheet`).
- [`bundle_key_checks()`](https://calcofi.io/calcofi4db/reference/bundle_key_checks.md):
  the release’s declared primary and foreign keys (`relationships.json`,
  passed as `write_bundle(relationships = )`) are written only where
  they hold on the bundle’s own rows (unique and non-NULL; zero
  orphans); the rest are reported with why, as the `key_checks`
  attribute of
  [`write_bundle()`](https://calcofi.io/calcofi4db/reference/write_bundle.md)
  and
  [`bundle_datapackage()`](https://calcofi.io/calcofi4db/reference/bundle_datapackage.md).
- `CC_PUBLISH_FORMAT[["zip"]]` is `"2"`, so the next publisher run
  rebuilds and republishes every zip.
  [`bundle_manifest_entry()`](https://calcofi.io/calcofi4db/reference/bundle_manifest_entry.md)
  adds `conforms_to` (`CC_DATAPACKAGE_PROFILE`) to each written bundle
  and
  [`dataset_distributions()`](https://calcofi.io/calcofi4db/reference/dataset_distributions.md)
  carries it onto the `kind = "bundle"` rows of `datasets.json` (schema
  property added); an older manifest entry claims nothing.
- [`bundle_citation()`](https://calcofi.io/calcofi4db/reference/bundle_citation.md)
  also returns the plain `dataset_text` and `release_text`.
- **Every download bundle carries the dataset’s `METHODS.md`** (decision
  of the 2026-12-17 call: a methods section per dataset, so a download
  says what it holds). New `R/methods.R`: `METHODS_SECTIONS` (the eight
  fixed sections) and `METHODS_TODO` (the line an unwritten one holds),
  [`dataset_methods_path()`](https://calcofi.io/calcofi4db/reference/dataset_methods_path.md)
  /
  [`dataset_methods_url()`](https://calcofi.io/calcofi4db/reference/dataset_methods_url.md)
  (`metadata/{provider}/{dataset}/METHODS.md` in CalCOFI/workflows),
  [`methods_skeleton()`](https://calcofi.io/calcofi4db/reference/methods_skeleton.md)
  (a first file filled only from the dataset’s `dataset_meta.yml`, each
  paragraph citing its field),
  [`check_dataset_methods()`](https://calcofi.io/calcofi4db/reference/check_dataset_methods.md)
  (present, every section, how many unwritten; a Google Docs round
  trip’s `*…*` placeholder counts as unwritten) and
  [`read_dataset_methods()`](https://calcofi.io/calcofi4db/reference/read_dataset_methods.md)
  (stops when missing or empty).
- `write_bundle(methods = )` is required: it writes `METHODS.md` beside
  `README.md` in every zip and stops without it.
  `bundle_datapackage(documents = )` lists `README.md` and `METHODS.md`
  as resources after the tables (`format: md`, no `type`, with `bytes`
  and `hash`; frictionless-py validates them as text). The README lists
  `METHODS.md` and points to it.
- [`build_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/build_dataset_catalog.md):
  a record’s `links.methods` is the URL of its `METHODS.md` when the
  metadata tree holds one, else null (schema property added).
- [`merge_metadata_json()`](https://calcofi.io/calcofi4db/reference/merge_metadata_json.md):
  a `release_columns.csv` row whose optional `replace` column is `TRUE`
  replaces an ingest’s name, units or description (a description that is
  wrong, not missing); every other row still only fills what the ingests
  left empty.

## calcofi4db 4.45.0

- **[`read_csv_files()`](https://calcofi.io/calcofi4db/reference/read_csv_files.md)
  /
  [`read_csv_metadata()`](https://calcofi.io/calcofi4db/reference/read_csv_metadata.md)
  guess each column’s type from the whole file** (new argument
  `guess_max = Inf`). readr guessed from the first 1,000 rows, so a
  column blank until late in a file was read as logical and every later
  value was lost: in the CalCOFI bottle file (895,371 rows) pH1 (84
  values), pH2 (10), DIC2 (224), TA2 (234) and the DIC quality comment
  (55), all blank until row 797,208 (Betty Huang’s download audit,
  2026-12-16). A value that still does not parse as its column’s type
  now stops the read, naming the file, row and column, instead of
  turning into NA. Measured on every file the two callers read (bottle:
  2 files; ichthyo: 17): only those five bottle columns change.
- **[`pair_duplicate_samples()`](https://calcofi.io/calcofi4db/reference/pair_duplicate_samples.md)**
  pairs each duplicate sample with the nearest primary on the same group
  (cast) within `max_dz` metres (ties: the same depth, then the
  shallower), and
  **[`average_duplicate_values()`](https://calcofi.io/calcofi4db/reference/average_duplicate_values.md)**
  averages each pair per measurement type where `|duplicate - primary|`
  is at or within that type’s limit, the `prob` quantile of the
  unflagged pairs’ differences. A pair with a member the quality
  predicate rejects is never averaged and never sets the limit; a type
  only one member has is neither averaged nor filled; a type with fewer
  than `min_pairs` (default 10) unflagged pairs gets no limit and is not
  averaged (one pair’s percentile is its own difference). Written for
  the bottle database’s RecInd 6 (Rasmus Swalethorp, 2026-12-09/10).

## calcofi4db 4.44.2

- **[`zenodo_doi_for_tag()`](https://calcofi.io/calcofi4db/reference/zenodo_doi_for_tag.md)
  asks Zenodo for the version by name.** Its fallback listed every
  version of the concept and looked for the tag among them, but Zenodo
  returns 25 records a page in no stable order. v2026.12.09 was the
  concept’s 26th version, so the listing left one out at random and the
  release’s DOI was reported as not minted when it was. The query is now
  `conceptdoi:"…" AND metadata.version:"<tag>"`, which answers with that
  one record.

## calcofi4db 4.44.1

- **[`release_objects()`](https://calcofi.io/calcofi4db/reference/release_objects.md)
  handles a NULL partition value.** Rows whose partition column is NULL
  are written under `__HIVE_DEFAULT_PARTITION__`; their content hash is
  now looked up as the NULL group’s, where the lookup by path value
  stopped the freeze with “subscript out of bounds”. `obs_bottle_full`
  (partitioned by `cruise_key`) is the first released table with such
  rows: 352 bottles of 1962-1983 have no `cruise_key`. Hive readers
  (DuckDB) read the partition back as NULL. A path value the table lacks
  is now reported by name.

## calcofi4db 4.44.0

- **`obs_bottle_full`, a third supplemental full-resolution table.**
  `calcofi_bottle` now keeps the bottle database’s interpolated and
  extra records (RecInd 5, 6, 7 and the two RecInd 4) out of `obs`, so
  nothing derived from it uses them, and ships every bottle record with
  its `rec_ind` in `obs_bottle_full` (Rasmus Swalethorp, 2026-12-04).
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  partitions it by `cruise_key` like `obs_ctd_full` and `obs_mets_full`,
  [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  keys it on `obs_id`, and
  [`check_id_blocks()`](https://calcofi.io/calcofi4db/reference/check_id_blocks.md)
  checks its ids by default.

## calcofi4db 4.43.0

- **A surrogate id now changes only when its own dataset’s rows
  change.** Through release v2026.11.25 `obs_id`, `obs_attribute_id` and
  `sample_measurement_id` were one row number over the whole assembled
  table, so a dataset that gained rows renumbered every dataset sorted
  after it: 17 new CTD casts gave all 487,616 unchanged `swfsc_ichthyo`
  rows an `obs_id` 2,354 higher, every dataset’s `obs` object was
  re-uploaded under a new content hash at each release, and the download
  zips, which sign the same rows, would all have been rebuilt.
  - [`assemble_core_table()`](https://calcofi.io/calcofi4db/reference/assemble_core_table.md)
    numbers an id inside its dataset’s block:
    `id_block * CC_ID_BLOCK_SIZE + n`, with `id_block` from the new
    registry `metadata/id_block.csv`
    ([`read_id_blocks()`](https://calcofi.io/calcofi4db/reference/read_id_blocks.md)),
    `CC_ID_BLOCK_SIZE` = 1e10 and `n` the row’s rank among its own
    dataset’s rows. The ids stay `BIGINT`, unique across the table and
    below 2^53. **They no longer start at 1 or run without gaps across a
    table.**
  - The order a dataset’s rows are numbered in is total (the leading
    terms, then every other column), so re-assembling unchanged shards
    gives the same ids whatever order the shards or their rows arrive
    in.
    [`assemble_core()`](https://calcofi.io/calcofi4db/reference/assemble_core.md)
    numbers `obs` by time first and the supplemental `obs_*_full` tables
    by cruise first, so a dataset that gains a later cruise keeps the
    ids of its earlier rows.
  - A dataset with no block stops the assembly and names the next unused
    number. A block is never shared, changed or reused.
  - New
    [`check_id_blocks()`](https://calcofi.io/calcofi4db/reference/check_id_blocks.md):
    the invariant, per table and dataset (ids unique, exactly the
    block’s first n numbers). The release and its test gate on it.
  - [`assemble_core_table()`](https://calcofi.io/calcofi4db/reference/assemble_core_table.md)
    can be called again on a connection that already holds the table.
  - `root_id` follows the same rule in 32 bits:
    `build_sample_root(id_blocks = )` numbers a dataset’s roots as
    `id_block * CC_ROOT_ID_BLOCK_SIZE + n` (5e6 per dataset, by time and
    then `sample_key`), so a new cast no longer renumbers the roots, and
    with them every row of `obs_bio`, `obs_env` and `sample_spatial`, of
    the datasets sorted after it. It stops when a dataset or a block
    would not fit an `INTEGER`. Without `id_blocks` it builds the old
    dense rank (fixtures only);
    [`check_id_blocks()`](https://calcofi.io/calcofi4db/reference/check_id_blocks.md)
    covers `sample_root`.

## calcofi4db 4.42.0

- **`datasets.json` schema 1.2 (additive): the words a person browsing
  needs travel with the release.** The site had typed them for all 20
  datasets in its own `_data/dataset_extras.yml`; each now has one home
  in workflows and
  [`build_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/build_dataset_catalog.md)
  carries it.
  - New per-dataset `display` block: `name_plain`, `description_short`,
    `description_lede`, `notes_md`, `collection`, `analysis`,
    `analysis_org`, `collection_method {key, label}`,
    `collection_status` (`ongoing` \| `ended`), `browse_group`,
    `spatial_note` (the sidecar’s `coverage_spatial`),
    `references [{label, url}]` and `column_notes {column: note}`. Every
    key is null when its home is silent.
  - New top-level `browse {realms[], groups[]}`: the tiles of a datasets
    page, from `metadata/browse_realm.csv` and
    `metadata/browse_group.csv`.
  - `attribution.associated_parties[]` (`name`, `organization`, `email`,
    `role`): they reached EML only, so a data provider named in a
    sidecar never reached a page.
- [`dataset_meta_structural_keys()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md)
  gains `dataset_name_plain`, `collection_method` and `browse_group`
  (notebook);
  [`dataset_meta_descriptive_keys()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md)
  gains `description_short`, `description_lede`, `notes_md`,
  `collection`, `analysis`, `analysis_org`, `collection_status` and
  `references` (sidecar). New
  [`collection_statuses()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md).
- New
  [`read_notebook_display()`](https://calcofi.io/calcofi4db/reference/read_notebook_display.md):
  the three notebook display keys by `dataset_key`, read from the
  `ingest_*.qmd` beside `metadata/`. They do not enter the release
  `dataset` table.
- [`read_catalog_registries()`](https://calcofi.io/calcofi4db/reference/read_catalog_registries.md)
  also reads `collection_method.csv`, `browse_group.csv`,
  `browse_realm.csv` (each optional) and a dataset’s `column_notes.csv`,
  and stops on a `collection_method` or `browse_group` that is not
  registered or a `collection_status` outside
  [`collection_statuses()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md).

## calcofi4db 4.41.0

- **Published objects follow the release tables’ content-addressing**
  (`R/release.R`: one object per distinct content, `content_hash` the
  identity, `since` the first release that carried it, `upload` /
  `exists`, nothing deleted).
  [`publish_fingerprint()`](https://calcofi.io/calcofi4db/reference/publish_fingerprint.md)
  now also returns `content_hash` (the `.short_sig()` of the data and
  metadata parts and the new `format` argument; never the code) and
  `data_hash` (the data parts alone);
  [`publish_decide()`](https://calcofi.io/calcofi4db/reference/publish_decide.md)
  compares `content_hash` when both sides carry one, so a code-only edit
  reuses (and says so). New `CC_PUBLISH_FORMAT` pins each publisher’s
  output format, as `CC_PARQUET_WRITER` pins the release’s: bumping it
  is what republishes. New
  [`publish_object_path()`](https://calcofi.io/calcofi4db/reference/publish_object_path.md)
  (`publish/{publisher}/{dataset_key}/{hash24}/{file}`, the form of
  [`canonical_path()`](https://calcofi.io/calcofi4db/reference/canonical_path.md))
  and
  [`publish_objects_plan()`](https://calcofi.io/calcofi4db/reference/publish_objects_plan.md)
  (the publishers’
  [`freeze_plan()`](https://calcofi.io/calcofi4db/reference/freeze_plan.md):
  `exists` inherits `since`, path, bytes and sha256; `upload` is new
  content).
- [`publish_record_digest()`](https://calcofi.io/calcofi4db/reference/publish_record_digest.md)
  leaves out `attribution.source_accessed`, which every release
  re-measures: a new release alone no longer makes a published object
  look changed.
- **Download bundles are content-addressed.**
  [`bundle_manifest_entry()`](https://calcofi.io/calcofi4db/reference/bundle_manifest_entry.md)
  records `since`, `content_hash`, `data_hash` and each zip’s `path`,
  and builds the URL from the hash directory (manifest `schema_version`
  1.1; `version` is kept, equal to `since`).
  [`bundle_readme()`](https://calcofi.io/calcofi4db/reference/bundle_readme.md)
  names the release the content was built from and says the data are
  identical in every later release that lists the file, pointing at the
  dataset page for the current release; a new release alone no longer
  changes a package’s bytes.

## calcofi4db 4.40.0

- **New: download bundles** (`R/bundle.R`, `@concept bundle`), the rules
  of the workflows publisher `publish_to-zip.qmd`, which writes one zip
  per dataset per format so a researcher gets a file they can open: CSV
  for every dataset, an Excel workbook where every table fits, Parquet
  for every dataset.
  - [`bundle_plan()`](https://calcofi.io/calcofi4db/reference/bundle_plan.md):
    the record’s tables plus the shared ones a download needs to be used
    alone (`sample`, `cruise`, `taxon`, `measurement_type`), each cut to
    the dataset by one rule (`dataset_key`; `sample` also takes the
    samples the dataset’s rows point at and their parents; a shared
    table through its first `*_key`; a small table whole), and the
    supplemental full-resolution tables (`obs_ctd_full`,
    `obs_mets_full`) excluded with why.
  - [`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md):
    those tables in DuckDB, geometry and H3 cell columns dropped, and
    `site_key`, `line`, `station`, `scientific_name`, `common_name` and
    `units` added beside their keys so a row reads without a join;
    stored `ORDER BY ALL`.
    [`bundle_table_signatures()`](https://calcofi.io/calcofi4db/reference/bundle_table_signatures.md)
    signs them for
    [`publish_fingerprint()`](https://calcofi.io/calcofi4db/reference/publish_fingerprint.md).
  - [`bundle_format_decision()`](https://calcofi.io/calcofi4db/reference/bundle_format_decision.md):
    an Excel workbook whenever every table fits an Excel sheet
    (`BUNDLE_XLSX_MAX_ROWS`, 1,048,575 data rows below the header row,
    Excel’s own `EXCEL_MAX_ROWS` of 1,048,576); a CSV longer than that
    is flagged as not openable in a spreadsheet; each reason in plain
    words.
  - [`bundle_readme()`](https://calcofi.io/calcofi4db/reference/bundle_readme.md),
    [`bundle_citation()`](https://calcofi.io/calcofi4db/reference/bundle_citation.md)
    (the dataset’s citation when the provider gave one, always the
    release’s with its DOIs; Markdown and BibTeX),
    [`bundle_license()`](https://calcofi.io/calcofi4db/reference/bundle_license.md)
    (the legal code, shipped in `inst/licenses/`, only for a recognised
    licence id; the provider’s terms URL for `custom`; a plain statement
    and whom to ask when no licence is established) and
    [`bundle_columns()`](https://calcofi.io/calcofi4db/reference/bundle_columns.md)
    (a dictionary from the release’s `metadata.json`).
  - [`write_bundle()`](https://calcofi.io/calcofi4db/reference/write_bundle.md)
    writes the zips;
    [`bundle_zip()`](https://calcofi.io/calcofi4db/reference/bundle_zip.md)
    makes them byte-reproducible (fixed member order, timestamp, mode
    and `TZ=UTC`; an Excel workbook’s internal timestamp fixed too); a
    zip over `BUNDLE_MAX_ZIP_BYTES` (2 GiB) stops the build.
    [`bundle_file_name()`](https://calcofi.io/calcofi4db/reference/bundle_file_name.md)
    names them `calcofi_{dataset_key}_{version}_{format}.zip` (no
    doubled `calcofi_`).
  - [`bundle_manifest_entry()`](https://calcofi.io/calcofi4db/reference/bundle_manifest_entry.md)
    is one dataset’s record in the manifest the website reads
    (`publish/zip/manifest.json`);
    [`fetch_bundle_manifest()`](https://calcofi.io/calcofi4db/reference/fetch_bundle_manifest.md)
    reads it.
- **[`distribution_kinds()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md)
  gains `bundle`** (record-only, like `page`/`notebook`; also in
  `inst/schema/datasets.schema.json`).
  [`dataset_distributions()`](https://calcofi.io/calcofi4db/reference/dataset_distributions.md)
  and
  [`build_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/build_dataset_catalog.md)
  take `bundles =` (the parsed manifest) and add one `kind = "bundle"`
  row per format written, the entry built from the release, else the
  newest; the CSV row carries `skipped`, the formats not offered and
  why. STAC treats a `.zip` as `application/zip` with role `data`.
- `writexl` and `zip` are now Imports (`zip` was Suggests); `readxl`
  joins Suggests (tests).

## calcofi4db 4.39.0

- **New
  [`build_isopycnal()`](https://calcofi.io/calcofi4db/reference/build_isopycnal.md)**:
  the release’s `isopycnal` table, conditions on sigma-theta surfaces
  for every CTD down cast, built by calling
  [`calcofi4r::cc_isopycnal()`](https://calcofi.io/calcofi4r/reference/cc_isopycnal.html)
  (calcofi4r \>= 1.34.0) cruise by cruise with its defaults, which are
  Rasmus Swalethorp’s answers (2026-11-13): 24.0 to 27.0 by 0.2 plus
  25.5 and 26.5, the shallowest crossing, depth, temperature, salinity,
  oxygen, estimated nitrate and spice. One row per cast x surface x
  type, the types `iso_*`
  ([`calcofi4r::cc_isopycnal_type()`](https://calcofi.io/calcofi4r/reference/cc_isopycnal_type.html)),
  every cast x surface keeping its `iso_depth_m` row and `status`.
  Registered in
  [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  (key `sample_key, sigma_theta, measurement_type`; foreign keys to
  `sample`, `cruise`, `grid`, `measurement_type`) and
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md).
- **`build_climatology(isopycnal_tbl = )`: the baseline on density
  surfaces, in the one `climatology`.** Each cast’s value on a surface
  is pooled by the depth bins’ rules (station, the cruise’s month or
  season, window, cruise floor) into a cell with `depth_bin` NULL and
  the surface in a new **`sigma_theta`** column, appended last and NULL
  on every other row; every cast’s value enters the mean, as every `obs`
  row does in a bin. `sigma_theta` joins the climatology’s primary key
  and its nullable key columns, and its sort key (last), so the existing
  rows keep their order.

## calcofi4db 4.38.0

- **A partitioned release table is written and published as one object
  per partition value again.** DuckDB 2.0.0 starts another file for a
  partition once more than `partitioned_write_max_open_files`
  (default 100) are open, so
  [`export_release_parquet()`](https://calcofi.io/calcofi4db/reference/export_release_parquet.md)
  wrote `data_0`, `data_1` and sometimes `data_2.parquet` for 24 of the
  143 cruises of `obs_ctd_full`;
  [`release_objects()`](https://calcofi.io/calcofi4db/reference/release_objects.md)
  gave every file the partition’s one path, the uploads overwrote each
  other, and releases v2026.11.05 and v2026.11.09 published 22 cruises
  short (47.2 M of 287.3 M rows).
  [`export_release_parquet()`](https://calcofi.io/calcofi4db/reference/export_release_parquet.md)
  now raises that limit above the table’s number of partition values for
  the write (and restores it), and stops, naming the partitions, unless
  every partition directory holds exactly one parquet file and there is
  one file per value.
- [`release_objects()`](https://calcofi.io/calcofi4db/reference/release_objects.md)
  stops when two files map to one partition value, and
  [`freeze_plan()`](https://calcofi.io/calcofi4db/reference/freeze_plan.md)
  stops on a duplicated `path`, so a second writer change of this kind
  fails the release instead of overwriting an object.
- **New `check_release_objects(catalog, con, base_url, tables)`**: per
  table of a `catalog.json`, supplemental ones included, the object
  paths are unique, a partitioned table has one object per partition
  value (and at most one single-file twin, as `obs` publishes), and,
  given a connection, the rows in the published objects’ parquet footers
  (no scan) equal the catalog’s `rows`, partitions and twin each.
  Against v2026.11.09 as published it fails the three checks for
  `obs_ctd_full` (169 objects for 143 cruises, 24 paths repeated,
  240,092,665 rows published of 287,281,956) and passes the other 25
  tables; v2026.10.30 passes all. `test_release.qmd` gates promotion on
  it.

## calcofi4db 4.37.0

- **`sample_root` carries `data_stage`**:
  [`build_sample_root()`](https://calcofi.io/calcofi4db/reference/build_sample_root.md)
  now writes the root sample’s own `sample.data_stage` as the table’s
  last column (`VARCHAR`: `final`, `preliminary_with_bottle` or
  `preliminary_without_bottle` on the CTD casts, `NULL` where the
  dataset records no stage, and `NULL` throughout on a `sample` without
  the column). A reader of the 11 MB `sample_root` can now say that a
  cruise’s data are preliminary, per dataset, without fetching the 28 MB
  `sample`: the CalCOFI Explorer marks a preliminary cruise from it, as
  ctd-transects already does from `sample`. The column is added at the
  end, so every existing column keeps its name, type and position;
  `sample` is unchanged.

## calcofi4db 4.36.0

- **New `release_notes_page(md, versions)`**: `RELEASES.md` as the
  public changelog page (`RELEASES.html`) shows it. An `# Unreleased`
  section with no entries is dropped (one with entries is kept), and
  each release heading is followed by a `**DOI:**` line linking that
  release’s own DOI (`https://doi.org/{doi}`) as `versions.json` records
  it; a release with no DOI gets no line, and a range heading lists the
  DOI of each version in its span that has one. The source is unchanged:
  `# Unreleased` stays in `RELEASES.md` for
  [`promote_unreleased()`](https://calcofi.io/calcofi4db/reference/promote_unreleased.md).
  The page led with an empty “Unreleased” heading and printed no
  release’s DOI (found 2026-11-11 on the page of v2026.11.09).

## calcofi4db 4.35.1

- [`build_eml()`](https://calcofi.io/calcofi4db/reference/build_eml.md)
  defines every `customUnit` in an `additionalMetadata/unitList` (id,
  name and a description, never an invented SI conversion), so a
  document with a unit no EML standard unit states exactly still passes
  [`EML::eml_validate()`](https://docs.ropensci.org/emld/reference/eml_validate.html);
  the `custom_units` finding is unchanged. `km` now maps to the standard
  unit `kilometer`. Found by the sightings v2 candidate (2026-11-06):
  `sample_track.length_km` was written as an undefined `customUnit` and
  [`check_eml()`](https://calcofi.io/calcofi4db/reference/check_eml.md)
  stopped the release with `invalid_eml` (“not all custom units are
  defined”).

## calcofi4db 4.35.0

- **New core table `sample_track`**: one row per sample whose event is a
  path on the sea surface (`track_type` `effort_segment`, `sight_line`,
  …), keyed by `sample_key` (FK to `sample`), with the beginning, middle
  and end in x, y and t (`datetime_beg/_mid/_end`,
  `longitude_beg/_mid/_end`, `latitude_beg/_mid/_end`), `length_km` and
  a beginning-to-end `LINESTRING` `geom`. Written by the new
  **[`append_sample_track()`](https://calcofi.io/calcofi4db/reference/append_sample_track.md)**
  (the middle is computed: halfway in time, the great-circle midpoint; a
  NULL length is the great-circle distance, a supplied one is kept).
  [`core_output_tables()`](https://calcofi.io/calcofi4db/reference/core_output_tables.md),
  [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md),
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  and
  [`assemble_core()`](https://calcofi.io/calcofi4db/reference/assemble_core.md)
  carry it;
  [`assemble_core()`](https://calcofi.io/calcofi4db/reference/assemble_core.md)
  stops on a sample with two tracks. `sample` is unchanged: it keeps one
  point per event.
- **New
  [`cogo_true_bearing()`](https://calcofi.io/calcofi4db/reference/cogo_true_bearing.md)**
  (ship heading ± the angle off the bow, by side) and
  **[`cogo_destination()`](https://calcofi.io/calcofi4db/reference/cogo_destination.md)**
  (spherical destination point from a position, a true bearing and a
  distance) for placing a line-transect sighting from the observer’s
  position.

## calcofi4db 4.34.0

- **A cruise’s month is its median cast month, and the seasons are
  DJF/MAM/JJA/SON** (Rasmus Swalethorp 2026-10-16, Ben Best 2026-10-20,
  agreed 2026-10-27). New
  [`add_cruise_median_date()`](https://calcofi.io/calcofi4db/reference/add_cruise_median_date.md)
  stamps `date_median`, `month_median`, `season` and `season_year` on
  the `cruise` reference from the median datetime of each cruise’s root
  samples (a cast with 24 bottles counts once; a cruise with no dated
  sample keeps its key’s month).
  [`build_climatology()`](https://calcofi.io/calcofi4db/reference/build_climatology.md)
  and
  [`build_obs_slim()`](https://calcofi.io/calcofi4db/reference/build_obs_slim.md)
  gain `cruise_tbl` (default `"cruise"`) and read the month and year
  from it, falling back to the `cruise_key`’s YYYY-MM where the table is
  absent or lacks the column.

- **`quarter` is redefined**: 1 = DJF, 2 = MAM, 3 = JJA, 4 = SON (was Q1
  Jan-Mar … Q4 Oct-Dec), on `climatology` (and its `season_*` baseline,
  now pooled by these seasons) and on `obs_env` / `obs_bio`. December
  counts toward the following year’s winter. New exported
  [`cruise_quarter_sql()`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md),
  [`cruise_season_sql()`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md),
  [`cruise_season_year_sql()`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md),
  [`cruise_quarter()`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md)
  and `CC_SEASONS` are the one rule.

- [`build_obs_slim()`](https://calcofi.io/calcofi4db/reference/build_obs_slim.md)
  appends `cruise_month` and `season_year` after `hex7`; the measurement
  catalog’s anomaly series reads `obs_env.cruise_month`. \# calcofi4db
  4.33.1

- [`ctd_n2()`](https://calcofi.io/calcofi4db/reference/ctd_n2.md)
  returns `NA` for a cast whose good bins yield fewer than two finite N²
  mid-points (two good bins, or a degenerate pair) instead of erroring
  in [`approx()`](https://rdrr.io/r/stats/approxfun.html); the full
  ctd-derived render hit it on the first cruise with such a cast.

## calcofi4db 4.33.0

- **Three new derived hydrographic rules, Rasmus Swalethorp’s
  definitions (email “Next Two Weeks Tasks” 2026-09-24, his legacy
  CalCOFI Matlab scripts and his TEOS-10 R draft):**
  - [`profile_threshold_depth()`](https://calcofi.io/calcofi4db/reference/profile_threshold_depth.md):
    the depth at which a profile reaches a threshold, interpolated
    linearly between the two bracketing samples (`D_NClineDepth.m`): the
    **nitracline** at 1 umol/L nitrate (`direction = "above"`), or a
    boundary where oxygen falls to a threshold (`"below"`). A first
    sample already past the threshold counts only when it is no deeper
    than 20 m in a profile of at least 3 samples (`at_surface`);
    otherwise `no_bracket`. Only the shallowest crossing is reported.
    Statuses `ok`, `at_surface`, `no_bracket`, `not_reached`, `no_data`.
  - [`ctd_hypoxic_depth()`](https://calcofi.io/calcofi4db/reference/ctd_hypoxic_depth.md):
    the three **hypoxic boundary depths** in one call, 2.4 mL/L (mild),
    1.4 (hypoxic) and 0.5 (severe, the OMZ core), one row per threshold
    named by its registry key (`hypoxic_depth_24`, `hypoxic_depth_14`,
    `hypoxic_depth_05`).
  - [`ctd_n2()`](https://calcofi.io/calcofi4db/reference/ctd_n2.md): the
    **buoyancy frequency squared** per bin, TEOS-10 (`gsw_Nsquared` on
    absolute salinity and conservative temperature at the mid-points,
    aligned back to the bins), then a centred 10 dbar running mean (in
    place of the draft’s `smooth.spline(spar = 0.4)`, so the value needs
    no tuning parameter; the legacy bottle script used a 10 m centred
    difference).
  - [`ctd_pycnocline()`](https://calcofi.io/calcofi4db/reference/ctd_pycnocline.md):
    the **pycnocline depth** as the pressure of the maximum smoothed N^2
    within 10-200 dbar and that maximum (`n2_max`), with the legacy
    script’s conditions (the cast starts by 15 m, reaches 50 m, at least
    5 points in the window; `F_PycnoclineDepth.m` after Fiedler et
    al. 2013). A value flagged 8/9 never enters any of them. Each has a
    testthat fixture per rule.

## calcofi4db 4.32.0

- **New
  [`check_dataset_consent()`](https://calcofi.io/calcofi4db/reference/check_dataset_consent.md)**,
  the consent gate: no dataset reaches the public database before its
  provider’s final acceptance. For every dataset a release includes it
  reads the standing consent question (the row of
  `metadata/{provider}/{dataset}/questions.csv` with
  `related_field = consent`) and returns one row per dataset —
  `dataset_key`, `consent` (`none` \| `pending` \| `declined` \|
  `given`), `label`, `status`, `answer`, `who`, `answered_date`, `ok`,
  plus `exempt`, `legacy` and `why`. A dataset is ok with no consent
  row, or with a row `answered` whose answer begins with `yes` (or
  `no ask needed`, the convention for a dataset openly licensed at its
  source) and a `who`. `halt = TRUE` (the default, used by
  `release_database.qmd`) stops with every failing dataset and its
  state. `exempt` (a preview run’s `CALCOFI_RELEASE_INCLUDE`) reports a
  dataset without failing it, since the preview is where the decision is
  made; `legacy` (default: every notebook with no `in_release` key,
  i.e. released before the gate existed) reports a pending ask without
  failing, but a provider’s no fails there too. Until now flipping
  `in_release: false` to `true` was enough to publish a dataset.

## calcofi4db 4.31.0

- **New
  [`correct_cruise_ship()`](https://calcofi.io/calcofi4db/reference/correct_cruise_ship.md)**
  corrects a source’s ship code on a single source cruise (`ship_code` +
  `cruise_ym`, from a registry CSV), where a global rename by name and
  code would also change the ship’s correct cruises. The CalCOFI bottle
  database and the picoplankton `studyName` call the July 2009 cruise
  `31M4` (MCARTHUR, out of service since 2003) instead of `33MH`
  (MCARTHUR II), and 198502 is a real `31M4` cruise. A registry row for
  the dataset that matches nothing stops the ingest.
- **[`check_cruise_key_integrity()`](https://calcofi.io/calcofi4db/reference/check_cruise_key_integrity.md)
  check 11 (`derived_co_occupied`, hard)**: a root sample on a `derived`
  cruise at a station an `swfsc_ichthyo` site occupied within
  `co_occupation_hours` (default 24) under a different `cruise_key`
  fails the release, with `known_co_occupied` for named exceptions.
  Every release through v2026.10.21 kept the July 2009 bottle casts and
  picoplankton samples on a derived `2009-07-31M4` beside SWFSC’s
  `2009-07-33MH` with the same dates, and checks 1-10 passed: the
  derived row satisfied the FK, its NODC was the stated ship’s own, its
  span was its own events’ and the overlap check compares one ship’s
  cruises only. The check now needs `sample.site_key`.

## calcofi4db 4.30.0

- [`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  and
  [`archive_sources()`](https://calcofi.io/calcofi4db/reference/archive_sources.md)
  never upload a dataset whose ingest says `in_release: false` to a
  bucket anyone can read (`CC_PUBLIC_BUCKETS`: `calcofi-db`,
  `calcofi-files-public`). The dataset is recognized from an
  `ingest/{key}` or `archive/{provider}/{dataset}` prefix or from
  `provider` + `dataset`. Its sources go to the private twin
  `calcofi-files-private`, so they are still kept; its staged parquet
  goes to the private preview bucket named by `CALCOFI_PREVIEW_BUCKET`,
  or is skipped with a warning while none is set. Before this,
  re-rendering one of the withdrawn cetacean notebooks would have
  re-published their sources and parquet.
- New
  [`gcs_bucket_for_dataset()`](https://calcofi.io/calcofi4db/reference/gcs_bucket_for_dataset.md)
  is that rule, and `CC_PUBLIC_BUCKETS` the list.

## calcofi4db 4.29.0

- **[`archive_sources()`](https://calcofi.io/calcofi4db/reference/archive_sources.md)
  keeps every file an ingest reads in an immutable GCS archive**, once
  per content at `archive/sources/{provider}/{dataset}/{md5}/{file}`
  ([`source_archive_path()`](https://calcofi.io/calcofi4db/reference/source_archive_path.md)):
  an object already there costs nothing, one the `_sync/` mirror holds
  is copied server side, anything else is uploaded, and a failed copy or
  upload stops the render. On the Mac mini `dir_data` is a plain folder
  nothing syncs back to GCS, so a zip fetched from calcofi.org existed
  only there; when calcofi.org stopped serving the 1995-98 FinalQC zips,
  no copy was kept anywhere. The plan is the pure
  [`plan_source_archive()`](https://calcofi.io/calcofi4db/reference/plan_source_archive.md).
- **[`publish_release_notes()`](https://calcofi.io/calcofi4db/reference/publish_release_notes.md)
  writes the DOI into `versions.json` itself.** It passed nothing for
  the version it had just stamped, so
  [`build_versions_json()`](https://calcofi.io/calcofi4db/reference/build_versions_json.md)
  read that catalog back over public HTTPS, got the cached copy without
  the DOI, and every `versions.json` through v2026.10.20 had the DOI
  patched in by hand. The record now comes from the local catalog
  ([`versions_record()`](https://calcofi.io/calcofi4db/reference/versions_record.md),
  new), and the local `data/releases/versions.json` is rewritten too.
- **`metadata.json` `sources[]` records `md5`, `url` and `archive`**
  when the stamp table carries them
  ([`sources_block()`](https://calcofi.io/calcofi4db/reference/stamp_source_access.md)),
  so the sidecars answer which bytes a release read and where they are
  kept.
  [`archive_sources()`](https://calcofi.io/calcofi4db/reference/archive_sources.md)
  returns such a table for `build_metadata_json(sources = )`.

## calcofi4db 4.28.1

- **[`validate_measurement_faces()`](https://calcofi.io/calcofi4db/reference/validate_measurement_faces.md)
  reports a stand-in that has its own NERC P01** (rule
  `standsin_own_p01`, when `measurement_type_path` is given). A
  `standsin` face borrows another key’s face and NERC chain, so a key
  with its own `nerc_p01` must take `scale` (or a face of its own).
  calcofi.io’s face check refused `sigma_theta_teos10` on these grounds,
  but only at the v2026.10.20 deploy; the validator now catches it
  before a release.

## calcofi4db 4.28.0

- **[`complete_cruise_reference()`](https://calcofi.io/calcofi4db/reference/complete_cruise_reference.md)
  fills the span of a reference cruise that has none.** Since SWFSC’s
  2026-10-14 export the `Cruise` table is the union of its `dbo` and
  `stg` schemas, so a cruise with no `Station` row (50 of 739) arrives
  with `date_min` / `date_max` NULL. Twenty-one of those were `derived`
  rows in v2026.10.19, carrying the min/max event date of the samples
  keyed to them; as `swfsc` rows they would have lost that span, and
  check 6 of
  [`check_cruise_key_integrity()`](https://calcofi.io/calcofi4db/reference/check_cruise_key_integrity.md)
  (an event within its cruise’s span) skips a NULL span without a word.
  An existing row whose span is NULL and that some dataset keys events
  to now takes those events’ observed min/max, before any derived row is
  added; a row with a span keeps it, and a row no dataset keys to stays
  NULL. The rows filled come back as `attr(, "span_filled")`
  (`cruise_key`, `date_min`, `date_max`, `cruise_key_datasets`) and are
  counted in the message.
- **`ichthyo_net` is a released table.**
  [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  declares `swfsc_ichthyo`’s second dataset-owned table — one row per
  net: the net’s `sample_key`, SWFSC’s `net_uuid` and `tow_uuid`,
  `net_side` (S / P / NULL), `tow_number` and `tow_type` — keyed
  `sample_key` with an FK to `sample`, and
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  orders it by that key. Net side and tow number were the two source
  columns the core projection dropped; they are what tells the two nets
  of a bongo pair, and two tows of one type at one station occupation,
  apart, and the SIO PIC “Parent Net Event” crosswalk joins on them.

## calcofi4db 4.27.0

- **New
  `bottle_spice_sigma0(temperature, salinity, depth, longitude, latitude, q_temperature, q_salinity)`**:
  spice (`spiciness0`) and TEOS-10 sigma-theta (`sigma_theta_teos10`,
  `gsw_sigma0`) per bottle from the bottle’s own in-situ temperature and
  practical salinity, at the sea pressure
  `gsw_p_from_z(-depth, latitude)`. Spice is computed by
  [`ctd_spice()`](https://calcofi.io/calcofi4db/reference/ctd_spice.md),
  so the bottle and CTD series share one definition. A bottle whose
  temperature or salinity is flagged 8 or 9 gets neither value (flags
  first; `"8.0"` is `"8"`). Code 6 and an empty code count as good, and
  a missing or non-finite input gives `NA`. Returns a tibble
  (`pressure_dbar`, `spiciness0`, `sigma_theta_teos10`). It is the rule
  behind the new `calcofi_bottle-derived` dataset (thread “calcofi
  derived data”, Rasmus Swalethorp 2026-10-19, Ben Best 2026-10-20).
- **New `merge_source_datasets(current, dataset_key)`** adds a dataset
  to a measurement type’s `;`-separated `_source_datasets` and keeps the
  datasets already listed, so two ingests that publish one type
  (`spiciness0` from `calcofi_ctd-derived` and `calcofi_bottle-derived`)
  no longer narrow it to themselves when they re-render.
  **`add_measurement_source_dataset(types, dataset_key, path)`** does
  the same on `measurement_type.csv` itself: it changes only
  `_source_datasets`, refuses an unknown type, writes with `na = ""` and
  writes nothing when the dataset is already listed.

## calcofi4db 4.26.0

- **`measurements.json` carries an authored `short_label` per key**
  (calcofi.io issue
  [\#30](https://github.com/calcofi/calcofi4db/issues/30) D13): the
  short title a measurement page head shows beside its face, while
  `label` keeps the full name with its method notes.
  [`build_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/build_measurements_catalog.md)
  reads it from the face registry and emits it right after `label`; a
  key without one is `null`, never cut from `label`.
  `measurements.schema.json` adds `short_label` as an optional nullable
  string, so earlier records still validate.
- **`metadata/measurement_face.csv` gains a `short_label` column after
  `key`.**
  [`read_measurement_face()`](https://calcofi.io/calcofi4db/reference/read_measurement_face.md)
  returns it, and reads a registry without the column (an older header)
  with `short_label` `NA`.
  [`register_measurement_face()`](https://calcofi.io/calcofi4db/reference/register_measurement_face.md)
  writes it and refuses a short_label that is blank, longer than 48
  characters, ends in punctuation, or is already used by another key
  (ignoring case).
  [`validate_measurement_faces()`](https://calcofi.io/calcofi4db/reference/validate_measurement_faces.md)
  reports the same four rules (`empty_short_label`,
  `short_label_too_long`, `short_label_trailing_punct`,
  `duplicate_short_label`); an empty cell is allowed.
- **Fix: a `#` inside a registry field is no longer read as a comment.**
  [`read_variable()`](https://calcofi.io/calcofi4db/reference/read_variable.md)
  and the measurement-face readers used
  `readr::read_csv(comment = "#")`, which cut every line at its first
  `#`, so a `source_url` with a text fragment (`…/#:~:text=…`) lost its
  tail and the `note` after it (two `measurement_chem.csv` rows). Only
  the leading block of `#` lines is skipped now.

## calcofi4db 4.25.0

- **New `read_gazetteer_layer(slug, version, manifest, cache_dir)`**
  reads one oceanmetrics gazetteer collection’s `places.parquet` as an
  `sf` (EPSG:4326, geometry column `geometry`), so `ingest_spatial.qmd`
  can append gazetteer layers to `spatial` / `spatial_attribute` as
  regions. The read is pinned to the manifest’s `version` and
  `parquet_sha256` and **errors on a sha256 mismatch**. Older manifests
  work too: without `parquet` the URL is `<base><slug>/places.parquet`,
  and without `parquet_sha256` the hash comes from
  `<base><slug>/versions.json`. Verified copies are cached under
  `cache_dir`. `place_id`, `name`, `status`, `status_date`,
  `status_source`, `status_upstream` and `status_history` come first,
  and a column the parquet lacks (today: `status_upstream`,
  `status_history`) is `NA`. The native attributes follow, and the
  result has attribute `gazetteer` = `list(slug, version, sha256, url)`.
  GeoParquet is read through arrow, so no GDAL Parquet driver is needed.
- **[`build_spatial_layers()`](https://calcofi.io/calcofi4db/reference/build_spatial_layers.md)
  emits `region_status` for every layer.** It lists
  `{name, status, status_date}` for each region that has at least one
  `sample_spatial` membership and a non-empty `status` in
  `spatial_attribute` (`fld` `status` / `status_date`, joined on
  `spatial_key`). It is `NULL` when no region qualifies, and also when
  `sample_spatial` or `spatial_attribute` is absent.
- **A gazetteer row (registry `source_url` set) that has rows in
  `spatial` now counts from `spatial`** (`n_features`, `bbox`, `names`,
  `n_memberships`), like any other layer. A gazetteer row with no rows
  in `spatial` still counts from the manifest, as before. Gazetteer rows
  also get the matched manifest row’s `status`, `status_history`,
  `status_label`, `created`, `updated`, `source_date` and
  `gazetteer_version`. Each is `NULL` when the manifest lacks it and on
  non-gazetteer rows.

## calcofi4db 4.24.0

- **[`build_climatology()`](https://calcofi.io/calcofi4db/reference/build_climatology.md)
  gives the per-cast derived products a baseline** (new argument
  `cast_types`). A cast’s mixed-layer depth, chlorophyll-maximum depth
  and value, and integrated chlorophyll live in `sample_measurement`
  with no depth, so `obs` never saw them. The named types are pooled by
  the same rules (station, cruise month, window, quality, cruise floor)
  with **`depth_bin` NULL**, meaning “a per-cast value”. A per-bin join
  on `depth_bin = <n>` never matches one. (Rasmus Swalethorp,
  2026-10-07.)
- **A seasonal baseline beside the monthly one** (new argument `season`,
  default `FALSE`; the release passes `TRUE`). The quarter is that of
  the cruise’s designated month (Q1 Jan–Mar … Q4 Oct–Dec). New columns
  are appended: `quarter`, `season_mean`, `season_sd`, `season_n`,
  `season_n_cruises`, on every month of a quarter that passes the cruise
  floor. A month below the monthly floor but inside a passing quarter
  gets a row with **`clim_mean` NULL**, which means “no monthly
  baseline”, the same as an absent row. Nothing that sums the table
  counts a cell twice. (Rasmus Swalethorp, 2026-10-06.)
- [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  returns `nullable_key_columns` (`climatology.depth_bin`), and
  [`check_release_relationships()`](https://calcofi.io/calcofi4db/reference/check_release_relationships.md)
  treats a declared nullable key column as a value instead of a failure.
- [`check_release_relationships()`](https://calcofi.io/calcofi4db/reference/check_release_relationships.md)
  no longer errors when there are no foreign keys (or no primary keys)
  to check.
- The measurement pages’ anomaly
  ([`build_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/build_measurements_catalog.md))
  ignores climatology rows whose monthly `clim_mean` is NULL, so
  `n_values` and `n_cruises` count only values that have a monthly
  normal.
- **[`build_obs_slim()`](https://calcofi.io/calcofi4db/reference/build_obs_slim.md)
  stamps the cruise’s year and quarter**, not the cast’s calendar date
  (the date only where `cruise_key` does not parse). The Explorer’s
  season filter therefore keeps 2607’s 30 June casts in Q3 along with
  the rest of the July cruise, the same season their baseline is filed
  under.

## calcofi4db 4.23.0

- **[`build_spatial_layers()`](https://calcofi.io/calcofi4db/reference/build_spatial_layers.md)
  carries the gazetteer-backed rows of the explore registry.** Two new
  optional registry columns, `source_layer` (the vector layer name
  inside the row’s own archive) and `popup_fields` (`|`-separated popup
  properties, emitted as a JSON array), pass through to
  `spatial_layers.json` beside `source_url`. A `pmtiles` row with a
  `source_url` is served from the oceanmetrics gazetteer, so it no
  longer triggers the “no features in `spatial`” warning, and its
  `n_features`/`bbox` come from the gazetteer manifest (new argument
  `gazetteer_manifest`, default
  `https://storage.oceanmetrics.io/gazetteer/index/layers.json`, rows
  matched on `pmtiles` = `source_url`). When the manifest cannot be read
  (the bucket answers 403 today) a message is printed and those rows
  keep zero features and no bbox. Registries without the new columns
  build exactly as before. (CalCOFI/explore#16)

## calcofi4db 4.22.0

- **The climatology files a cast under its cruise’s month, not its
  calendar date.**
  [`build_climatology()`](https://calcofi.io/calcofi4db/reference/build_climatology.md)
  groups by the month (and tests the window on the year) that
  `cruise_key` designates (`YYYY-MM-NODC`), falling back to `datetime`
  only when the key does not parse. A cruise often starts in the last
  days of the month before: CalCOFI 2607 (`2026-07-3322`) worked line
  93.3 inshore of station 50 on 30 June, so its anomaly looked up a June
  baseline that does not exist and ctd-transects drew nothing there
  (Rasmus Swalethorp, 2026-10-06). In 1993–2013 9.9 % of CTD casts and
  9.3 % of bottle samples are dated in another month than their
  cruise’s. Consumers match on `substr(cruise_key, 6, 2)`. The
  measurement pages’ anomaly series
  ([`build_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/build_measurements_catalog.md))
  matches the same month.

## calcofi4db 4.21.0

- **[`check_depth_constant_series()`](https://calcofi.io/calcofi4db/reference/check_depth_constant_series.md)
  takes a composite cast key.** `cast_col` may name several columns that
  together identify a cast,
  e.g. `c("cruise_key", "cast_key", "cast_dir")`, returned as that many
  key columns. The CTD ingest called it with `ctd_cast_uuid`, which is
  unique per depth scan, so a “cast” held one value and was almost never
  judged (32 cells withheld on the 2026-10-04 render against 441
  constant casts in the census; CalCOFI/workflows#131).
- **New
  [`check_zero_runs()`](https://calcofi.io/calcofi4db/reference/check_zero_runs.md).**
  Finds runs of exact zeros within a cast (at least `min_n` = 6 values
  over `min_span_m` = 50 m, a depth step of at most `max_gap_m` = 5 m
  inside a run, a non-zero value ends it), the part of a cast a failed
  regression clipped to 0 while the rest varies (the CTD team’s
  station-corrected oxygen: 0.0 from 322 to 517 m beside a sensor at 26
  umol/kg). A sibling of
  [`check_depth_constant_series()`](https://calcofi.io/calcofi4db/reference/check_depth_constant_series.md),
  which tests the whole cast; the caller chooses the series, since an
  exact 0 can be a real estimate clipped at zero (surface nitrate).

## calcofi4db 4.20.0

- **[`check_depth_vs_seafloor()`](https://calcofi.io/calcofi4db/reference/check_depth_vs_seafloor.md)
  gains `nominal_datasets`.** A dataset named there publishes a nominal
  depth, the most a gear could reach rather than where it went (SWFSC
  ichthyoplankton `Net.NetDepth`, the maximum possible depth of the
  net). Its depths leave the main measure and are measured on their own:
  attribute `nominal` and column `n_over_nominal` in `summary`, so a
  release ratchets the two separately. Default
  [`character()`](https://rdrr.io/r/base/character.html): behaviour
  unchanged. Also fixed: with no finding at all the function errored in
  [`aggregate()`](https://rdrr.io/r/stats/aggregate.html) (“no rows to
  aggregate”).
- **`fish` is a released table.**
  [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  declares swfsc_ichthyo’s `fish` (SWFSC’s Fish table: fish grown past
  the larval stage, per net and species code) with key
  `(sample_key, species_id)` and FKs to `sample` and `taxon`;
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  orders it by that key, so the deterministic export writes it.

## calcofi4db 4.19.1

- **A failed
  [`check_data_integrity()`](https://calcofi.io/calcofi4db/reference/check_data_integrity.md)
  now stops a non-interactive render.** It used to set knitr
  `eval = FALSE` on the remaining chunks and return, so `quarto render`
  exited 0 and `targets` recorded the target as built with nothing
  written: `ingest_swfsc_ichthyo.qmd` halted at this checkpoint on the
  provider’s 2026-09 exports (30 table-level mismatches by 2026-10-04)
  while v2026.09.11 to v2026.10.01 shipped its 2026-09-04 shard. New
  argument `stop_on_fail`, default `!rlang::is_interactive()`:
  [`stop()`](https://rdrr.io/r/base/stop.html) with the mismatch summary
  in a render or
  [`tar_make()`](https://docs.ropensci.org/targets/reference/tar_make.html);
  the old `eval = FALSE` behaviour interactively, or with
  `stop_on_fail = FALSE` to render the failure report on purpose.
  [`check_multiple_datasets()`](https://calcofi.io/calcofi4db/reference/check_multiple_datasets.md)
  gains the same argument.

## calcofi4db 4.19.0

### The rebuilt CalCOFI grid, and a crosswalk from the previous one (CalCOFI/workflows#130)

- **[`assign_grid_key()`](https://calcofi.io/calcofi4db/reference/assign_grid_key.md)
  is deterministic on a shared edge.** The rule was
  `SELECT g.grid_key ... WHERE ST_Intersects(...) LIMIT 1` with no
  order, so a position on an edge two cells share keyed to whichever the
  join met first. It is now `min(g.grid_key)`: the key that sorts first
  in byte order, NULL when the position is in no cell.
  [`calcofi4r::cc_grid_key()`](https://calcofi.io/calcofi4r/reference/cc_grid_key.html)
  is the same rule in R. Measured on the rebuilt grid: the two agree on
  all 226,762 distinct `sample` positions of v2026.10.01 and on all
  20,848 cell vertices (10,027 of them on an edge two or more cells
  share), where the old rule gave another key on about 5,000 (a
  different count each run, being unordered).
- **[`build_grid_reference()`](https://calcofi.io/calcofi4db/reference/build_grid_reference.md)
  ships whatever
  [`calcofi4r::cc_grid`](https://calcofi.io/calcofi4r/reference/cc_grid.html)
  is**, which from calcofi4r 1.25.0 is one cell per official station
  (the Voronoi tessellation of the 113 official positions, confined to
  the previous cells it replaces) beside the 112 previous cells beyond
  the official pattern, kept as they were: 225 cells. The table’s
  columns are unchanged. New arguments `cc_grid =` and `cc_grid_ctrs =`
  (defaults: the bundled datasets) let a test or a variant pass its own
  cells; where `cc_grid` carries its own `grid_key` the key derived from
  `sta_key` must equal it, and a duplicated key stops the build.
  `grid.geom_ctr` is the cell’s station, no longer the centroid of its
  largest polygon.
- **New
  [`grid_crosswalk()`](https://calcofi.io/calcofi4db/reference/grid_crosswalk.md),
  [`build_grid_crosswalk()`](https://calcofi.io/calcofi4db/reference/build_grid_crosswalk.md)
  and
  [`check_grid_crosswalk()`](https://calcofi.io/calcofi4db/reference/check_grid_crosswalk.md).**
  84 of the 113 station cells keep a key whose polygon changed, so
  nothing may map between the grids by name. `build_grid_crosswalk(con)`
  writes the release table `grid_crosswalk` from the connection’s `grid`
  and
  [`calcofi4r::cc_grid_v1`](https://calcofi.io/calcofi4r/reference/cc_grid_v1.html):
  one row per overlapping pair, `prev_grid_key`, `grid_key`,
  `overlap_km2`, `prev_frac` (share of the previous cell) and
  `grid_frac` (share of the current cell), areas in EPSG:3310; a pair
  that overlaps by under 100 m² is numerical and left out. Shares are of
  the whole cell and are never rescaled: a previous cell’s shares sum to
  one less the part of it that is land under the finer coastline (180 of
  218 sum to one within 1e-6; the smallest sum is 0.978). A kept cell is
  an identity row.
  [`check_grid_crosswalk()`](https://calcofi.io/calcofi4db/reference/check_grid_crosswalk.md)
  is the gate: every cell of both grids present, no repeated pair, no
  key of neither grid, no previous cell over one, none under `min_cover`
  (0.95); a current cell over one is reported as `overlapped`, because
  the previous cells overlap each other slightly along the line 93.3 /
  line 100 boundary.
- **New
  [`check_grid_key_assignment()`](https://calcofi.io/calcofi4db/reference/check_grid_key_assignment.md)**:
  recomputes the cell of every `sample` position against the
  connection’s `grid` and stops when a row’s `grid_key` is not that
  cell. 84 of the previous keys survive as names over polygons that
  changed, so an ingest staged against the previous grid passes the
  foreign-key check on `grid_key` while naming the wrong water: of
  v2026.10.01’s keys, 185,761 are not the row’s cell in the rebuilt grid
  and 59,688 of those are still valid keys. A position inside a cell on
  a row with no key is reported, not failed. A row that inherits its key
  from a parent event at another position (a cast-matched `calcofi_dic`
  sample) fails it.
- [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  declares `grid_crosswalk`’s primary key (`prev_grid_key`, `grid_key`)
  and
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  its export order, so `release_database.qmd` can freeze it.

## calcofi4db 4.18.0

- **`hex7` on `sample` and `sample_root`** (Ben, 2026-10-02), so a
  per-sample value in `sample_measurement` (a cast’s mixed-layer depth)
  can be drawn in a hexagon lens, on non-root samples too. New
  [`add_sample_hex7()`](https://calcofi.io/calcofi4db/reference/add_sample_hex7.md)
  rebuilds `sample` (by `SELECT`, never `UPDATE`: the table holds a
  CRS-tagged `geom`) with a trailing `UBIGINT` `hex7`: the resolution-7
  **parent of the resolution-10 cell** of the row’s position, `NULL`
  where either coordinate is `NULL`, `NaN` or infinite. It is built from
  the same two SQL fragments as `obs.hex_id`
  ([`append_obs()`](https://calcofi.io/calcofi4db/reference/append_obs.md))
  and `obs_bio.hex7` / `obs_env.hex7`
  ([`build_obs_slim()`](https://calcofi.io/calcofi4db/reference/build_obs_slim.md)),
  so the two sides cannot drift. It is not the resolution-7 cell the
  position falls in: H3 cells do not nest exactly, and on v2026.10.01
  the two differ for 101,770 of 1,463,329 positioned samples.
- **[`build_sample_root()`](https://calcofi.io/calcofi4db/reference/build_sample_root.md)
  carries `hex7`** as its last column, copied from `sample` and never
  recomputed, so the two tables agree for every root. On a `sample` that
  was not stamped the column is `NULL` and a message says so.
- New
  [`check_sample_hex7()`](https://calcofi.io/calcofi4db/reference/check_sample_hex7.md),
  the release gate: `hex7` is present exactly where the position is
  finite, is a resolution-7 cell, is equal on `sample` and `sample_root`
  for every root, and an observation sitting at its own sample’s
  position is in its sample’s cell. An observation in another cell than
  its sample is reported, not failed: a CTD scan carries its own
  position, the cast carries one (893 of the 9,275 `calcofi_ctd-derived`
  casts of v2026.10.01 have scans in more than one resolution-7 cell).
- The position-to-cell fragment behind
  [`append_obs()`](https://calcofi.io/calcofi4db/reference/append_obs.md)
  now refuses a `NaN` or infinite coordinate itself.
  [`append_obs()`](https://calcofi.io/calcofi4db/reference/append_obs.md)
  output is unchanged (it normalised its input already).
- New
  [`diff_stage_vs_release()`](https://calcofi.io/calcofi4db/reference/diff_stage_vs_release.md)
  (+
  [`diff_stage_vs_release_rows()`](https://calcofi.io/calcofi4db/reference/diff_stage_vs_release.md)):
  the dry run behind the rule “a data fix is diffed against the release
  before it is re-staged”. It compares an ingest’s staged `obs` /
  `obs_ctd_full` / `sample_measurement` with a release (a local release
  directory, a
  [`calcofi4r::cc_catalog()`](https://calcofi.io/calcofi4r/reference/cc_catalog.html)
  list or a version resolved through calcofi4r) and returns one row per
  table x `measurement_type`: rows on each side, unchanged, added,
  removed, filled, blanked, NaN \<-\> NULL, changed beyond `tolerance`,
  qual changed, the largest absolute change and the duplicate keys on
  each side. Every type on either side (and every type named in
  `measurement_type =`) gets a row. The differing rows, largest change
  first, are in `attr(, "rows")`. Optional `cruise_key =` /
  `measurement_type =` filters; big tables are diffed in batches of
  whole cruises inside a 3 GB, 2-thread DuckDB. `calcofi4r` joins
  Suggests.
- **The CTD team’s definitions are the defaults of the derived
  products** (Rasmus Swalethorp, 2026-09-23, `calcofi_ctd-derived`
  questions.csv Q01/Q02, adopted 2026-10-01; CalCOFI/workflows#101,
  [\#102](https://github.com/calcofi/calcofi4db/issues/102)). Every
  value these produce for a cast changes:
  - [`ctd_mld()`](https://calcofi.io/calcofi4db/reference/ctd_mld.md):
    the sigma-theta threshold defaults to **0.02 kg m^-3** from the 10 m
    reference (was 0.03). The criterion stays an argument
    (`threshold = 0.125`, `criterion = "temperature"`), and the edge
    cases are unchanged: `no_reference` when the cast does not bracket
    10 m, `mixed_to_bottom` when it never crosses.
  - [`ctd_chl_max()`](https://calcofi.io/calcofi4db/reference/ctd_chl_max.md):
    the depth of the highest value of a **3 m running mean** (was a
    5-sample running median). The window is in metres of depth, not
    samples, so an uneven grid or a gap averages what is there, and it
    is truncated at the ends of the profile. `window_m` defaults to 3;
    `window_m = 0` takes the raw maximum. `chl_max_value` is the running
    mean at that depth.
  - [`ctd_integrate()`](https://calcofi.io/calcofi4db/reference/ctd_integrate.md)
    gains `method = c("sum", "trapezoid")` and `bin_m = 1`. The default
    `"sum"` adds up the 1 m bins from the surface to `z_max`, the
    provider’s rule for the CTD; `"trapezoid"` is the old integral, for
    bottle data. A bin missing inside the profile is interpolated, never
    counted as zero. The result gains a `method` column.
- **[`build_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/build_measurements_catalog.md)
  reads the per-cast types.** The new `sample_measurement_datasets`
  (default `"calcofi_ctd-derived"`) projects those datasets’
  `sample_measurement` rows through `sample` (and `sample_root`) onto
  the `obs_env` columns. The mixed-layer depth, chlorophyll-a maximum
  and integrated chlorophyll-a now each get a `measurements.json` entry:
  series and measurement carry `grain: "sample"`, there are no depth
  bands and no anomaly, and `counts$sample_measurement_rows` counts the
  rows. A per-cast row with a `measurement_qual` needs the new
  `sample_qual_ok_sql` predicate, so a flag is never read as good.
  [`check_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/check_measurements_catalog.md)
  gains the `sample_measurement_rows` check, and its `series_total` gate
  is now `obs_env_rows + sample_measurement_rows`. The schema stays 1.1;
  the additions are optional fields.

## calcofi4db 4.17.3

- New
  [`check_depth_constant_series()`](https://calcofi.io/calcofi4db/reference/check_depth_constant_series.md):
  per (cast, measurement type), the series that hold one identical value
  at every depth. A derived series can be in bounds, unflagged and still
  not a profile; the CTD provider’s `EstNO3_CruiseCorr` is one value
  over the whole cast on 441 of 5,066 judged casts (every judged cast of
  2504SH, 2304SH, 2307SR and four more cruises; census of 2026-10-01),
  mostly exact zeros, which neither
  [`check_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/check_measurement_bounds.md)
  nor a provider flag can see. A cast is judged only with at least
  `min_n` (6) finite values over at least `min_span_m` (50) m, and is
  constant when its range is below `tol` (1e-9); a short cast is never
  flagged. Takes a DBI connection (the long table) or a data frame; the
  result’s `judged` attribute gives the denominator per type.

## calcofi4db 4.17.2

- **[`check_taxon_registries()`](https://calcofi.io/calcofi4db/reference/check_taxon_registries.md)
  gains `exclude =`** (default `character(0)`): the `dataset_key`s
  staged with `calcofi.in_release: false`, whose `taxon_override.csv` /
  `taxon_group.csv` rows are expected to match nothing in the release
  connection. Pass `release_excluded_datasets(here())`. Their rows are
  skipped, while a typo for any other dataset still fails, and the error
  lists the held-out set separately from the supplied one. Motivated by
  CalCOFI/workflows#117: three held-out cetacean ingests
  (`sio_cetacean-*`) added 13 override rows, which would otherwise have
  halted the next release at `taxon_authority_coverage`.

## calcofi4db 4.17.1

- **A URL this release has not written yet is no longer a dead link.**
  [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  probed every dataset’s STAC collection URL before
  `release_database.qmd` uploaded the STAC tree, so a dataset in its
  first release failed the gate (`url_dead`, HTTP 404). The existing
  datasets passed only on the previous run’s objects. It was first hit
  by `calcofi_ctd-derived` on 2026-09-24, the first new dataset since
  STAC landed on 2026-09-05. The new `pending_base` argument makes a
  404/410/451 under that root `url_pending` (level `pending`, which
  [`assert_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/assert_dataset_catalog.md)
  reports but never blocks on). The new
  [`recheck_pending_urls()`](https://calcofi.io/calcofi4db/reference/recheck_pending_urls.md)
  re-probes exactly those rows after the upload, and any still dead
  becomes `url_dead` for
  [`assert_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/assert_dataset_catalog.md)
  to stop on. Without `pending_base`, nothing changes.
- New `release_stac_base(release_prefix)`: the one rule for a release’s
  STAC root (`stac-staging/` for a staging prefix, else `stac/`), now
  the default of
  [`build_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/build_dataset_catalog.md)’s
  `stac_base` and what `release_database.qmd` passes as `pending_base`.

## calcofi4db 4.17.0

- New
  [`infer_ship_by_occupation()`](https://calcofi.io/calcofi4db/reference/infer_ship_by_occupation.md):
  for an event with no ship but a CalCOFI `site_key` and a time, the
  ship of the one reference station occupation (default: the
  `swfsc_ichthyo` sites) at that station within `tolerance_hours`
  (default 24). It sets only `ship_key` (+
  `ship_key_method = 'occupation'`);
  [`resolve_cruise_key()`](https://calcofi.io/calcofi4db/reference/resolve_cruise_key.md)
  then keys the row by span as usual. Two or more candidate cruises
  leave the row ship-less and list them in `cruise_key_candidates`, so a
  multi-ship month is reported, never guessed. A ship the source
  recorded is never overwritten. Motivated by CalCOFI/workflows#109: 97
  of the CDFW Dungeness crab sorting log’s 216 examined tows shipped
  with no `cruise_key`, because the log names no ship and its
  designations (`CALCOFI 0404/0504/0604/0804`) fall in months with two
  or three ships at sea.

## calcofi4db 4.16.1

- [`build_eml()`](https://calcofi.io/calcofi4db/reference/build_eml.md)
  writes the licence in `intellectualRights` as a
  `<ulink url=…><citetitle>…</citetitle></ulink>` inside `<para>`, the
  only form GBIF’s (and IPT’s) parser reads. It was plain text, so every
  declared licence failed GBIF’s “can be indexed” check, even a clean
  CC-BY-4.0 or CC0-1.0 (Betty Huang,
  [\#10](https://github.com/calcofi/calcofi4db/issues/10)). The URL and
  name are XML-escaped.
- [`check_eml()`](https://calcofi.io/calcofi4db/reference/check_eml.md)
  gains `license_not_linked` (warn): a licence stated as plain text with
  no `<ulink>`, which happens when the record has no `license_url`.

## calcofi4db 4.16.0

### CTD derived hydrographic products (CalCOFI/workflows#98)

The rules for the values Rasmus Swalethorp asked to see beside the
measured CTD series (CTD-on-EDI meeting 2026-09-16; email 2026-09-22),
each once, so the coming `calcofi_ctd-derived` ingest, a notebook and a
test cannot disagree. Every function drops a value flagged 8/9 before it
computes, and all of them take full-resolution 1 m bins, not the thinned
`ctd_thin` series.

- [`ctd_sigma_theta_ave()`](https://calcofi.io/calcofi4db/reference/ctd_sigma_theta_ave.md)
  averages `sigma_theta_1` / `sigma_theta_2` by the
  [`combine_sensor_pair()`](https://calcofi.io/calcofi4db/reference/combine_sensor_pair.md)
  flag rule ([\#99](https://github.com/calcofi/calcofi4db/issues/99)).
- [`ctd_spice()`](https://calcofi.io/calcofi4db/reference/ctd_spice.md)
  gives spiciness at 0 dbar (TEOS-10 `gsw_spiciness0()`, Rasmus’s
  recipe; positive = spicy, negative = minty) from temperature and
  practical salinity
  ([\#100](https://github.com/calcofi/calcofi4db/issues/100)).
- [`ctd_mld()`](https://calcofi.io/calcofi4db/reference/ctd_mld.md)
  gives the threshold mixed-layer depth of one cast. `criterion`
  (`sigma_theta` \| `temperature`), `threshold` and `ref_depth` are
  arguments; the defaults (10 m, Delta sigma-theta 0.03 kg m^-3, de
  Boyer Montegut et al. 2004; 0.2 deg C for temperature) await Rasmus’s
  confirmation. Statuses: `ok`, `mixed_to_bottom`, `no_reference`,
  `no_data` ([\#101](https://github.com/calcofi/calcofi4db/issues/101)).
- [`ctd_chl_max()`](https://calcofi.io/calcofi4db/reference/ctd_chl_max.md)
  gives the depth of the chlorophyll-a maximum after a 5 m running
  median ([\#102](https://github.com/calcofi/calcofi4db/issues/102)).
- [`ctd_integrate()`](https://calcofi.io/calcofi4db/reference/ctd_integrate.md)
  gives the trapezoidal depth integral to 200 m or the cast bottom, with
  the shallowest sample carried to the surface only when it is no deeper
  than 5 m ([\#102](https://github.com/calcofi/calcofi4db/issues/102)).
- [`ctd_geostrophic()`](https://calcofi.io/calcofi4db/reference/ctd_geostrophic.md)
  gives the relative geostrophic velocity between adjacent stations
  (`gsw_geo_strf_dyn_height()`, `p_ref = 500`; Rasmus’s recipe). Pairs
  where a cast is shallower than `p_ref` are flagged `shallow`, and a
  station closer than `min_dx_km` (default 10 km) to the last one kept
  is skipped, since `1 / dx` turns the extra inshore stations into
  spurious flow
  ([\#103](https://github.com/calcofi/calcofi4db/issues/103)).
- `gsw` and `stats` join Imports.

## calcofi4db 4.15.0

### The measurement faces: five registries, `measurements.json` 1.1, the climatology to the bottom

- `read_measurement_{chem,method,scale,why,face}()` read the five
  `metadata/measurement_*.csv` registries (typed, `na = ""` aware);
  `register_measurement_{chem,method,scale,why,face}()` append-or-update
  by natural key through the registry writer;
  [`validate_measurement_faces()`](https://calcofi.io/calcofi4db/reference/validate_measurement_faces.md)
  returns findings — a row without `source`, a vocabulary value outside
  the contract, a `measurement_why` key with zero or two `rank = 1`
  rows, a `measurement_face` key absent from `measurement_type`, a
  `nerc_l22` that is not an L22 concept URI.
- [`build_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/build_measurements_catalog.md)
  writes schema **1.1** (additive): per key an `anomaly` block — the
  yearly departure from the release `climatology` per depth band (mean
  per cruise, then per year, `qual_ok` only), a 1984–2021 trend per
  decade over years with ≥ 2 cruises, extremes, one shared `ymax`,
  `spark_band`, and `deeper[]` for bands with values but no baseline;
  the five registries carried per key through the new `registries =`
  argument (a metadata directory or a named list); `kind = computed`
  scale marks recomputed at build from their `how` (`gsw`, now in
  Suggests); `n_flagged` (`n_values − qual_ok_n`) on every series and
  key; `observed{}` computed inside the declared bounds **and** inside
  `qual_ok`, because a provider flag outranks a physical bound.
- [`build_climatology()`](https://calcofi.io/calcofi4db/reference/build_climatology.md)’s
  `depth_max_m` defaults to `NULL` — no depth ceiling; the ≥ n-cruise
  rule alone stops the table where the data thins (500 → 720 m on
  v2026.09.10, purely additive).

## calcofi4db 4.14.0

### Publishers rebuild only what changed, and say which portal is behind

- [`publish_object_signatures()`](https://calcofi.io/calcofi4db/reference/publish_object_signatures.md):
  per-dataset row signatures of a release’s objects, read off
  `catalog.json` — a `dataset_key` partition is its own `content_hash`
  (no read); a shared object is read once, grouped by `dataset_key`, and
  cached by `content_hash`.
- [`publish_table_signatures()`](https://calcofi.io/calcofi4db/reference/publish_table_signatures.md):
  the same over tables already in a connection, with `via` signing a
  vocabulary (`taxon`, `cruise`) only through the keys a dataset
  reaches.
- [`publish_data_parts()`](https://calcofi.io/calcofi4db/reference/publish_data_parts.md),
  [`publish_record_digest()`](https://calcofi.io/calcofi4db/reference/publish_record_digest.md)
  (drops `objects`, `since_version`, `distributions`, `registrations`,
  `status`),
  [`publish_code_parts()`](https://calcofi.io/calcofi4db/reference/publish_code_parts.md)
  (a `.qmd`’s code chunks only) and
  [`publish_fingerprint()`](https://calcofi.io/calcofi4db/reference/publish_fingerprint.md)
  compose one dataset’s input fingerprint;
  [`publish_decide()`](https://calcofi.io/calcofi4db/reference/publish_decide.md)
  says reuse or build, and why
  ([`changed_inputs()`](https://calcofi.io/calcofi4db/reference/changed_inputs.md)).
- [`publish_upload_status()`](https://calcofi.io/calcofi4db/reference/publish_upload_status.md):
  built `content_hash` vs the hash last deposited — `not built` \|
  `never uploaded` \| `current` \| `changed since {version}`, plus
  `needs_upload`.

## calcofi4db 4.13.0

- [`build_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/build_taxa_catalog.md):
  `n_present` (rows with `value > 0`) beside `n_obs` in `datasets[]`,
  `direct` and `rollup`; `taxa.schema.json` 1.1.

## calcofi4db 4.12.2

- [`promote_unreleased()`](https://calcofi.io/calcofi4db/reference/promote_unreleased.md)
  writes the version heading as `# vYYYY.MM.DD` — no `(date)` suffix,
  the version string already carries it.
  [`release_notes_sections()`](https://calcofi.io/calcofi4db/reference/release_notes_sections.md)
  still reads a date when a heading has one;
  [`render_release_notes()`](https://calcofi.io/calcofi4db/reference/render_release_notes.md)
  takes the date from the catalog otherwise. `RELEASES.md`’s existing
  headings were stripped the same way (v2026.02 keeps its day, which its
  version lacks).

## calcofi4db 4.12.1

- The release’s DataCurator contributors (`.zenodo.json`,
  `CITATION.cff`) are Ben Best, **Erin Satterthwaite** (ORCID
  0000-0003-0177-7770) and Betty Huang, in that order (Ben, 2026-09-11).

## calcofi4db 4.12.0

### The measurements catalog record (`measurements.json`)

- `build_measurements_catalog(con, record, measurement_type, variable, category)`
  — `taxa.json`’s twin for the environment half of the catalog (plan
  2026-09-10 “Measurements catalog — the environment’s Species”, §
  D2/D4, Appendix A). One entry per measurement **key** the release’s
  `obs_env` carries — the registry’s `variable` where one is set (the
  bottle’s `temperature` and the CTD’s `temperature_ave` are both
  `temperature`), else the `measurement_type` — with one `series[]` per
  `measurement_type` × dataset carrying that dataset’s own source and
  flag column, its values by year, calendar month, depth band and
  quality code, the observed quantiles, the declared bounds and the NERC
  P01/P06 ids. 79 keys over 84 series and 25,006,583 values on
  v2026.09.06. Six grouped queries, never one per key; deterministic (no
  wall clock, no network); ordered by the category registry, then by
  size.
- `related[]` names the other keys sharing a NERC P01 concept that are
  **kept apart on purpose**, with the reason — `underway_vs_cast`,
  `same_bottles`, `replicate_vs_mean`, `pre_qc_twin`, `sensor_vs_mean`
  (a raw sensor beside the mean of its pair, in the same dataset),
  `paired_sensors` (the two sensors of one instrument, neither of them
  the mean) and `same_casts` (two datasets sampling the same water on
  the same casts, with no sharper marker), tested in that order
  (\[[`measurement_related_reasons()`](https://calcofi.io/calcofi4db/reference/measurement_related_reasons.md)\]).
  All 76 of v2026.09.06’s directed P01-sharing pairs carry one. P01
  identity says two series name the same quantity, never that they may
  be pooled: the CTD files’ own bottle table is plausibly the same
  physical bottles as the bottle dataset, so merging them would double
  count.
- **`observed{}` is computed within the declared bounds**, and the
  values outside them are counted and bracketed in
  `out_of_bounds{n, min, max}` (`null` where the registry declares no
  bound). A measurement page then shows the range a reader would
  actually use while the breach stays visible — the bottle’s
  `temperature` reads 1.44–31.14 °C with `out_of_bounds`
  `{n: 2, min: 56.87, max: 99}` on v2026.09.06. The raw counts
  (`n_values`, `years{}`, `months[]`, `depth_bands{}`, `qual{}`,
  `qual_ok_n`) are untouched, so the release’s arithmetic gate still
  equals `obs_env`’s row count.
- [`measurement_series_flags()`](https://calcofi.io/calcofi4db/reference/measurement_series_flags.md)
  is the per-series vocabulary — `sensor_mean`, `replicate`,
  `reported_pre_qc`, `no_bound`, `sentinel_suspected`,
  `no_flag_at_grain`, `no_p01` — and
  [`measurement_flags()`](https://calcofi.io/calcofi4db/reference/measurement_flags.md)
  the one measurement-level flag, `no_label`: absent a
  `metadata/variable.csv` row the label falls back to the canonical
  series’ registry description and says so. The builder never invents a
  label. `sentinel_suspected` fires on `out_of_bounds$n > 0`, or — with
  no bound declared — only when an extreme is both past ±99 and more
  than 100× the series’ own 95th (or 5th) percentile in magnitude, so a
  legitimately large reading passes while the bottle’s
  `r_oxygen_umol_kg` at −8,740 (5th: ~0) does not.
- `full_resolution_only[]` lists only a registry row whose
  `_source_table` is one of `supplemental_tables`: a row that never
  reaches `obs_env` from anywhere else is simply not released, not “full
  resolution only”. `counts$full_rows` is `obs_env_rows` plus the
  supplementals, counted on the connection where it carries them and
  otherwise taken from the new `supplemental_rows` argument (read from a
  promoted release’s `catalog.json`, never typed).
- [`write_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/write_measurements_catalog.md),
  [`validate_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/validate_measurements_catalog.md)
  (against the new `inst/schema/measurements.schema.json`,
  `schema_version` 1.0),
  [`check_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/check_measurements_catalog.md)
  /
  [`assert_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/assert_measurements_catalog.md)
  /
  [`measurements_catalog_checks()`](https://calcofi.io/calcofi4db/reference/measurements_catalog_checks.md)
  — twelve checks, all `error`: the sum of `series[].n_values` over
  every key must be `obs_env`’s row count (a series counted twice is
  what that catches), every `years{}` must sum to at most its series,
  every `measurement_type` must be registered, every `dataset_key` in
  the release record.
- [`build_coverage()`](https://calcofi.io/calcofi4db/reference/build_coverage.md)
  gains a `variable` argument and puts the key’s `label` onto
  `variables[]` when `metadata/variable.csv` supplies one (the Explorer
  hard-codes five labels in `variables.ts` and says they belong in the
  registry; this is the hook). No row means `NA`, never a derived label.
  `variables[]` also gains the registry’s `valid_min` / `valid_max`, so
  the Explorer can clip a ramp or an axis at first paint; `NULL` where
  nothing is declared, never the observed range.
- `RELEASE_REQUIRED_OBJECTS` gains `measurements.json`, so a release
  cannot be promoted without it.

### A label per crosswalk key: `read_variable()` / `register_variables()` / `check_variable_registry()`

- `measurement_type.variable` (D3, “Measurements catalog” plan
  2026-09-10) says which raw series measure the same thing across
  datasets, but had nowhere to hold a *label* for the key itself — only
  `description` on each member row. New registry `metadata/variable.csv`
  (`variable, label, description, units, nerc_p01, category, is_unified`)
  and three functions in `R/registry.R`, mirroring
  [`read_measurement_type()`](https://calcofi.io/calcofi4db/reference/read_measurement_type.md)
  /
  [`register_measurement_types()`](https://calcofi.io/calcofi4db/reference/register_measurement_types.md)
  /
  [`declare_measurement_fields()`](https://calcofi.io/calcofi4db/reference/declare_measurement_fields.md):
  - `read_variable(path)` — strict read (`na = ""`,
    [`check_registry_na_strings()`](https://calcofi.io/calcofi4db/reference/check_registry_na_strings.md)),
    skipping the file’s own leading `#` header-comment line.
  - `register_variables(new_vars, path, measurement_type_path = NULL)` —
    append-only, refuses a duplicate `variable` key, and refuses a row
    whose `nerc_p01` is set but disagrees with a member series’ own
    `nerc_p01` in `measurement_type.csv`. Does **not** refuse a key
    whose member series disagree with *each other* (the real
    `sigma_theta` case: the bottle’s own computation carries NERC P01
    `SIGTEQ01`, the CTD’s `SIGTPR01` — two different concepts) — the
    correct way to record that is an empty `nerc_p01` on the row,
    exactly as an id is left empty anywhere else in these registries on
    anything short of an exact match; a non-empty value for such a key
    is refused rather than silently picking a side. Bootstraps the file
    (header comment + column header, no data rows) on first use so there
    is always something to append to.
  - `check_variable_registry(variable_csv, measurement_type_csv)` —
    every non-`NA` `measurement_type.variable` value has exactly one
    `variable.csv` row, every row has \>= 1 member series, a row’s
    `nerc_p01` (when set) agrees with every member’s own value, and a
    key’s members carry the same units or a known-equivalent spelling
    (`PSS-78` / `PSU`).
  - Bug found while validating this against v2026.09.06: a `left_join()`
    re-selecting a column (`is_canonical`) that a prior step had already
    carried through silently produced `is_canonical.x` / `.y` instead of
    erroring, so a canonical-only check read as `NA` and every confirmed
    pair came back “apart”. Fixed by not re-joining a column already
    present; worth knowing about generally — a duplicate-name
    `left_join()` fails silently in dplyr, not loudly.

## calcofi4db 4.11.1

### A memory ceiling for the engine, from the environment

- [`get_duckdb_con()`](https://calcofi.io/calcofi4db/reference/get_duckdb_con.md)
  reads `CALCOFI_DUCKDB_MEMORY_LIMIT` and `CALCOFI_DUCKDB_THREADS` into
  the connection’s `memory_limit` / `threads` (an explicit `config`
  entry still wins). DuckDB’s default limit is 80 % of physical RAM; on
  2026-09-10 the CTD ingest’s `obs_ctd_full` sort spent 1.5 h at 7 % CPU
  with 18 GB of spill files while the OS swap (34 GB) was full — the
  buffer pool itself was being paged. A ceiling below free RAM lets
  DuckDB run its own external sort at disk speed. \# calcofi4db 4.11.0

### One value from a CTD’s two sensors, by the provider’s flags

- `combine_sensor_pair(v1, v2, q1, q2)` and its SQL twin
  [`combine_sensor_pair_sql()`](https://calcofi.io/calcofi4db/reference/combine_sensor_pair.md):
  the mean of the two corrected sensors; a sensor flagged 8
  (questionable) or 9 (bad) is dropped and the other stands alone; a 1 /
  2 flag (use primary / secondary) selects that sensor when both flags
  agree and falls back to the mean when they disagree; `NULL` when
  neither survives. Flags are read as the source writes them (`"8"`,
  `"8.0"`, `8`, blank). Rasmus Swalethorp’s rule for the transect
  plotter (2026-09-09): the files’ own `*_ave_*` columns were computed
  inside the processing software, so a consumer could not say how a
  flagged sensor had been treated — “theoretically already done within
  decodr, but this is a safer option”. One implementation, tested branch
  by branch, for ctd-transects, the Explorer and any notebook; the
  per-sensor corrected series it needs are canonical in the release from
  the cut after v2026.09.06 (`libs/build_ctd_measurement_registry.R` in
  CalCOFI/workflows).

## calcofi4db 4.10.0

### Sections and the climatology key on the station, not the grid cell

- [`build_climatology()`](https://calcofi.io/calcofi4db/reference/build_climatology.md)
  grains on **`sample.site_key`** (joined through `sample_key`; `obs`
  carries no `site_key`) instead of `grid_key`, keeping `grid_key` on
  the row as the station’s modal cell (`mode(grid_key)`: 709 of 9,705
  stations straddle a cell edge across their occupations). Measured on
  v2026.09.06: the inshore cells of the core lines each hold 2–4
  stations occupied every cruise since 2004 (`st30-ln90` = 90.30 · 90.28
  · 90.27.7 · 88.5/30.1, 3.67 CTD occupations per cruise; `st35-ln86.7`
  3.22; `st40-ln83.3` 2.88; `st25-ln93.3` 2.69), so the cell-grained
  baseline blended stations 15–30 km apart where the gradient is
  steepest, ctd-transects drew whichever the ship reached first (1,595
  of 9,637 occupations, 16.6 %, never drew; 26 % on line 90 since 2004)
  and the Explorer averaged them. New argument `sample_tbl = "sample"`;
  column order is now
  `dataset_key, site_key, grid_key, month, depth_bin, measurement_type, …`;
  the primary key in
  [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  follows (`dataset_key, site_key, month, depth_bin, measurement_type`).
  **Consumers:** ctd-transects, the Explorer’s `section_clim.sql` and
  [`calcofi4r::cc_climatology()`](https://calcofi.io/calcofi4r/reference/cc_climatology.html)
  join on `site_key`; a cell-level consumer aggregates the rows by
  `grid_key` weighted by `clim_n`.
- [`site_key_sql()`](https://calcofi.io/calcofi4db/reference/site_key_sql.md)
  /
  [`normalize_site_key()`](https://calcofi.io/calcofi4db/reference/normalize_site_key.md):
  one canonical spelling of the station,
  `printf('%05.1f %05.1f', line, station)` — the first two signed
  decimals in the string, whatever the padding or separator; a negative
  station keeps its sign.
  [`append_sample()`](https://calcofi.io/calcofi4db/reference/append_sample.md)
  applies it to every ingest’s sample arm (and reports how many rows
  changed): v2026.09.06 shipped 28 CTD casts carrying the source’s own
  `Sta_ID` forms (`93.3 26.4`, `0093. 060.0`, `090.0 27.76`,
  `88.50 030.1`) beside the canonical form.
  [`check_site_key_format()`](https://calcofi.io/calcofi4db/reference/check_site_key_format.md)
  is the release gate (NULL allowed; any non-canonical value stops the
  release and names the dataset).

## calcofi4db 4.9.0

### Every observed taxon has a record: `taxa.json`, the species catalog

- `build_taxa_catalog(con, record)` writes the release’s species catalog
  — one entry per row of the `taxon` table **with an observation at or
  below it**, the observed taxa plus their ancestors (2,410 of 2,614
  rows on v2026.09.06; the 204 vocabulary-only rows get no entry and are
  listed under the dataset that declares them, in
  `datasets[].vocabulary_only[]`). Each entry carries its lineage, ids
  and groups, the `direct{}` counts of observations keyed to the taxon
  itself and the `rollup{}` counts over it and every descendant, and one
  block per dataset that observed it — years, life stages and
  `sources[]`, the `dataset_taxon` rows that resolve to it: what that
  dataset calls the taxon. `slug` is the `taxon_key` with its `:`
  written `-` (`worms:217452` → `worms-217452`), the directory of the
  page at calcofi.io/species/.
- [`taxa_source_flags()`](https://calcofi.io/calcofi4db/reference/taxa_source_flags.md)
  is the vocabulary of the pill beside a dataset’s own name: `synonym`
  (not the accepted name), `sp_to_genus` (a `… sp.` / `… spp.` /
  `… sp A` name that resolved to a Genus — less precise, not wrong, and
  it replaces `synonym`), `rekeyed`, `id_conflict` and `no_name` (the
  dataset carries only a code). Measured over v2026.09.06’s 1,917
  `dataset_taxon` rows: 1,704 use the accepted name, 120 `no_name`, 93 a
  different name.
- **Which authority moved decides the id flag.** A taxon is keyed by
  exactly one authority, and only a disagreement *there* is a re-key:
  `rekeyed` compares `itis_id` for an `itis:` key and `worms_id` for a
  `worms:` key, and a dataset-local class — keyed by no authority — can
  never be re-keyed. A disagreement on the **other** authority’s id is
  the new `id_conflict`: the source’s own hint against the
  cross-reference the key authority publishes. Measured on v2026.09.06
  the 54 rows that a single combined rule reported are two different
  facts — **27 `rekeyed`, all Farallon** (`taxon.notes`: “itis:174550
  deprecated in ITIS -\> itis:1255048”), and **27 `id_conflict`, all
  ichthyoplankton**, `worms:`-keyed taxa whose source ITIS hint differs
  from the `itis_id` WoRMS publishes as its external link
  (`taxon.notes`: “2026-08-05: itis_id 622362 via WoRMS external link”).
  Nothing was re-keyed in those 27, and a species page saying so would
  have been wrong. `gbif_id` rides along in `sources[].ids` but is never
  flagged: it keys nothing (one ichthyo row disagrees on it alone).
- [`write_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/write_taxa_catalog.md)
  writes `taxa.json` (minified, ~2.4 MB);
  [`validate_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/validate_taxa_catalog.md)
  checks it against the new `inst/schema/taxa.schema.json` (draft-07,
  `schema_version` 1.0) as
  [`validate_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/validate_dataset_catalog.md)
  does; `check_taxa_catalog(record, con, dataset_record)` re-measures
  the record against the release it came from — the counts against
  `obs_bio`, every `parent_taxon_key` resolving inside `taxa[]`, the
  roots’ `rollup$n_obs` summing to the keyed `obs_bio` row count, unique
  slugs, every dataset in `datasets.json`, every flag in the enum — and
  [`assert_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/assert_taxa_catalog.md)
  stops the release on a failure.
  [`taxa_catalog_checks()`](https://calcofi.io/calcofi4db/reference/taxa_catalog_checks.md)
  names them.
- **`taxa.json` joins `RELEASE_REQUIRED_OBJECTS`**, so
  [`check_release_complete()`](https://calcofi.io/calcofi4db/reference/check_release_complete.md)
  and
  [`promote_release()`](https://calcofi.io/calcofi4db/reference/promote_release.md)
  refuse a release that does not carry it — the same rule
  `datasets.json` has had since 4.1.0. A release cut by an older
  `release_database.qmd` will now fail promotion until its step 3b′
  writes the record.

## calcofi4db 4.8.0

### Reference layers ride the boundary registry

- [`build_spatial_layers()`](https://calcofi.io/calcofi4db/reference/build_spatial_layers.md)
  accepts registry rows with `role = reference` (plan 2026-09-09 D52:
  the OpenStreetMap land mask, the GEBCO gazetteer’s undersea feature
  names, Esri’s raster reference) and the optional columns `role`,
  `source_type` (`pmtiles` \| `raster`) and `source_url`, which ride
  through to every layer of `spatial_layers.json`; `geom_type` may be
  `label` or `raster`. A reference row is not a region: its `n_features`
  / `bbox` come from the new `reference_json` argument
  (`data/parquet/spatial/reference_layers.json`, written by
  `ingest_spatial.qmd`), it has no names and no memberships, and its
  absence from the release’s `spatial` table no longer warns. A row
  without the columns is a `boundary` / `pmtiles` layer as before.

### `obs_bio` / `obs_env` carry `site_key`

- [`build_obs_slim()`](https://calcofi.io/calcofi4db/reference/build_obs_slim.md):
  `obs_bio` / `obs_env` carry **`site_key`** (after `grid_key`, from
  `sample`), so a browser consumer (the Explorer’s Sections lens) can
  key on the station without loading `sample`. The `obs` catalog view
  keeps its 18 columns;
  [`check_obs_pair_parity()`](https://calcofi.io/calcofi4db/reference/check_obs_pair_parity.md)
  is unaffected.

## calcofi4db 4.7.0

### Every released key is declared, and every declared key is measured

- [`check_release_relationships()`](https://calcofi.io/calcofi4db/reference/check_release_relationships.md)
  walks the merged `relationships.json` on the assembled release — each
  primary key unique and non-NULL, each non-NULL foreign key resolving
  in its referenced column — and writes the `integrity.json` sidecar
  beside `catalog.json` (`primary_keys[]` with
  `n_rows`/`n_distinct`/`n_dup`/`n_null`, `foreign_keys[]` with
  `n_rows`/`n_null`/`n_orphan`, a per-key `status` of
  `ok`/`fail`/`skipped`, and `ok` overall). A duplicate or NULL key or
  any orphan stops the release; a NULL foreign key is a nullable edge,
  not an orphan; a key whose table is not released is `skipped`, never
  dropped. Until now only the core primary keys
  ([`check_core_pk_unique()`](https://calcofi.io/calcofi4db/reference/check_core_pk_unique.md))
  and the `cruise_key` edges were gated — the other ~50 declared edges
  were true by construction and shown in the ERD as if checked.
- [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  declares a primary key for the twelve release-built tables that had
  none (`obs_bio`, `obs_env`, `obs_ctd_full`, `obs_mets_full` on
  `obs_id`; `sample_root` on `root_id`; `sample_spatial` on
  `(root_sample_key, spatial_key)`; `spatial`; `spatial_attribute` on
  `(spatial_key, fld)`; `climatology` on its five-column grain;
  `dataset`; `lookup`; `taxon_group` on `(taxon_group_key, taxon_key)`),
  each measured unique on v2026.09.06.
  [`check_core_pk_unique()`](https://calcofi.io/calcofi4db/reference/check_core_pk_unique.md)
  already counted a composite key as a tuple.
- [`validate_for_release()`](https://calcofi.io/calcofi4db/reference/validate_for_release.md)’s
  `completeness` check no longer defaults to the pre-consolidation table
  names (`cruise, site, tow, net, larva, species`), which made it a
  silent no-op; it checks only what `config$expected_tables` names.

## calcofi4db 4.6.4

- [`gcs_object_md5()`](https://calcofi.io/calcofi4db/reference/gcs_object_md5.md)
  quotes its `--format=value(md5Hash)` argument: unquoted, the shell
  choked on the parentheses, the MD5 read as unknown and
  `put_gcs_file(skip_unchanged = TRUE)` uploaded every object anyway.

## calcofi4db 4.6.3

### The record states each dataset’s archive-of-record policy

- `status.publish_policy` (schema 1.1, additive): the one sentence
  `metadata/dataset_status.csv` now carries per dataset — which portal
  holds the citable copy and why the other registrations are planned or
  do not apply — so a dataset page can state the policy above its portal
  table instead of leaving a reader to infer it from an `n/a`.

## calcofi4db 4.6.2

### A Darwin Core Archive is a function of its rows

- [`dwc_archive()`](https://calcofi.io/calcofi4db/reference/dwc_archive.md)
  stamps every member with the release date the version names (else a
  fixed epoch) before zipping, so two builds of identical rows give a
  byte-identical zip — a zip entry carries its file’s mtime, and the old
  archive changed bytes on every build while `content_hash` said nothing
  had. The manifest’s `generated_utc` is kept when `content_hash` is
  unchanged, so a manifest changes only when its content does.

## calcofi4db 4.6.1

### An upload is a hash comparison first

- [`put_gcs_file()`](https://calcofi.io/calcofi4db/reference/put_gcs_file.md)
  gains `skip_unchanged = TRUE`: the object’s MD5
  ([`gcs_object_md5()`](https://calcofi.io/calcofi4db/reference/gcs_object_md5.md),
  one metadata read) is compared with the local file’s
  ([`local_md5_base64()`](https://calcofi.io/calcofi4db/reference/gcs_object_md5.md))
  and an identical object is not re-uploaded. A publisher re-run over a
  frozen release now costs a comparison, not a multi-GB transfer;
  `skip_unchanged = FALSE` restores the old always-upload.

## calcofi4db 4.6.0

### The record carries the STAC collection, and CalCOFI’s ERDDAP has one id

- [`dataset_distributions()`](https://calcofi.io/calcofi4db/reference/dataset_distributions.md)
  gains `stac_base` and every public dataset’s `distributions[]` now
  opens with a `format: stac` row —
  `{stac_base}/collections/{dataset_key}/collection.json`, the
  collection
  [`build_stac()`](https://calcofi.io/calcofi4db/reference/build_stac.md)
  writes at the release’s STAC root.
  [`build_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/build_dataset_catalog.md)
  derives `stac_base` from `release_prefix` exactly as
  `release_database.qmd` does (`stac-staging/` for a staging prefix), so
  the site’s `stac_collection_url` fallback can go. Holdings get no row:
  they have no collection.
- **`erddap-calcofi` is gone; the id is `erddap`.**
  [`distribution_portals()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md),
  [`classify_portal()`](https://calcofi.io/calcofi4db/reference/classify_portal.md)
  and `metadata/distribution.csv` now name CalCOFI’s own ERDDAP the way
  `portal.csv` and the `registrations[]` always did, so `portals[]` no
  longer ships the same portal twice and
  [`observe_distributions()`](https://calcofi.io/calcofi4db/reference/observe_distributions.md)
  needs no alias.
  [`read_distribution_registry()`](https://calcofi.io/calcofi4db/reference/read_distribution_registry.md)
  rejects the old value (a controlled vocabulary, not an alias). The
  legacy-id rule (`legacy: true` + `live`) keys on the new id.

## calcofi4db 4.5.0

### Dataset catalog schema 1.1: the facts a dataset page wanted that only the pipeline knows (UI plan 2026-09-05, § D-9, Decision 11)

The dataset pages on calcofi.io rendered five things from hand-typed
maps in their own generator, each marked `# until the record carries …`.
A fact with two homes drifts, so they move here — every one read from a
registry the team already edits, and every one additive, so a 1.0
consumer keeps resolving.

- **`category.description`** — the one line a category tile shows under
  its name. It was already a column of `metadata/category.csv` and
  simply not carried.
- **`distributions[].grain_description`** — what an ERDDAP grain
  *means*, from the new
  **[`erddap_grain_description()`](https://calcofi.io/calcofi4db/reference/erddap_grain_description.md)**.
  A page that says `length/stage frequency` and nothing else asks the
  reader to guess;
  [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  now **blocks** a release whose builder emitted a grain nobody has
  described.
- **`objects[].table_description`** and
  `distributions[].table_description` — the first sentence of what
  `metadata.json` already says the table *is*, so a parquet row names
  more than a table and a size. The first sentence is one that ends in a
  full stop followed by a capital or a backtick: cutting at every full
  stop turned “built from spp.duckdb via recursive CTEs” into “built
  from spp.”.
- **`registrations[].id` and `.title`** — the identifier a portal knows
  the dataset by (`edi.109.4`, `gov.noaa.nodc:0301029`, an OBIS uuid)
  and what it calls it. Curated in `metadata/distribution.csv` where a
  row exists, else read off the URL by the new
  **[`derive_registration_id()`](https://calcofi.io/calcofi4db/reference/derive_registration_id.md)**
  — deliberately the same rule as the site’s `_plugins/derive_id.rb`,
  pinned to the same nine URLs on both sides so the record and the page
  can never disagree about what OBIS calls a dataset. A URL that names
  no identifier derives none: a guess is worse than nothing.
- **`portals[]`** at the top of the record — every portal it can
  mention, with `name`, `kind`, `url` and the first sentence of
  `portal.csv`’s notes, so a page that says “EDI” can also say what EDI
  is. CalCOFI’s own ERDDAP appears under **both** ids it has in the
  record (`erddap` from `portal.csv` and the registrations,
  `erddap-calcofi` from
  [`distribution_portals()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md)),
  because a consumer looking either one up must find it; collapsing the
  two is a registry change with its own consumers and is not done here.

### Coverage measures two more things (`build_coverage()`)

- **`coverage.months`** — observations by calendar month, twelve counts.
  CalCOFI is a quarterly survey, so *which* quarters a dataset covers is
  coverage, and it is the one thing a years sparkline cannot show.
- **`coverage.bbox_robust`** — the 2.5–97.5 percentile of a dataset’s
  own sampling positions, with `n_positions`. **Not a correction**: a
  second, measured number beside the asserted `bbox`, so the two can be
  compared.
  [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  gains **`bbox_implausible`** (warn) when they differ by more than 5°
  on any side — which the ichthyoplankton will trip, and is meant to:
  its record bbox reads 0–54° N × 180–77° W from bad upstream
  coordinates while its sampling sits in the California Current. The
  bbox is the provider’s to fix; the record ships both numbers so a
  consumer can choose.

### Also

- [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  gains **`registration_without_id`** (warn): a registration a page
  *lists* as published but cannot name is a row a reader cannot act on.
- The schema is `1.1` and validates the new fields;
  `datasets.schema.json`’s `schema_version` is `const: "1.1"`, so a 1.0
  record is not silently accepted.
- Tests: one synthetic fixture per rule — the fifteen URL shapes in the
  record for the identifier parser, the four grains, a coverage sidecar
  carrying `months` and `bbox_robust`, the three new findings red and
  green, and the two pinned record snapshots updated. `devtools::test()`
  2,643 pass / 0 fail.

**Consumers:** nothing is removed or renamed, so a reader on 1.0 is
unaffected. The site deletes its five marked fallbacks when a release
carrying 1.1 renders.

## calcofi4db 4.4.0

### One Darwin Core Archive per biological dataset, from the core (plan 2026-09-05, § D-8, Decisions 10/13/21, WS-E2)

- **`R/dwc.R`** replaces the hand-built, ichthyo-only exporter with a
  generic one over the core, so every biological dataset has an OBIS
  route instead of one:
  **[`dwc_event()`](https://calcofi.io/calcofi4db/reference/dwc_event.md)**
  (Event core from `sample`’s adjacency list — `eventID` = `sample_key`,
  `parentEventID` = `parent_sample_key` with the row’s `cruise` as the
  root event, `eventDate`, coordinates,
  `minimum`/`maximumDepthInMeters`, `locationID` = `site_key`,
  `samplingProtocol` from `gear.csv`, `sampleSizeValue`/`Unit` from the
  `volume_sampled` effort denominator),
  **[`dwc_occurrence()`](https://calcofi.io/calcofi4db/reference/dwc_occurrence.md)**
  (from `obs_bio` + `taxon`: the WoRMS LSID as `scientificNameID`,
  `lifeStage` from `life_stage.csv`, the D8 density as
  `organismQuantity` with the raw tally beside it in `individualCount`),
  **[`dwc_emof()`](https://calcofi.io/calcofi4db/reference/dwc_emof.md)**
  (three grains: `sample_measurement` on the event, `obs_attribute` on
  the occurrence, `obs_env` rows on the dataset’s own events),
  **[`dwc_meta_xml()`](https://calcofi.io/calcofi4db/reference/dwc_meta_xml.md)**,
  **[`dwc_check()`](https://calcofi.io/calcofi4db/reference/dwc_check.md)
  /
  [`assert_dwc()`](https://calcofi.io/calcofi4db/reference/assert_dwc.md)**
  and
  **[`dwc_archive()`](https://calcofi.io/calcofi4db/reference/dwc_archive.md)**.
- **A controlled-vocabulary id is filled only on an exact registry
  match.** `measurementTypeID` / `measurementUnitID` come from
  `measurement_type.csv`’s `nerc_p01` / `units_nerc_p06`,
  `samplingProtocol` from `gear.csv`, `lifeStage` from `life_stage.csv`;
  an empty cell ships empty. The ichthyo notebook wrote
  `measurementTypeID = NA` for every row because there was nowhere for
  an id to live — the same archive now carries a P01 concept on 241,871
  of its 613,576 eMoF rows and a P06 unit on all of them.
- **`occurrenceStatus` is emitted honestly.**
  [`dwc_absence_rule()`](https://calcofi.io/calcofi4db/reference/dwc_absence_rule.md)
  measures which rule a dataset falls under: `zeros_recorded` (it has
  zero-valued `obs_bio` rows — cufes, phytoplankton, zoodb, zooscan,
  phyllosoma, dungeness-crab) keeps those as `absent`; `positive_only`
  (ichthyo, euphausiids, bird-mammal, mesopelagic-fish) has no zero rows
  at all, so an absence can only be **derived**, from `sample_root`
  minus the positives, and only where the protocol sorts every sample
  for the whole vocabulary. That is a claim about a protocol, not about
  the data, so `dwc_occurrence(absences = "sample_root")` is never the
  default and `max_absences` refuses to turn a 963-taxon survey into 70
  M assertions nobody made. A derived absence sits on the **root**
  event: the release knows the root was sampled, not which of its nets a
  missing taxon was looked for in.
- **`occurrenceID` is stable across releases.** It is an md5 of the
  natural grain (`sample_key`, `taxon_key`, `life_stage`,
  `measurement_type`, `depth_bin`, plus an ordinal for the handful of
  duplicated grains) — never `obs_id`, which is assigned at freeze time
  and would re-key every occurrence at OBIS each release.
- **[`dwc_meta_xml()`](https://calcofi.io/calcofi4db/reference/dwc_meta_xml.md)
  errors on a column with no Darwin Core term** (the old notebook only
  [`message()`](https://rdrr.io/r/base/message.html)d), so a renamed
  column cannot ship as a field the IPT silently ignores.
- **[`dwc_check()`](https://calcofi.io/calcofi4db/reference/dwc_check.md)**
  runs
  [`obistools::check_eventids()`](https://rdrr.io/pkg/obistools/man/check_eventids.html)
  / `check_extension_eventids()` / `check_fields()` /
  `check_eventdate()` plus the referential and vocabulary checks the
  release can make itself, and
  [`assert_dwc()`](https://calcofi.io/calcofi4db/reference/assert_dwc.md)
  stops the build on an `error` finding so a broken archive is never
  written. `check_fields()` is run on the **flattened** occurrence — the
  occurrence with the date and coordinates it inherits up the event
  chain — because run on either table alone it reports gaps the archive
  does not have. `check_eventdate()` parses only non-empty dates: a
  parent event that leaves its time to its tows is a hierarchy, not a
  malformed value.
- **[`dwc_archive()`](https://calcofi.io/calcofi4db/reference/dwc_archive.md)**
  writes the five files, zips them flat and writes a manifest
  (`content_hash` — deterministic over the CSV bytes — `version`,
  `counts`, `ipt_resource`, `obis_dataset_id`, `uploaded_utc`).
  `uploaded_utc` survives only while the bytes do, so
  [`dwc_manifest_status()`](https://calcofi.io/calcofi4db/reference/dwc_manifest_status.md)
  says `built, not uploaded` / `published (vX)` /
  `stale — data changed in vY` and a dataset page can say when an upload
  is due. Nothing here talks to a portal: the IPT upload stays a
  deliberate manual act (Decision 10).
- **[`dwc_datasets()`](https://calcofi.io/calcofi4db/reference/dwc_datasets.md)**
  measures Decision 21 rather than listing it — a dataset is a candidate
  when it has `obs_bio` rows and at least one observed taxon carries a
  WoRMS id, so `cce-lter_picoplankton-bacteria` and
  `sio_pic-zooplankton` fall out by construction.
- **[`read_life_stage_registry()`](https://calcofi.io/calcofi4db/reference/read_life_stage_registry.md)**
  joins
  [`read_gear_registry()`](https://calcofi.io/calcofi4db/reference/read_gear_registry.md)
  and
  [`read_measurement_type()`](https://calcofi.io/calcofi4db/reference/read_measurement_type.md);
  **[`dwc_registries()`](https://calcofi.io/calcofi4db/reference/dwc_registries.md)**
  reads all three from `metadata/`.

## calcofi4db 4.3.0

### The catalog’s machine surfaces: a static STAC, the weekly observation, the generated sitemap (plan 2026-09-05, WS-M1)

- **`build_stac(record, catalog, spatial_layers, dir, …)`** writes a
  static **STAC 1.0.0** catalog of a release from `datasets.json` alone
  — no service is asked anything: a root `catalog.json`, one
  `collections/{dataset_key}/collection.json` per **public** dataset
  (extent from the observed bbox and year span, `license`,
  `providers[]`, `keywords`, `table:tables` and `sci:doi` /
  `sci:citation`), one Item per release at
  `collections/{key}/items/{version}.json` whose assets are the
  dataset’s parquet objects (`application/x-parquet`, `roles: [data]`,
  with `table:columns` from `metadata.json`, `file:size` and a sha256
  `file:checksum`), its CF netCDF, the ERDDAP pages and the ISO 19115
  record; and one `collections/layer_{key}/collection.json` per spatial
  layer with its PMTiles asset. A `superseded` or `retired` distribution
  is never published as an asset, and an `internal` dataset gets no
  collection.
  [`stac_collection()`](https://calcofi.io/calcofi4db/reference/stac_collection.md)
  and
  [`stac_item()`](https://calcofi.io/calcofi4db/reference/stac_item.md)
  build one document each.
- **[`check_stac()`](https://calcofi.io/calcofi4db/reference/check_stac.md)
  /
  [`assert_stac()`](https://calcofi.io/calcofi4db/reference/assert_stac.md)**
  validate what was written: `stac-validator` (pip) over every document
  when it is on `PATH`, plus a structural half that always runs (each
  document parses, carries `type`/`stac_version`/`id`, a Collection has
  `license` and `extent`, an Item has `properties.datetime` and assets
  with an `href` and a `type`, and every `child`/`item` link resolves to
  a document that was written). Two rules were measured against the
  validator rather than assumed: **an extension is declared only when
  the document uses it** (the scientific schema requires one of
  `sci:doi`/`sci:citation`, so declaring it on a dataset with neither is
  invalid — 5 of 16 at v2026.09.05), and **a `summaries` value is an
  array**, never a scalar.
- **`observe_distributions(registry, portals, fetch)`** asks each portal
  what it says now, one observer per `portal.csv` `observe_method`:
  `edi-pasta` (the newest revision through EDI’s cite service — PASTA’s
  `/package/eml/{scope}/{id}` answers 403 anonymously), `doi`,
  `obis-api` (the dataset’s `updated`, by id: OBIS’s text search never
  matches CalCOFI), `ncbi-esummary`, `zenodo-api`, `erddap-das`
  (`date_modified` / `time_coverage_end`; a 404 means the id is gone),
  `caloos` / `http`. **Nothing is ever deleted from the registry** —
  `retired` is an observed status beside the curated one — and **an
  unanswered request is `unreachable`, never `retired`**, because EDI’s
  portal rate-limits and NOAA’s ERDDAPs 503 under load.
  [`distribution_targets()`](https://calcofi.io/calcofi4db/reference/distribution_targets.md)
  adds the holdings’ source links and DOIs (plan § D-11),
  [`distribution_changes()`](https://calcofi.io/calcofi4db/reference/distribution_changes.md)
  reports what moved since the last run, and
  [`write_distribution_observed()`](https://calcofi.io/calcofi4db/reference/write_distribution_observed.md)
  /
  [`read_distribution_observed()`](https://calcofi.io/calcofi4db/reference/read_distribution_observed.md)
  are `metadata/distribution_observed.json`.
- **`build_datasets_sitemap(record, observed, edited)`** regenerates
  `datasets/sitemap.xml` from the record instead of a hand-maintained
  Google Sheet (plan § D-10): the calcofi.io dataset pages first (public
  datasets, then public holdings; `lastmod` = the later of the release
  date and the sidecar’s edit), then every `current` / `external` record
  at another portal, with a `superseded` or `retired` one excluded —
  kept in the registry, kept out of the sitemap.
  [`write_sitemap_xml()`](https://calcofi.io/calcofi4db/reference/write_sitemap_xml.md),
  [`check_sitemap()`](https://calcofi.io/calcofi4db/reference/check_sitemap.md)
  /
  [`assert_sitemap()`](https://calcofi.io/calcofi4db/reference/assert_sitemap.md)
  (https, uniqueness, `lastmod` shape, the pages leading, and every URL
  answering behind `CALCOFI_SKIP_LINK_CHECK`). Two rules a real run
  taught: a **file** is not a page — the ERDDAP ISO 19115 XML, a netCDF
  and a parquet object are excluded — and `kind` alone does not say
  whose page a row is, since a calcofi.org record is `kind = page` too,
  so the `calcofi.io` portal is what identifies ours.
  `assert_sitemap(allow_dead =)` forgives exactly the named URLs: the 33
  calcofi.io dataset pages 404 until the landing repo generates them,
  and a dead **external** record still fails.

## calcofi4db 4.2.0

### One EML 2.2 document per dataset: `build_eml()` and a release gate (plan 2026-09-05 § D-8, Decision 13, WS-E1)

- **`build_eml(record, sidecar, meta, coverage, release, gear)`** turns
  one `datasets.json` record into an EML 2.2 document —
  `eml/{dataset_key}.xml` in every release, so the DwC-A’s `eml.xml`,
  the EDI package, ERDDAP’s globals and the dataset page’s JSON-LD all
  derive from one document instead of being typed four times.
  `publish_ichthyo_to-obis.qmd` built the same shape from strings
  hand-typed inside the notebook — the one place a provider cannot edit
  and the record cannot see. The mapping: `title`/`shortName` \<-
  `dataset_name`/`dataset_name_short`; `abstract` \<- `description_md`;
  `creator` \<- `creators[]`, else `pi_names` with the provider
  organization, else the provider organization alone; `pubDate` \<- the
  release date; `keywordSet` \<- the GCMD terms under their thesaurus
  plus the category and the observed variables; `intellectualRights` +
  `licensed` \<- `license`/`license_name`/`license_url`
  (`metadata/license.csv`); `coverage` \<- the measured bbox, the
  observed year span and `coverage.json`’s `taxa[]` (WoRMS/ITIS
  `taxonId`); `methods` \<- the sidecar’s `methods_md` /
  `quality_control_md` / `study_extent` / `sampling_description` with
  `metadata/gear.csv`’s `dwc_samplingProtocol` sentences for the
  dataset’s `tow_type`s; `project/funding` \<- `funding`, else
  `acknowledgement`; `dataTable[]` \<- the record’s tables with an
  `attributeList` from `metadata.json`’s `columns{}` (label, definition,
  unit, storage type) and a `physical` block from the content-addressed
  object (bytes, SHA-256, URL); `alternateIdentifier` \<- the DOI and
  the dataset page; `additionalMetadata` \<- the release and dataset
  citations.
  [`build_eml_catalog()`](https://calcofi.io/calcofi4db/reference/build_eml_catalog.md)
  does every dataset;
  [`write_eml_files()`](https://calcofi.io/calcofi4db/reference/write_eml_files.md)
  writes them.
- **Nothing is invented.** An absent optional field is omitted; a
  missing *required* field is a finding. Two fallbacks are derivations
  from a registry, not values typed here, and each is reported at `warn`
  so it stays visible: an `organizationName`-only creator from
  `provider.csv`, and
  [`eml_contact_address()`](https://calcofi.io/calcofi4db/reference/eml_contact_address.md)
  — `data@calcofi.io`, the CalCOFI role address (Decision 23) — as the
  contact of last resort. A unit becomes an EML `standardUnit` only on
  an exact match; everything else travels as a `customUnit` carrying the
  release’s own string.
- **[`check_eml()`](https://calcofi.io/calcofi4db/reference/check_eml.md)
  /
  [`check_eml_catalog()`](https://calcofi.io/calcofi4db/reference/check_eml_catalog.md)
  /
  [`assert_eml()`](https://calcofi.io/calcofi4db/reference/assert_eml.md)**
  — a release gate shaped like
  [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  (`dataset_key, finding, level, detail, exempt, question`). Errors:
  `invalid_eml`
  ([`EML::eml_validate()`](https://docs.ropensci.org/emld/reference/eml_validate.html)
  against EML 2.2’s local XSDs, no network), `no_title`, `no_abstract`,
  `no_creator`, `no_pub_date`, `no_license`, `no_geographic_coverage`,
  `no_temporal_coverage`, `no_data_table`. Warnings: `short_abstract`,
  `creator_from_provider`, `creator_no_organization`,
  `contact_role_address`, `no_keywords`, `no_methods`,
  `no_taxonomic_coverage`, `undocumented_attributes`, `custom_units`.
  `no_creator` and `no_license` are exempt while an open/proposed
  `questions.csv` row on `related_table = dataset` names the field (or
  names none) — the citation contract’s rule.
  [`eml_findings()`](https://calcofi.io/calcofi4db/reference/eml_findings.md)
  is the registry of levels.
- **[`read_gear_registry()`](https://calcofi.io/calcofi4db/reference/read_gear_registry.md)
  /
  [`dataset_gear()`](https://calcofi.io/calcofi4db/reference/read_gear_registry.md)**
  read `metadata/gear.csv` and filter it to a dataset.
- **`erddap_globals(record)`** renders `title`, `summary`,
  `institution`, `creator_*`, `license`, `keywords`, `infoUrl` (the
  dataset page) and `id` from the same record, so ERDDAP’s globals and
  the EML cannot disagree.
- **`RELEASE_REQUIRED_OBJECTS` gains `eml/`**, so a release cannot be
  promoted without its EML.

### Catalog record follow-ups from the first page build (WS-P1)

- `coverage.variables[]` are objects — `name`, `units` (from
  `metadata.json`), `uri` (the NERC P01 concept from
  `measurement_type.csv`, when declared) and `category` — so JSON-LD’s
  `variableMeasured` carries `unitText` and `propertyID`;
  `coverage.taxa[]` names the top 50 taxa by the dataset’s own `n_obs`
  (`taxon_key`, `scientific_name`, `common_name`, `rank`, `n_obs`) so
  the catalog’s search can match a taxon (`n_taxa` still counts them
  all).
  [`read_catalog_registries()`](https://calcofi.io/calcofi4db/reference/read_catalog_registries.md)
  reads `measurement_type.csv` for the units/URIs.
- [`parse_erddap_all_datasets()`](https://calcofi.io/calcofi4db/reference/fetch_erddap_datasets.md)
  decodes ERDDAP’s `\uXXXX` CSV escapes
  ([`unescape_unicode()`](https://calcofi.io/calcofi4db/reference/unescape_unicode.md)):
  37 titles across all 16 datasets reached the record as a literal
  `\u2014`.
- `build_dataset_catalog(release_prefix =)`: `release.url` /
  `catalog_url` follow the prefix the run writes to (a staging record
  pointed at a production folder that did not exist).

## calcofi4db 4.1.1

### `build_climatology()` is now content-hash deterministic

- Measured 2026-09-05: the release’s `climatology` table (768,880 rows,
  71 `measurement_type` partitions) re-exported with identical row
  counts but a different content hash on every run — 60 of 71 partitions
  differed between production v2026.09.04 and its staging twin, and
  again between two staging runs the same day, while every other release
  table reproduced exactly. Cause: DuckDB computes
  `avg()`/`stddev_samp()` by combining per-thread partial sums in
  parallel, and floating-point addition is not associative, so the
  combine order — which varies run to run without any change to the
  input rows — flips the last 1-2 bits of `clim_mean`/`clim_sd`.
  `clim_n` and `n_cruises` (integer counts) were never affected.
- **Fix:**
  [`build_climatology()`](https://calcofi.io/calcofi4db/reference/build_climatology.md)
  now rounds `clim_mean`/`clim_sd` to a new `round_digits` argument
  (default 6 decimal places) after the aggregate is computed, so the
  result is a pure function of the (order-independent) value rather than
  of how it was summed. Six decimal places is ~9 orders of magnitude
  coarser than the observed floating-point noise (relative error up to
  ~1.8e-16) but far finer than any CalCOFI sensor’s resolution (CTD
  temperature/salinity ship to 3-4 decimal places, nutrients to 2-3), so
  no scientifically meaningful precision is lost. The climatology’s
  definition (1993-2013 window, ≥ 3 cruises per cell, 10 m depth bins,
  per dataset x station x month x measurement type) and its columns are
  unchanged.
- New regression test `test-climatology.R`: “build_climatology():
  clim_mean/clim_sd are stable under DuckDB’s parallel
  avg()/stddev_samp(), so re-exports of unchanged data are
  byte-identical” — builds the table twice on a 400,000-row synthetic
  fixture (enough rows per cell to force DuckDB’s parallel-aggregation
  combine path) and asserts identical `.partition_content_hashes()` and
  identical `clim_mean`/`clim_sd`, and that the rounded values still
  agree with an independent single-threaded reference aggregate.

## calcofi4db 4.1.0

### Every dataset has a record: `datasets.json` (the dataset catalog, plan 2026-09-05, WS-R0)

- **`build_dataset_catalog(meta, coverage, catalog, registries, …)`**
  builds one record per `dataset_key` (schema 1.0,
  `inst/schema/datasets.schema.json`) by joining the release’s own
  sidecars — the `metadata.json` dataset block, `coverage.json` rolled
  up (`years[]`, `n_stations`, `n_variables`, `n_taxa`, depth span,
  `variables[]`, `life_stages[]`, `contributes_to[]`), the
  content-addressed `catalog.json` objects that belong to the dataset —
  with the registries (`category`, `provider`, `license`,
  `dataset_status`, the new `distribution.csv` and `portal.csv`, the
  descriptive sidecar) and what the live services answer now
  ([`fetch_erddap_datasets()`](https://calcofi.io/calcofi4db/reference/fetch_erddap_datasets.md),
  [`fetch_netcdf_manifests()`](https://calcofi.io/calcofi4db/reference/fetch_netcdf_manifests.md),
  [`dataset_since_versions()`](https://calcofi.io/calcofi4db/reference/dataset_since_versions.md)).
  `distributions[]` lists every endpoint (parquet, CF netCDF, the ERDDAP
  ids that exist, the ISO 19115 record, the notebook, the calcofi.org
  page, the source classified by
  [`classify_portal()`](https://calcofi.io/calcofi4db/reference/classify_portal.md),
  the curated mirrors/archives with `status` and `superseded_by`);
  `registrations[]` says per portal `published | planned | n/a` — ERDDAP
  and OBIS measured, Zenodo from the release DOI; `holdings[]` are
  datasets without a release (a sidecar with
  `status: planned | external | archived`); `reference[]` the
  cruise/ship/grid/spatial tables, the boundary layers and the GEBCO
  bathymetry. `null`, never `""`; deterministic; every URL absolute.
- **[`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  /
  [`assert_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/assert_dataset_catalog.md)**
  — a release gate like the citation contract: `missing_name`,
  `unregistered_category`, `unregistered_provider`,
  `missing_description`, `missing_bbox`, `no_download`, `no_citation`
  (exempt while an open/proposed `questions.csv` row on the dataset
  covers `citation_main`), `invalid_visibility`, `unregistered_license`,
  `url_dead` (404/410/451 by a one-byte ranged GET, behind
  `CALCOFI_SKIP_LINK_CHECK`) and `url_unreachable` (warn).
  [`validate_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/validate_dataset_catalog.md)
  checks a written file against the JSON schema ( when installed).
  [`write_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/write_dataset_catalog.md)
  writes `datasets.json` + `datasets/{key}.json`.
  **`RELEASE_REQUIRED_OBJECTS` gains `datasets.json`**, so a release
  cannot be promoted without its record.
- **Registries**:
  [`read_distribution_registry()`](https://calcofi.io/calcofi4db/reference/read_distribution_registry.md)
  (`metadata/distribution.csv` — `kind`, `portal`,
  `status ∈ current | superseded | retired | external | planned`,
  `superseded_by`, `observed_utc`; an unknown vocabulary value errors),
  [`read_portal_registry()`](https://calcofi.io/calcofi4db/reference/read_portal_registry.md)
  (`metadata/portal.csv`, with `harvests_from_us` and `observe_method`),
  [`read_dataset_status()`](https://calcofi.io/calcofi4db/reference/read_dataset_status.md)
  (+ `publish_ncei`, `publish_caloos`;
  [`parse_registration()`](https://calcofi.io/calcofi4db/reference/parse_registration.md)
  reads a `#38;#39 planned` cell),
  [`read_dataset_sidecar()`](https://calcofi.io/calcofi4db/reference/read_dataset_sidecar.md)
  /
  [`read_dataset_sidecars()`](https://calcofi.io/calcofi4db/reference/read_dataset_sidecars.md)
  (`visibility` defaults to `public`; a licence outside `license.csv` is
  refused),
  [`read_catalog_registries()`](https://calcofi.io/calcofi4db/reference/read_catalog_registries.md)
  (everything at once; a holding with an unregistered category or
  provider errors),
  [`holdings_from_sidecars()`](https://calcofi.io/calcofi4db/reference/holdings_from_sidecars.md)
  /
  [`write_holdings_csv()`](https://calcofi.io/calcofi4db/reference/holdings_from_sidecars.md)
  (`metadata/holdings.csv` is generated, never typed).
- **The notebook / sidecar split (plan § D-9)**:
  [`read_calcofi_meta()`](https://calcofi.io/calcofi4db/reference/read_calcofi_meta.md)
  merges `metadata/{provider}/{dataset}/dataset_meta.yml` into
  `dataset_meta` through
  [`merge_dataset_meta()`](https://calcofi.io/calcofi4db/reference/merge_dataset_meta.md),
  so
  [`read_ingest_yaml()`](https://calcofi.io/calcofi4db/reference/read_ingest_yaml.md),
  [`ingest_yaml_to_dataset_df()`](https://calcofi.io/calcofi4db/reference/ingest_yaml_to_dataset_df.md)
  and every release reader see one block; the descriptive keys
  ([`dataset_meta_descriptive_keys()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md))
  live in the sidecar, the structural ones
  ([`dataset_meta_structural_keys()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md))
  stay in the notebook; a key in both with a different value errors, and
  [`check_dataset_meta_split()`](https://calcofi.io/calcofi4db/reference/check_dataset_meta_split.md)
  (run by `build_workflows_index.R`) errors on any descriptive key left
  in a notebook that has a sidecar.
- **[`build_coverage()`](https://calcofi.io/calcofi4db/reference/build_coverage.md)**
  `datasets[]` gains `life_stages` per dataset (the dataset’s own
  `obs.life_stage` values) — a taxon’s pooled `life_stages` in `taxa[]`
  cannot be split back per dataset without inventing (CUFES would
  inherit `larva` from the sardine it shares with ichthyo).
- Tests: `test-catalog_datasets.R` — fixtures under `fixtures/catalog/`
  are the live `v2026.09.04` sidecars trimmed to two datasets plus one
  holding, ERDDAP’s `allDatasets.csv` and one netCDF manifest as they
  answered on 2026-09-05; the `swfsc_ichthyo` and `calcofi_dic` records
  are pinned as snapshots; one red test per finding; no network.

## calcofi4db 4.0.3

- **[`freeze_plan()`](https://calcofi.io/calcofi4db/reference/freeze_plan.md)**:
  a `copy`/`exists` object now carries the *previous release’s* `bytes`
  and `sha256` (the object that actually sits at its path); the local
  re-export’s values move to `bytes_local`/`sha256_local`. A
  row-identical re-export is not byte-identical for every table
  (`obs_ctd_full`, `obs_mets_full`, `obs`’s CTD/METS partitions), so
  v2026.09.04’s catalog described 173 objects by the local file while
  the path held the copied bytes, and `verify_release_objects.R` flagged
  every one. Legacy catalogs without `bytes`/`sha256` fall back to the
  local values.

## calcofi4db 4.0.2

- **[`upsert_measurement_types()`](https://calcofi.io/calcofi4db/reference/upsert_measurement_types.md)**
  also treats `denominator` (the D8 effort vocabulary) as
  registry-owned: the 2026-09-04 re-render of
  `ingest_cce-lter_euphausiids.qmd` blanked `euphausiid_abundance`’s
  `denominator = area` because the 4.0.0 fix listed only
  \[declarable_measurement_fields()\].

## calcofi4db 4.0.1

- **[`validate_for_release()`](https://calcofi.io/calcofi4db/reference/validate_for_release.md)**
  no longer reports `sample.source_uuid` / `sample.station_uuid` as
  “nulls” findings: both are NULL by contract wherever the provider
  mints no identifier (only `swfsc_ichthyo` supplies `source_uuid`;
  `station_uuid` is stamped at release for matched occupations only).
  Every non-ichthyo ingest was reporting 100 % NULL `source_uuid`, and
  the Dungeness crab notebook’s strict NULL reconciler halted the
  2026-09-04 release run on it.

## calcofi4db 4.0.0

### An ingest re-run never undoes a registry declaration

- **[`upsert_measurement_types()`](https://calcofi.io/calcofi4db/reference/upsert_measurement_types.md)**
  gains `authoritative = declarable_measurement_fields()`: for
  `category`, `variable`, `derivation`, `is_canonical`, `nerc_p01` and
  `units_nerc_p06` the existing registry value wins whenever it is
  non-NA, even over an explicit value in the ingest’s literal (only
  \[declare_measurement_fields()\] may set them); a type new to the
  registry takes the literal’s value. Before this, re-rendering
  `ingest_cce-lter_euphausiids.qmd` silently blanked `category`,
  `variable` and `units_nerc_p06` on `euphausiid_abundance` — every
  re-run ingest would have lost the WS-H2 ids and the bottle `r_*`
  `is_canonical = FALSE` flip (found 2026-09-04).

### No dataset arms in the package: the ingest stages its vocabulary, or it errors (taxon plan Phase 3b)

- **The seven per-dataset arms in `.taxon_norm_sources()` are deleted**
  — `species` (ichthyo), `phyto_taxon`, `zoodb_taxon`, `zooscan_taxon`,
  `euphausiids_taxon`, `mesopelagic_fish_taxon`, `bird_mammal_species`.
  Every taxon-bearing ingest now declares its own vocabulary with
  [`append_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/append_dataset_taxon.md)
  and the package resolves it — the same split calcofi4db 3.0.0 made for
  the core projection, for the same reason: two copies of a per-dataset
  shape drift, and each divergence is a silent data error. Adding a
  dataset touches zero lines of the package.
- **Consumers / ingest authors:** an ingest that has not migrated now
  **errors** at
  [`resolve_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md)
  — and at
  [`ensure_taxon_xref()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_xref.md)
  /
  [`ensure_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_lineage.md),
  which read the same vocabulary — instead of resolving against a table
  shape nobody declared. The message names the working table the
  notebook left in the connection (“This connection holds
  `bird_mammal_species` — calcofi4db 4.0.0 no longer reads a per-dataset
  taxon table; stage its rows instead”) and points at
  [`append_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/append_dataset_taxon.md).
  The migrated ingests in `CalCOFI/workflows` are `swfsc_ichthyo`,
  `farallon_bird-mammal`, `calcofi_phytoplankton`, `cce-lter_zoodb`,
  `cce-lter_zooscan`, `cce-lter_euphausiids` and `sio_mesopelagic-fish`;
  the **composite-measurement path is untouched**, so `swfsc_cufes`,
  `calcofi_phyllosoma` and `cdfw_dungeness-crab` keep resolving through
  `metadata/measurement_taxon.csv` unchanged.
- **`.override_match_alias` is gone with the arms.** A
  `taxon_override.csv` `match_column` is one of `dataset_taxon`’s own
  `ds_taxa_code` / `ds_scientific_name` / `ds_common_name`, in
  `.apply_overrides()` and in
  [`report_taxon_overrides()`](https://calcofi.io/calcofi4db/reference/report_taxon_overrides.md)
  alike — the transitional alias that let the release recompute the
  override rule for an unstaged dataset (`taxa` → `ds_common_name`,
  `species_code` → `ds_taxa_code`) has nothing left to translate. The
  workflows registry rows moved to the `ds_*` names in the same change.
- `isTRUE_vec()` is removed — only the farallon arm read the source’s
  `is_bird` / `is_unidentified` / `include_flag` booleans.
  [`build_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md)
  remains as the deprecated alias of
  [`resolve_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md).
- Tests: every arm fixture is rewritten as a staged vocabulary, so the
  suite is written the way an ingest is; the coexistence test becomes a
  named regression that an unmigrated dataset errors and that the
  message names its table. 1,762 → **1,765** passing, 0 failing.

## calcofi4db 3.33.0

### An override never replaces an id the source supplied (taxon plan Phase 3a; Ben, 2026-09-04)

- **The override rule, stated once and enforced everywhere
  `taxon_override.csv` is applied.** A registry row matched on a
  **non-code** column (`ds_common_name`, `ds_scientific_name`; the phyto
  arm’s `taxa`) applies only to vocabulary rows whose source supplied
  **no** `worms_id` / `itis_id` (nothing in `ds_source_json`); a row
  matched on the dataset’s own **code** (`ds_taxa_code`; the arms’
  `species_code` / `species_id` / `taxon_id`) applies always, and wins
  over a non-code row on the same vocabulary row whatever order the
  registry lists them in. Before this, six `taxa`-matched
  functional-group rows replaced the AphiaID of every phytoplankton
  species in their group, and v2026.08.25 released **22** `taxon_key`s
  for **393** phytoplankton codes although the source resolved 294
  distinct AphiaIDs. The functional group belongs to `taxon_group`; the
  species keeps its key.
- **[`resolve_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md)
  says what the rule kept** — a per-dataset message
  (`… 2 applied, 1 skipped (the source supplied an id …)`) and a staged
  `_taxon_override_report` table — and gains `verbose`.
- **New `report_taxon_overrides(con, overrides)`** recomputes the same
  report from `dataset_taxon` alone (one row per override row:
  `n_matched`, `n_applied`, `n_skipped`, `skipped_codes`,
  `source_json_known`), so `release_database.qmd` shows it beside
  [`check_taxon_ids()`](https://calcofi.io/calcofi4db/reference/check_taxon_ids.md).
  A dataset whose shard predates `ds_source_json` (or whose source
  supplied no ids at all) reports `n_skipped = NA` with
  `source_json_known = FALSE` rather than a wrong zero. A dataset that
  has not staged yet is read through a transitional alias of the arm’s
  match columns (`taxa` → `ds_common_name`, `species_code` →
  `ds_taxa_code`), deleted with the arms.

### A group label is never a common name

- **[`apply_taxon_common()`](https://calcofi.io/calcofi4db/reference/apply_taxon_common.md)
  rank 4 refuses labels that are not names**: any `match_value` of a
  `dataset_taxon` rule in `group_rules` (new argument; pass
  `read_taxon_group_rules(here("metadata/taxon_group.csv"))`) and the
  `ds_common_name` of any dataset-local key. “diatom, centric”, “other”
  and “undefined (code not in source definitions; Q05)” were being
  published as the `common_name` of every taxon in their group — 24 taxa
  on the v2026.08.25 fixture (9 “undefined”, 9 “other”, coccolithophore,
  silicoflagellate, and zooscan’s four operational classes). The count
  is returned as a sixth row, `other_excluded_label`. The group’s own
  name in `taxon_group` is unchanged.

### A bird with no source id keys `itis:` through name → AphiaID → linked TSN

- **`.apply_xref()` branch (c) now takes the TSN WoRMS links to a
  name-resolved AphiaID**, and
  [`ensure_taxon_xref()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_xref.md)
  fetches (and caches) that link for every name-resolved taxon in a
  third pass. Until now only `worms_id` was filled for a row resolved by
  name, so a bird carrying no source id could never key `itis:` without
  an override row supplying the TSN by hand — the Farallon `GUMU` /
  `MABO` / `NABO` rows added in Phase 2 existed for exactly this hop,
  which D3 described and nothing implemented. A TSN the row already
  carries is never replaced.

## calcofi4db 3.32.0

### `declare_measurement_fields()` also sets the NERC vocabulary ids (pre-release plan D-S2)

- **`nerc_p01` and `units_nerc_p06` join the declarable fields.** They
  are the two ids a Darwin Core / OBIS ENV-DATA eMoF export needs and
  could not get: `measurementTypeID` (NERC BODC Parameter Usage
  Vocabulary, P01) and `measurementUnitID` (NERC P06).
  `publish_ichthyo_to-obis.qmd` wrote
  `measurementTypeID = NA_character_` on every extended measurement
  because there was nowhere for the id to live; now there is, and it is
  the same registry the release publishes.
- **Both hold the full concept URI, and the collection is checked.**
  [`nerc_uri_prefixes()`](https://calcofi.io/calcofi4db/reference/nerc_uri_prefixes.md)
  pins `nerc_p01` to
  `http://vocab.nerc.ac.uk/collection/P01/current/<CODE>/` and
  `units_nerc_p06` to the P06 collection; a P06 unit URI pasted into the
  P01 column — a plausible-looking string that would otherwise reach a
  portal export intact — is now an error, as is a bare concept code.
- **Empty means “no concept says exactly this”.** The fill rule is an
  *exact* vocabulary match: a concept every one of whose stated facets
  (quantity, matrix, phase, method) the registry or the dataset’s
  documented protocol actually supplies. A generic concept is an exact
  match at coarser specificity (`TEMPPR01`, *Temperature of the water
  body*); one that adds a facet nobody recorded is not. Inventing an id
  to fill the column is the same mistake as inventing a bound to quiet
  [`check_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/check_measurement_bounds.md).
- Unchanged otherwise: the function still touches only the declared
  columns, only on rows that already exist, refuses an unknown
  `measurement_type`, needs `overwrite = TRUE` to replace a declared
  value, and writes with `na = ""`.

### Provider UUIDs are columns, and the cruise key is checked against the cruise (WS-B, Ed Weber’s ask)

- **[`append_sample()`](https://calcofi.io/calcofi4db/reference/append_sample.md)
  gains a 17th, trailing, optional column: `source_uuid`** (typed
  `UUID`), same opt-in-without-disturbing-other-arms rule as
  `data_stage` (15/16/17-column arities; NULL when absent).
  `.ensure_sample_schema()` adds the column via
  `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, so a pre-3.32.0 wrangling
  DB keeps working.
- **[`create_cruise_key()`](https://calcofi.io/calcofi4db/reference/create_cruise_key.md)
  refuses a blank/NULL `ship_nodc`** rather than silently minting
  `YYYY-MM-` (DuckDB’s `CONCAT()` treats NULL as `''`) — this is exactly
  how the July 2019 Bold Horizon cruise was released as
  `cruise_key = "2019-07-"` (an empty NODC segment): the ship’s
  `ship_nodc` was blank when the key was minted, a later correction
  patched it, and the key was never re-derived. Also validates every
  minted key against `^\d{4}-(0[1-9]|1[0-2])-[A-Za-z0-9]{4}$` and
  [`stop()`](https://rdrr.io/r/base/stop.html)s naming every offending
  ship, rather than warning.
  **[`resolve_cruise_key()`](https://calcofi.io/calcofi4db/reference/resolve_cruise_key.md)**’s
  steps 2 (source) and 3 (month) now require a non-blank `ship_nodc`
  too, so a blank-NODC ship leaves an event’s `cruise_key` NULL instead
  of minting the same malformed key downstream.
- **`R/keys.R` (new)**:
  [`complete_cruise_reference()`](https://calcofi.io/calcofi4db/reference/complete_cruise_reference.md)
  adds a `cruise` row (`cruise_key_method = 'derived'`,
  `cruise_key_datasets`) for every `cruise_key` a dataset designates
  that the SWFSC ichthyo export itself has no station row for — 152 such
  cruises were measured at v2026.08.25, carrying 153,306 `sample` rows
  and 3.8M `obs` rows that no FK could ever have caught, because none
  was declared.
  [`check_cruise_key_integrity()`](https://calcofi.io/calcofi4db/reference/check_cruise_key_integrity.md)
  is the release gate: format, `date_ym`/NODC agreement, the FK to
  `cruise`, `cruise_uuid` hygiene (unique for `'swfsc'` rows, NULL for
  `'derived'` ones), each event’s date within its cruise’s span
  (`tolerance_days`, with named `known_outside_span` exceptions), the
  ichthyo notebook’s own `cruise_uuid`/`cruise_key` agreement and
  `source_uuid` coverage (via its manifest), and three ratchets (span
  overlaps, derived-row count, NULL-`cruise_key` backlog per dataset).
  [`match_station_occupation()`](https://calcofi.io/calcofi4db/reference/match_station_occupation.md)
  stamps `sample.station_uuid` + `station_uuid_method` (`self` \|
  `order_occ` \| `datetime` \| NULL) — the SWFSC station occupation
  (ichthyo `site`) every event belongs to, computed once per root sample
  and copied to every row under it, so the crab’s examined subsamples
  (already parented directly to an ichthyo `site` via
  `parent_sample_key`) inherit it for free.
- **`release_database.qmd`’s `{table}_new` merge now dedups on the
  table’s DECLARED primary key**
  (`core_relationships(base_tbl)$primary_keys[[base_tbl]]`), not its
  first column by ordinal position — for `cruise` that ordinal-first
  column is `cruise_uuid`, NULL on every delta row, so
  `WHERE cruise_uuid NOT IN (...)` evaluated NULL and no row could ever
  have inserted. No behaviour change today (every current `_new` table’s
  first column already is its PK); this is the prerequisite for a future
  `cruise_new` delta.
- Tests: `test-append_sample.R` (17-column arity),
  `test-create_cruise_key.R` (new), `test-resolve_cruise_key.R`
  (blank-NODC case), `test-keys.R` (new — one fixture per
  [`check_cruise_key_integrity()`](https://calcofi.io/calcofi4db/reference/check_cruise_key_integrity.md)
  check/ratchet, and `self`/`order_occ`/`datetime`/NULL station matching
  with row-count and PK-uniqueness assertions).

## calcofi4db 3.31.0

### `obs_bio` + `obs_env` are the observation store; `obs` is a view the catalog carries (pre-release plan D-S1)

- **[`build_obs_slim()`](https://calcofi.io/calcofi4db/reference/build_obs_slim.md)
  adds `sample_key`, `measurement_prec` and `hex_id`** to `obs_bio` /
  `obs_env` (keeping `value`, `root_id`, `hex7`), so each is a strict
  superset of `obs` under a name mapping (`realm` is the table, `value`
  is `measurement_value`). The one deliberate difference stays: a bio
  row with no depth in `obs` carries its sample’s span (the tow) through
  the pair.
- **`obs_view_sql(bio, env)`** — the UNION ALL that reconstructs `obs`
  (18 columns, in **`OBS_VIEW_COLUMNS`** order, original names) from the
  pair; by default over the tokens `{{obs_bio}}` / `{{obs_env}}`, which
  **[`release_view_tables()`](https://calcofi.io/calcofi4db/reference/release_view_tables.md)**
  lists and **`substitute_view_tables(sql, rp)`** resolves to a quoted
  table name or any reader.
- **`check_obs_pair_parity(con)`** — per `(realm, dataset_key)`: row
  count, distinct `obs_id`s and an order-independent
  `bit_xor(hash(...))` signature of every non-depth column, `obs` vs the
  view over the pair, plus the depths the pair *filled* (reported) and
  *changed* (an error). Any mismatch names the group;
  `release_database.qmd`’s `browser_objects` chunk runs it as a gate.
- **[`release_views()`](https://calcofi.io/calcofi4db/reference/release_views.md)**
  — the registry of catalog views (`obs` → SQL, source tables, the table
  it replaces, `removed_in`), and
  **`build_release_catalog(views = release_views())`** writes a
  top-level **`views`** map (`obs` → the token SQL) whenever the pair
  ships, marking the `obs` table entry `deprecated: true`,
  `replaced_by: ["obs_bio", "obs_env"]`, `removed_in: "next"` while its
  objects still ship. Nothing else in the catalog moves;
  `.catalog_objects()`,
  [`freeze_plan()`](https://calcofi.io/calcofi4db/reference/freeze_plan.md)
  and the redirect / verify / thinning scripts ignore the new keys.
- [`render_release_notes()`](https://calcofi.io/calcofi4db/reference/render_release_notes.md)’s
  appendix says
  `deprecated → obs_bio, obs_env (objects removed in next)` for such a
  table, in both catalog forms.

### `declare_measurement_fields()` also sets `derivation` and `is_canonical` (WS-DG)

- **[`declare_measurement_fields()`](https://calcofi.io/calcofi4db/reference/declare_measurement_fields.md)**
  now accepts `derivation` and `is_canonical` beside `category` and
  `variable` — the settable columns come from one internal list
  ([`declarable_measurement_fields()`](https://calcofi.io/calcofi4db/reference/declarable_measurement_fields.md))
  instead of two hard-coded vectors, and `is_canonical` round-trips as
  logical through
  [`read_measurement_type()`](https://calcofi.io/calcofi4db/reference/read_measurement_type.md).
  WS-G uses it to record Rasmus Swalethorp’s answer on the bottle’s six
  `r_*` pre-QC types (interpolated to standard depth,
  `is_canonical = FALSE`) without a bare `write_csv()`.

## calcofi4db 3.30.0

### Attribution is a contract, checked like links (`R/citation.R`)

Until 2026-09-03 nothing validated a dataset’s citation or license: 8 of
16 `citation_main` were empty, 3 licenses were the free text
`"CC BY 4.0"`, and the release cited nothing, itself included.

- **`check_dataset_citation(ingest_yaml, network, cache_dir)`** — one
  row per (dataset, finding): `missing_citation` · `no_year` ·
  `no_locator` · `missing_license` · `license_unregistered` ·
  `license_custom_no_url` · `doi_unresolved` (errors) ·
  `authority_drift` · `authority_unavailable` (warnings) · `ok`. The
  structural half always runs; the network half asks the source’s own
  authority — EDI’s cite service (newest revision by probing it: PASTA’s
  revision listing answers 403 to public access), an NCEI landing page’s
  “Cite as”, an ERDDAP `.das`, DataCite (`rightsList` SPDX id + doi.org
  content negotiation) — and caches every fetch in
  `metadata/{provider}/{dataset}/citation_authority.json`. Drift is
  reported with both strings and **never written into the YAML**. A
  finding is `exempt` while an `open`/`proposed` `questions.csv` row on
  `related_table = dataset` covers the field;
  [`assert_dataset_citation()`](https://calcofi.io/calcofi4db/reference/assert_dataset_citation.md)
  stops on anything else. The resolver parsers
  ([`parse_edi_cite()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md),
  [`parse_erddap_das()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md),
  [`parse_ncei_landing()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md),
  [`parse_datacite()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md),
  [`parse_doi_bibliography()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md))
  and
  [`normalize_citation()`](https://calcofi.io/calcofi4db/reference/normalize_citation.md)
  are exported and pinned on saved responses.
- **[`read_license_registry()`](https://calcofi.io/calcofi4db/reference/read_license_registry.md)** +
  [`license_statuses()`](https://calcofi.io/calcofi4db/reference/license_statuses.md)
  — `metadata/license.csv` (`license, name, url, status, notes`), read
  strictly like every registry.
- **[`ingest_yaml_to_dataset_df()`](https://calcofi.io/calcofi4db/reference/ingest_yaml_to_dataset_df.md)**
  gains `doi`, `license_url`, `acknowledgement`, `contact` (appended;
  nothing renamed or moved); **`.dataset_entry()`** gains those and
  `citation_others` as an always-array list, so `metadata.json` carries
  them.
- **`source_accessed` is measured**:
  [`source_accessed_from_git()`](https://calcofi.io/calcofi4db/reference/source_accessed_from_git.md)
  (the sidecar’s last commit, method `sidecar_commit`),
  `stamp_source_access(files, urls)` for future ingest runs (`download`
  / `file_mtime`), written by `build_metadata_json(sources = )` as
  `sources[]`, and
  [`resolve_source_accessed()`](https://calcofi.io/calcofi4db/reference/resolve_source_accessed.md)
  which prefers the stamp over git.
- **The release cites itself**:
  `release_citation(version, date, doi, all_versions)` (decided wording,
  three partners, db-schema URL until the DOI exists; concept DOI
  `10.5281/zenodo.22281994` for all versions),
  `add_release_citation(catalog, doi)` for `catalog.json` (`citation`,
  `concept_doi`, `doi`), a **How to cite** section in every
  [`render_release_notes()`](https://calcofi.io/calcofi4db/reference/render_release_notes.md)
  appendix (release + each dataset’s `citation_main` · license),
  [`zenodo_doi_for_tag()`](https://calcofi.io/calcofi4db/reference/zenodo_doi_for_tag.md)
  /
  [`zenodo_record_for_tag()`](https://calcofi.io/calcofi4db/reference/zenodo_doi_for_tag.md)
  (the record by its GitHub tree identifier, else by version under the
  concept), and
  [`publish_release_notes()`](https://calcofi.io/calcofi4db/reference/publish_release_notes.md)
  now writes a newly minted DOI into the local and published
  `catalog.json` and rebuilds `versions.json` (records gain `doi`;
  [`build_versions_json()`](https://calcofi.io/calcofi4db/reference/build_versions_json.md)
  carries it) — objects untouched.
  [`publish_release_notes()`](https://calcofi.io/calcofi4db/reference/publish_release_notes.md)
  also takes `prefix` for a staging run.
- **[`zenodo_metadata()`](https://calcofi.io/calcofi4db/reference/zenodo_metadata.md)
  /
  [`citation_cff()`](https://calcofi.io/calcofi4db/reference/zenodo_metadata.md)
  /
  [`write_citation_files()`](https://calcofi.io/calcofi4db/reference/zenodo_metadata.md)**
  generate `.zenodo.json` (dataset record: the three partners as
  creators, PIs from `pi_names` as `DataCollector`, curators,
  `cc-by-4.0`, `isSupplementTo` the GCS release, `isDocumentedBy`
  db-schema; `version` left to the tag) and `CITATION.cff` (concept
  DOI).
- `curl` joins Suggests (the network half of the check).

## calcofi4db 3.29.0

### The ingest stages its taxon vocabulary; the package fills the key from the class (taxon plan D1, D2, D6)

- **`append_dataset_taxon(con, dataset_key, df, ds_prefix = dataset_key)`**
  stages a dataset’s vocabulary in `dataset_taxon` with `taxon_key`
  empty. The column contract is explicit — `ds_taxa_code` (unique,
  non-NA) and `ds_scientific_name` required; `ds_common_name`,
  `worms_id`, `itis_id`, `gbif_id`, `rank` optional — and a missing
  required column, an unknown column, a duplicate or NA code, or an id
  that does not coerce to an integer is a **hard stop at ingest**, not
  an NA at release. The ids the source supplied land in the new
  **`ds_source_json`** column (e.g. `{"itis_id":174715}`, NULL when it
  supplied nothing) — one additive column on the released
  `dataset_taxon`, so “what did the source claim?” can be audited
  against `taxon.worms_id` / `itis_id`. Arm-served datasets get it too.
- **[`resolve_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md)**
  (renamed from
  [`build_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md),
  kept as a deprecated alias) fills `taxon_key` **in place** on staged
  rows — every other column comes back byte-identical — while the seven
  per-dataset arms still serve datasets that have not staged
  (coexistence; a staged dataset wins over its arm table).
- **The Aves rule is derived from the lineage, not declared by a source
  flag.** `taxon_key_of(worms_id, itis_id, class)`: `itis:<tsn>` exactly
  when the class is Aves and an accepted TSN resolves; otherwise
  `worms:<aphia>`; otherwise NA → the dataset-local fallback. `is_bird`
  is gone from the row template,
  [`taxon_key_of()`](https://calcofi.io/calcofi4db/reference/taxon_key_of.md),
  [`ensure_taxon_xref()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_xref.md),
  `.apply_xref()` and
  [`ensure_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_lineage.md).
  Consequences: a lone TSN on a non-Aves taxon no longer keys `itis:`
  (it is a local key
  [`check_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/check_dataset_taxon.md)
  refuses); a bird with no accepted TSN keys `worms:` and says so in
  `taxon.notes`; a composite type in `measurement_taxon.csv` carrying
  only a TSN keys nothing until the lineage is staged (every row of
  today’s registry carries an AphiaID, so nothing released changes).
- **[`ensure_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_lineage.md)
  runs two cached passes**: (a) the classification by AphiaID where
  present, else by TSN — this yields the class; (b) the ITIS chain for
  Aves taxa with a TSN. Only the chain of the authority a taxon is keyed
  on is staged, so a bird’s WoRMS chain (fetched once to learn its
  class, then cached in `taxon_lineage.csv`) never becomes `worms:`
  ancestor rows.
- **[`ensure_taxon_xref()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_xref.md)**
  chooses its queries from the ids the source supplied: TSN crosswalk
  for a TSN with no AphiaID, AphiaID backfill for an AphiaID, name
  fallback for neither. `.apply_xref()` picks its branches from the ids
  a row arrives with, so a bird that gains its AphiaID in the TSN branch
  is not then re-keyed by the AphiaID branch.
- **`check_dataset_taxon(con, dataset_key, allow = character(), halt = TRUE, codes = NULL)`**
  — the ingest-time gate: every code the observations reference is in
  the vocabulary (`missing_code`), every row has an authority key or is
  allow-listed (`unresolved`), every Aves taxon keys `itis:`
  (`aves_not_itis`). Returns the findings frame;
  `release_database.qmd`’s
  [`check_taxon_ids()`](https://calcofi.io/calcofi4db/reference/check_taxon_ids.md)
  stays as the backstop.

### Groups come from a registry (D4)

- **`build_taxon_group(con, rules)`** reads `metadata/taxon_group.csv`
  (**[`read_taxon_group_rules()`](https://calcofi.io/calcofi4db/reference/read_taxon_group_rules.md)**,
  strict): a `class` rule groups every *vocabulary* taxon whose released
  `class` equals `rule_value` (`calcofi:seabirds` = Aves,
  `calcofi:marine_mammals` = Mammalia — cross-dataset by construction,
  never a bare lineage ancestor); a `dataset_taxon` rule matches
  `(dataset_key, match_column ∈ ds_taxa_code/ds_scientific_name/ds_common_name, match_value)`
  (the phytoplankton functional groups). A rule naming a column the
  vocabulary lacks errors; a rule for a dataset absent from the
  connection is skipped. Needs `taxon` and `dataset_taxon` in the
  connection. The pre-3.29 positional call
  `build_taxon_group(con, mt_taxon, tx_over)` warns (deprecated) and
  falls back to the registry under
  `here::here("metadata/taxon_group.csv")`.
- **Consumers:** `calcofi:marine_mammals` loses the two sea turtles
  (*Chelonia mydas*, *Lepidochelys olivacea*) the farallon arm’s
  `!is_bird` put there; `calcofi:seabirds` is unchanged (94 = the Aves
  vocabulary).

### No hard-coded dataset lists; one written common-name precedence (D5)

- Deleted: `.prio` in
  [`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md)
  (now coalesces by source kind — flattened classification, hierarchy,
  vocabularies — then `dataset_key`, then `ds_taxon_key`),
  `.TAXON_ARM_DATASETS` and `.check_overrides_claimed()` (an override
  row for a dataset absent from the connection is left to that dataset’s
  ingest;
  **`check_taxon_registries(con, overrides, group_rules, measurement_taxon)`**
  is the release-time check that every `dataset_key` a registry names is
  one `dataset_taxon` ∪ `measurement_taxon` supplies), and
  `merge_taxon_shards(priority = )` (first non-NULL in dataset directory
  order; `notes` unioned).
- **[`apply_taxon_common()`](https://calcofi.io/calcofi4db/reference/apply_taxon_common.md)**
  is the ranked `COALESCE`: manual choice in `taxon_common.csv`
  (`source = "manual"`) \> `swfsc_ichthyo`’s own name (`curated =`) \>
  WoRMS single vernacular \> any other dataset’s `ds_common_name` in
  `dataset_key` order \> empty. The merged table’s own `common_name` is
  no longer consulted. Returns the per-rank counts. Two codes of one
  dataset sharing a key are broken by the code whose
  `ds_scientific_name` equals `taxon.scientific_name`, then
  `ds_taxon_key` (so `worms:126175` stays “Rockfishes”, not “Sunset
  rockfish”).
- **[`mark_taxon_common_manual()`](https://calcofi.io/calcofi4db/reference/mark_taxon_common_manual.md)**
  writes the `source = "manual"` tag into the registry once (a filled
  row whose value is not WoRMS’s single candidate was a human edit);
  [`ensure_taxon_common()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_common.md)
  keeps and assigns the tag from then on;
  **[`write_taxon_common()`](https://calcofi.io/calcofi4db/reference/write_taxon_common.md)**
  is the one writer (`na = ""`).

## calcofi4db 3.28.0

### The boundary layers are described by the release, not hard-coded (explorer plan D23)

- **`build_spatial_layers(con, registry_csv, version, pmtiles_base)`**
  writes the explorer’s `spatial_layers.json` sidecar:
  `metadata/spatial_layers.csv` verbatim (id, group, geometry, the
  MapLibre filter expression, default symbology, attribution) joined
  with what only the release knows — each layer’s feature count, bbox,
  its sorted distinct `name`s when ≤ 200 (the by-name palette), and
  `n_memberships` from `sample_spatial` (the Regions lens lists exactly
  the layers that can summarize something). `release_database.qmd`’s
  `browser_objects` chunk ships it beside `coverage.json`.

## calcofi4db 3.27.0

### The seafloor stamp streams, and an unexplained NULL is a gate (D29)

- **[`sample_seafloor()`](https://calcofi.io/calcofi4db/reference/sample_seafloor.md)
  accepts a `/vsicurl/` (or plain `https://`) GEBCO source**, so
  `release_database.qmd`’s `depth_coverage` chunk can fall back to the
  published `gebco_2025_sub_ice_n90_w180_e90_cog.tif` when
  `CALCOFI_GEBCO_TIF` names no local file — the release no longer
  depends on one laptop’s 933 MB download.
- **`check_seafloor_nulls(con, source_bbox)`** classifies every `sample`
  row whose `seafloor_depth_m` is NULL by cause — `no_coordinates` /
  `nan_coordinate` / `outside_source_tile` / `inside_tile_null` — and
  the release now **fails on any `inside_tile_null`**: a positioned
  sample inside the sampled tile that reads NULL can only be a
  regression in the sampling itself.

## calcofi4db 3.26.0

### One climatology for every anomaly

- **`build_climatology(con, qual_ok_sql)`** — the release’s new
  **`climatology`** table: a plain mean per **dataset × station
  (`grid_key`) × calendar month × 10 m floor depth bin × measurement
  type** over the env realm of `obs`, across **1993–2013** (stamped on
  every row as `clim_yr_min` / `clim_yr_max`), kept only where **≥ 3
  distinct cruises** contribute (`n_cruises`; `clim_n` and `clim_sd`
  ship too). Partitioned by `measurement_type` like `obs_env`, so a
  browser fetches one variable’s baseline. ctd-transects, the Explorer’s
  Sections lens and
  [`calcofi4r::cc_climatology()`](https://calcofi.io/calcofi4r/reference/cc_climatology.html)
  now subtract this table instead of each computing their own — three
  implementations had drifted (all-months pooling, 5 m bins over a
  thinned 10 m series, one arbitrary cast per grid cell), and the same
  July 2026 section read +1.4 °C in one product and ~0 in another for
  reasons unrelated to the ocean.
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  registers it. Tested rule by rule (window, month, floor bins, cruise
  floor, quality predicate, per-dataset rows, n-weighted pooling ≡ the
  pooled mean).

## calcofi4db 3.25.0

### `coverage.json` carries taxa and categories (explorer UI plan D14)

- **[`build_coverage()`](https://calcofi.io/calcofi4db/reference/build_coverage.md)**
  adds **`taxa[]`** — one row per taxon of the bio realm: `taxon_key`,
  names, `rank`, `class`, `n_obs`, `n_roots`, year span, `life_stages[]`
  and its `datasets[]` with `n_obs` each (from `obs.taxon_key` /
  `life_stage` and the `taxon` reference when present) — so the
  explorer’s organism list opens before the engine is warm and *Browse*
  can list organisms by category or dataset; and puts the registry’s
  **`category`** and **`variable`** onto `variables[]` when the
  `measurement_type` table carries them. Still deterministic. `_cov`
  keeps working on an `obs` without `taxon_key` (`taxa` is then empty).
- **[`declare_measurement_fields()`](https://calcofi.io/calcofi4db/reference/declare_measurement_fields.md)**
  — the counterpart of
  [`declare_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/declare_measurement_bounds.md)
  for the two new descriptive columns of
  `metadata/measurement_type.csv`: sets `category` (checked against
  `metadata/category.csv` when `categories` is given) and `variable`
  (the cross-dataset crosswalk the explorer carried in
  `src/variables.ts`) on types that already exist, refuses an unknown
  type or a silent overwrite, and writes with `na = ""`.

## calcofi4db 3.24.0

### Browser-shaped release objects (CalCOFI Explorer plan D4 — Phase 1)

- [`build_sample_root()`](https://calcofi.io/calcofi4db/reference/build_sample_root.md)
  — one row per root sampling event with a dense, deterministic integer
  `root_id` (the join key the browser objects share) plus position,
  time, cruise, gear, seafloor.
- `build_obs_slim(con, realm, qual_ok_sql, density_sql)` — `obs_bio` /
  `obs_env`: the realm of `obs` with `root_id`, `year`, `quarter`,
  `depth_bin`, the observation’s depth falling back to its sample’s and
  its root’s, `units`, `qual_ok`, the gear and effort of its own sample,
  the D8 `density_per_10m2` / `density_per_1000m3` / `effort_class`, and
  `hex7` — one `UBIGINT` H3 cell at res 7. The quality predicate and the
  density expression are passed in from calcofi4r
  (`cc_qual_ok_sql("o")`,
  [`cc_density_sql()`](https://calcofi.io/calcofi4r/reference/cc_density_sql.html))
  so there is one copy of each.
- [`h3_parent_sql()`](https://calcofi.io/calcofi4db/reference/h3_parent_sql.md)
  — an H3 parent as plain bit arithmetic, so a browser without the `h3`
  extension aggregates to res 3–6 from `hex7`; tested against
  `h3_cell_to_parent()`.
- [`build_sample_spatial()`](https://calcofi.io/calcofi4db/reference/build_sample_spatial.md)
  — exact per-root-sample polygon membership for every polygon layer of
  `spatial`, chunked per layer, duplicates refused; lines and points
  (maritime limits, ports) are skipped and reported.
- [`build_coverage()`](https://calcofi.io/calcofi4db/reference/build_coverage.md)
  — the coverage cube (dataset · dataset × station × year · dataset ×
  year · dataset × variable) behind the explorer’s first paint;
  deterministic, no wall clock.
- [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  registers `sample_root`, `obs_bio`, `obs_env` (partitioned by
  `measurement_type`) and `sample_spatial`.

## calcofi4db 3.23.3

- **Bug fix:**
  [`sample_seafloor()`](https://calcofi.io/calcofi4db/reference/sample_seafloor.md)
  stamped some samples twice — it collapsed positions with
  [`unique()`](https://rdrr.io/r/base/unique.html) (double comparison)
  but joined them back with
  [`merge()`](https://rdrr.io/r/base/merge.html) (character comparison,
  15 significant digits), so two positions differing past the 15th digit
  both matched every sample at either. v2026.08.25 released `sample`
  with 4,855 `sample_key`s twice (bottle 3,345, site 133, cast 150,
  underway 13) and 76,320 `obs` rows join twice through them. The
  mapping is now an exact index and the function errors on any
  duplicated key.
- New `check_core_pk_unique(con, tables)`: fails unless every core table
  is unique on its
  [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  primary key — the release gate that was missing (the `validate` chunk
  only warned on `ship`/`cruise`).

## calcofi4db 3.23.2

- [`build_release_catalog()`](https://calcofi.io/calcofi4db/reference/build_release_catalog.md):
  a partitioned table’s `compat_path` is its hive directory
  (`…/{table}/`), taken from a partition row — it was derived from the
  first object, which for `obs` is a partition file (giving the
  partition’s own directory) or the single-file twin. Every object now
  records its own `compat_path` (canonical layout), so redirects and
  verification never reconstruct legacy paths.

## calcofi4db 3.23.1

- [`get_duckdb_con()`](https://calcofi.io/calcofi4db/reference/get_duckdb_con.md)
  creates `tempdir()/duckdb/temp` before connecting: the duckdb R
  package sets `temp_directory` there without creating the parent, so
  the first query that spilled to disk failed with
  `Failed to create directory … No such file or directory`
  (release_database.qmd `core_tables` under memory pressure).

## calcofi4db 3.23.0

- New
  [`build_versions_json()`](https://calcofi.io/calcofi4db/reference/build_versions_json.md):
  discovers every `{prefix}/{version}/catalog.json` and returns the
  `versions.json` records, now carrying the archive-policy fields
  `consolidated` (from `metadata/release_policy.yml`) and `retired`
  (`{retired_utc, to, reason}` from a version’s `retired.json`). Called
  by both `release_database.qmd` and `scripts/thin_releases.R`, so a
  release re-run cannot drop them.
- New
  [`thin_plan()`](https://calcofi.io/calcofi4db/reference/thin_plan.md):
  the pure archive-thinning policy — keep consolidated versions, the
  promoted version and its predecessor (`keep_latest`), never a version
  newer than the promoted one; every other version is retired *to* the
  nearest kept version at or after it.

## calcofi4db 3.22.1

- [`read_promoted_release()`](https://calcofi.io/calcofi4db/reference/read_promoted_release.md),
  [`check_release_complete()`](https://calcofi.io/calcofi4db/reference/check_release_complete.md),
  [`promote_release()`](https://calcofi.io/calcofi4db/reference/promote_release.md)
  take a `prefix` (default `ducklake/releases`) so a staging release can
  be cut and promoted under a scratch prefix.

## calcofi4db 3.22.0

### Release tables are content-addressed, and written deterministically

Between v2026.08.14 and v2026.08.25 only 52 MB of 2.09 GB was
byte-identical — tables whose row counts had not changed still differed
byte-for-byte — because the release `COPY`s carried no total order and
ran multi-threaded. Measured: a total `ORDER BY` alone is **not**
deterministic at default threads; with a single writer thread it is
(obs, 26M rows: 18.6 s vs 6.4 s).

- **`export_release_parquet(con, table, path, order_by, partition_by)`**
  — the one writer every released table goes through: `ORDER BY` a
  unique key (refused otherwise), `SET threads = 1`, pinned writer
  options (`CC_PARQUET_WRITER`: zstd, row group 122,880, parquet V1),
  provenance columns (`_source_*`, `_ingested_at`) stripped —
  `_ingested_at` changed on every ingest and would have defeated the
  identity below.
  [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  is the registry of sort/partition keys.
- **[`release_objects()`](https://calcofi.io/calcofi4db/reference/release_objects.md)**
  — per object: bytes, `sha256`, `content_hash` (the order-independent
  row signature already used at ingest, per table or per partition) and
  `since`, the first release that carried that content.
- **[`freeze_plan()`](https://calcofi.io/calcofi4db/reference/freeze_plan.md)**
  — decides `upload` / `copy` (compat layout: server-side copy from the
  previous release) / `exists` (canonical layout: the content-addressed
  object is already there).
  **[`upload_release_objects()`](https://calcofi.io/calcofi4db/reference/upload_release_objects.md)**
  executes it, with `dry_run`.
  **[`canonical_path()`](https://calcofi.io/calcofi4db/reference/canonical_path.md)**
  names `ducklake/tables/{table}/{hash}/…`.
- **[`build_release_catalog()`](https://calcofi.io/calcofi4db/reference/build_release_catalog.md)**
  — `catalog.json` keeps `name/rows/partitioned/ supplemental` and adds
  `content_hash`, `bytes`, `objects[]` (`path`, `bytes`, `sha256`,
  `content_hash`, `since`, partition) plus `layout` and `writer`.

Layout `compat` keeps every URL consumers use today; `canonical` is the
content-addressed store the plan of 2026-08-25 migrates them to.

## calcofi4db 3.21.0

### The database has a NEWS file, and a release cannot ship without its entry

`RELEASE_NOTES.md` was a [`paste0()`](https://rdrr.io/r/base/paste.html)
template in `release_database.qmd`: ~55 of its 65 lines were a string
literal that still listed four datasets (sixteen shipped) and tables
retired months earlier; a diff between two versions was row counts and
the version string. What changed and why lived only in commit subjects,
the package NEWS files and a session log.

- **`RELEASES.md`** (workflows root) is the database’s NEWS file: one
  `# vX (date)` section per release, newest first, `# Unreleased`
  collecting changes until the next cut; uploaded verbatim to
  `ducklake/releases/RELEASES.md`.
- **[`release_notes_sections()`](https://calcofi.io/calcofi4db/reference/release_notes_sections.md)
  / `release_notes_section(md, version)`** — parse it; a range heading
  (`# v2026.08.04 – v2026.08.06`) documents each version it spans.
- **`promote_unreleased(md, version, date)`** — renames a non-empty
  `# Unreleased` to the release and inserts a fresh one; **errors** when
  it is empty and no section exists (the release notebook calls it
  before the freeze, so a release with nothing to say about itself is
  refused, as the packages refuse a version bump without NEWS).
- **[`render_release_notes()`](https://calcofi.io/calcofi4db/reference/render_release_notes.md)**
  — a version’s `RELEASE_NOTES.md` = its narrative section + a generated
  appendix (tables/rows, datasets, validation result, package versions,
  access snippets). Byte-stable for identical inputs.
- **`publish_release_notes(version, releases_md, dir_releases, bucket)`**
  — renders from the local sidecars and re-uploads `RELEASE_NOTES.md` +
  `RELEASES.md` with `cache-control: no-cache`. Notes-only: safe for a
  promoted version and for the full backfill
  (`scripts/publish_release_notes.R --all`).

## calcofi4db 3.20.1

- [`resolve_cruise_key()`](https://calcofi.io/calcofi4db/reference/resolve_cruise_key.md)
  normalises the source designation before matching (trim, strip a
  trailing `.0`), so a `cruise_ym_col` the CSV reader typed as DOUBLE
  (`'195508.0'`) still resolves. On the first 3.20.0 bottle run 0 of
  5,408 unspanned casts took the source step for exactly this reason,
  and 5508BD stayed split.

## calcofi4db 3.20.0

### `cruise_key` is the cruise’s designated month, not the event’s month

[`derive_cruise_key_on_casts()`](https://calcofi.io/calcofi4db/reference/derive_cruise_key_on_casts.md)
built `YYYY-MM` from each cast’s own timestamp. A CalCOFI cruise
routinely straddles a calendar boundary (5508BD ran 7 Aug – 25 Sep 1955;
184 of the 664 bottle cruises span two months), so the September casts
of an August cruise were keyed `1955-09-31BD` — which is a **real**
ichthyo cruise, so no FK ever failed. v2026.08.14 released 664 source
bottle cruises as 799 keys, with 5,941 of 35,644 casts on a key their
own source disagrees with, and every consumer that counts or filters by
cruise counted them wrong. The seven ingests that key ship-name-matched
tows by `format(date, '%Y-%m')` (cufes, pic-zooplankton, euphausiids,
zoodb, zooscan, phyllosoma, picoplankton) have the same fault.

- **`add_cruise_date_span(con, event_sql)`** (new) — writes
  `date_min`/`date_max` onto the `cruise` reference from its own events
  (run in `ingest_swfsc_ichthyo.qmd`); reports cruises that spill
  outside their designated month and any same-ship overlap (0 across 691
  reference cruises).
- **`resolve_cruise_key(con, table_name, datetime_col, cruise_ym_col = NULL, …)`**
  (new) — resolves in order: the same-ship reference cruise whose
  observed span (± `tolerance_days`, default 3) contains the event; the
  source’s own YYYYMM designation; the event’s month. Records the
  winning step in `cruise_key_method`; `require_in_cruise = TRUE` for
  datasets that only join to known cruises. Errors, rather than silently
  regressing, when the `cruise` table has no spans.
- **[`derive_cruise_key_on_casts()`](https://calcofi.io/calcofi4db/reference/derive_cruise_key_on_casts.md)**
  gains `cruise_ym_col` / `tolerance_days` and delegates its key step to
  [`resolve_cruise_key()`](https://calcofi.io/calcofi4db/reference/resolve_cruise_key.md);
  returns `key_stats`.

The reference wins when two sources disagree on a designation (ichthyo
calls the 9 Feb – 29 Mar 1984 Jordan cruise 8403, the bottle database
8402): every dataset joins to the reference, so agreeing with it is what
makes the join mean anything.

### Depth is a coordinate, and nothing bounded it

`valid_min`/`valid_max` bound a **value**. v2026.08.14 shipped a CTD
cast with scans at 14,671 m over a 101 m seafloor:
[`drop_out_of_bounds()`](https://calcofi.io/calcofi4db/reference/drop_out_of_bounds.md)
deleted the 17,964 dbar `pressure` value and left the depth derived from
it, because a coordinate column is invisible to it.

- **`CC_DEPTH_MAX_M`** (6,500 m; matches the `pressure` ceiling) and
  **`check_depth_bounds(con, tbls, depth_cols, …)`** — NaN / negative /
  over the ceiling per (table, dataset, column). A non-`ok` row is an
  error.
- **`sample_seafloor(con, gebco_tif)`** — bilinear GEBCO depth (positive
  down, land 0, off-raster NA — the
  [`calcofi4r::cc_bathy_depth()`](https://calcofi.io/calcofi4r/reference/cc_bathy_depth.html)
  convention) plus the deepest cell in the 3x3 neighbourhood, at every
  sample position.
- **`add_sample_seafloor(con, gebco_tif)`** — stamps `seafloor_depth_m`
  onto `sample` (recreates the table: DuckDB cannot `UPDATE` beside a
  CRS-tagged `geom`).
- **`check_depth_vs_seafloor(con, seafloor, tolerance_m = 10)`** — the
  deepest depth attributed to each root sample (own, descendants’,
  observations’) against the neighbourhood-deepest cell + tolerance;
  positions off the raster are `unknown`, not findings. Measured at
  v2026.08.14: 695 of 412,640 root samples, one absurd and the rest
  within 1.2 km on slopes and canyons with minute-rounded 1949–1975
  positions — so this one **reports and ratchets**, it does not delete.

## calcofi4db 3.19.0

### Vernacular names: `ensure_taxon_common()` / `apply_taxon_common()`

`common_name` reached the release from a dataset’s **own vocabulary**
and nowhere else — the ichthyo species list, the bird/mammal list. Every
taxon resolved through `measurement_taxon.csv` / `taxon_override.csv`
instead arrived with a scientific name and nothing to call it: **1,208
of v2026.08.14’s 2,125 taxa, 57%**. `worms:440388` *Metacarcinus
magister* was one of them, which is how a missing “Dungeness crab” in
db-viz-hex surfaced the whole gap.

WoRMS has the names but **will not choose between them**. Its vernacular
endpoint returns an unordered bag with no `isPreferredName` flag through
`worrms`, so the crab comes back as four equally-weighted English
strings:

``` R
Californian crab | Dungeness crab | Dungeness rock crab | Pacific crab
```

Every automatic rule picks wrong here. Alphabetical-first gives
*Californian crab*, longest gives *Dungeness rock crab*, shortest gives
*Pacific crab*. The name a reader expects is the second, and nothing in
the payload says so.

So: **fetch always, choose only when there is nothing to choose.**

- **one** English name — taken automatically, since that is not a
  choice;
- **two or more** — `common_name` is left EMPTY, all candidates are
  recorded in `candidates_en`, and a human picks by editing that one
  cell;
- **none** — cached with `n_candidates_en = 0` so it is not re-queried
  forever.

`metadata/taxon_common.csv` is both the generated cache and the place
the selection is made. A re-run never overwrites a non-empty
`common_name`, so a hand-picked value is permanent even under
`refresh = TRUE`. An unfilled cell publishes no common name — the honest
state, never a guess dressed as data.

**Applied centrally, not per ingest.** `release_database.qmd` merges the
per-dataset taxon shards rather than rebuilding them, so
[`apply_taxon_common()`](https://calcofi.io/calcofi4db/reference/apply_taxon_common.md)
fills the merged table once. That is both cheaper (no re-run of the 10
taxa-emitting ingests) and impossible to drift across shards — the same
reasoning as `dataset` and the observed coverage columns. **A dataset’s
own common name always wins**: it is the name the provider publishes,
and overwriting it from WoRMS would rename their data under them.

Warm the registry with `scripts/warm_taxon_common.R` in the workflows
repo.

## calcofi4db 3.18.0

### Promotion guards: `promote_release()`, `check_release_complete()`, `read_promoted_release()`

On 2026-08-14 `latest.txt` was promoted to a release with no
`catalog.json`, and every consumer resolving through `latest` got a 404
for an hour while the query suite showed 28/28. Two independent defects,
both now fixed at the source.

**A green suite is not sufficient to promote.** `release_database.qmd`
died at `upload_frozen` with the parquet uploaded and the JSON sidecars
not. `test_release.qmd` then passed 28/28 against that parquet —
correctly, the data was fine — and moved the pointer. The queries test
the DATA; they never open the catalog, so they cannot see whether the
release is READABLE. Those are different questions and only the first
was being asked.
[`promote_release()`](https://calcofi.io/calcofi4db/reference/promote_release.md)
now answers the second first, refusing to move the pointer unless
`catalog.json`, `metadata.json` and `relationships.json` are all
present.

**`latest.txt` was read over a CDN-cached URL.** The object carried no
`Cache-Control`, so it inherited the 1-hour public default. The rollback
took an hour to reach consumers, and `release_database.qmd`’s republish
guard — reading that same URL — false-fired on the re-cut. That
direction is harmless; the mirror image is not. For an hour after any
promotion the cache still shows the *previous* version, so the guard
concludes `latest.txt` points elsewhere and permits a run to overwrite
the release consumers are actively reading — the exact thing it exists
to prevent. A guard that fails open for an hour after every promotion is
worse than none, because it reads as protection.
[`read_promoted_release()`](https://calcofi.io/calcofi4db/reference/read_promoted_release.md)
reads through the authenticated API, which is never cached, and
[`promote_release()`](https://calcofi.io/calcofi4db/reference/promote_release.md)
writes the object with `Cache-Control: no-cache, max-age=0` so future
changes propagate immediately.

Setting the header after the fact does not help — the edge has already
cached the response with the old header and serves it until that entry
expires, which is why the manual rollback stayed invisible for an hour.

Three call sites move onto these: `test_release.qmd` (promotion),
`release_database.qmd` (republish guard) and `deploy_consumers.qmd`. The
last was a latent instance of the same bug found while fixing the others
— it runs seconds after promotion, squarely inside the stale window, so
it would have deployed consumers against the release just replaced,
silently.

## calcofi4db 3.17.0

### `check_cruise_coverage(effort_only_types =)`

Some `sample` rows are an **inventory rather than an analyzed event**,
and the silent-loss guard reads their absence of observations as loss.

`cdfw_dungeness-crab` is the case: its 310 `subsample` rows are
lab-examined aliquots and every one yields `obs` (310/310), while its
2,011 `tow` rows are a 60-year sorting log recording which archived jars
*exist*. Only 216 were ever examined; 14 cruises consist of nothing but
unexamined jars.

``` R
check_cruise_coverage(con, effort_only_types = c("cdfw_dungeness-crab" = "tow"))
```

Exempted rows drop out before anything is counted, so a cruise made only
of them is not a finding, while the same dataset’s observing sample
types stay held to the full standard. The pair list is
`(dataset_key, sample_type)`, not two `IN` clauses — `tow` is an
observing type for the net-tow ingests, and exempting it globally would
silence them.

**`release_database.qmd` does not use this yet**, and that is deliberate
rather than an oversight: it absorbs the same 14 cruises through the
existing `ORPHAN_CRUISES_MAX` ratchet, which is the idiom that file
already uses for `swfsc_cufes` and `cce-lter_euphausiids` — the same
“effort recorded without counts” shape. The two differ in one respect
worth weighing before switching: a ratchet of 14 will also absorb a
*genuine* loss of up to 14 cruises in that dataset, indefinitely,
whereas the exemption removes only the inventory rows and leaves real
loss detectable at 1. Switch if that matters more than idiom
consistency.

## calcofi4db 3.16.1

### `append_obs()`: a position is a pair

If either coordinate is missing after the NaN/Inf normalisation, both
are set to NULL. A latitude with no longitude is not a place — it
produces no `hex_id` and no `grid_key`, so it reaches no spatial
consumer, and it implies we know roughly where something was when we do
not. `v2026.08.11` published 1,376 such rows, all `calcofi_mets`, from
sources carrying a real latitude beside a NaN longitude at both ends of
a segment.

Enforced in the package rather than in each notebook, for the same
reason the NaN rule is: it then holds for every dataset, present and
future. `ingest_swfsc_cufes.qmd` resolves its own pair earlier — when
choosing which end of the segment to take — and this is the backstop for
everyone who does not.

## calcofi4db 3.16.0

### `cc_station_regions()` — region polygons from a station-membership list

A dataset that pools its samples across a named set of stations before
measuring gives us membership, not position. `calcofi_phytoplankton` is
the only one in the release: 409 samples at **4 invented centroids**, no
`site_key`, no `grid_key`, and 159,804 observations carrying a lat/lon
we made up (workflows#76, Q01).

`cc_station_regions(x, group, line, station)` turns the membership list
into one polygon per region. The obvious construction — a convex hull
per region — fails on the real Venrick lists in three ways, each of them
silent:

- **A collinear region has no hull.** SE’s four stations are all on line
  93.3, so its hull is a 73 km2 slab. It looks like a region and is a
  line.
- **Interleaved regions overlap.** NE and Alley claim 19.8 km2 of the
  same water.
- **Hulls do not tile.** 44,616 km2 of the pooled domain — a third of it
  — belongs to no region, so a point-in-polygon lookup there returns
  nothing.

So it partitions instead: every station claims the water nearest to it,
the cells are clipped to the convex hull of *all* the stations, then
dissolved by region. The four Venrick regions come out tiling their
domain exactly — no overlap, no gaps — and each as ONE connected piece,
which is the part a union of member grid cells cannot do: only 2 of NE’s
5 stations have a grid cell and those two are not adjacent.

Two choices worth knowing about, because both are load-bearing:

- **The outer boundary is the station hull, not a padded one.** The
  pooling says nothing about water beyond the outermost station
  occupied, and padding it outward would be inventing extent.
- **`longitude`/`latitude` is `st_point_on_surface()`, not a centroid.**
  These regions are concave — Alley wraps around NE — so a centroid can
  land in the neighbour and map the region onto the wrong water.

Land is not erased: the geometry says where the sampling was, and
subtracting a coastline would bind released polygons to one coastline
vintage. Erase at render time if a map needs it.

Positions come from
\[[`cc_calcofi_to_lonlat()`](https://calcofi.io/calcofi4db/reference/cc_calcofi_to_lonlat.md)\],
so all 34 declared stations place. Six of them — 83.41, 83.51, 90.37,
77.51, 80.51, 90.53 — are intermediate inshore stations with no cell in
the regularized grid, and a `grid` lookup drops them without an error.
Three of the six are NE’s, the region closest to shore where the
gradient this dataset exists to measure is steepest.

A station declared in two regions is an **error**, not something to
average: it would make the partition ill-defined, since every point it
owns belongs to both.

## calcofi4db 3.15.0

### Display metadata moves into the ingest front-matter

[`ingest_yaml_to_dataset_df()`](https://calcofi.io/calcofi4db/reference/ingest_yaml_to_dataset_df.md)
and the release `metadata.json` sidecar now carry three optional
`dataset_meta` fields — **`dataset_name_short`**, **`category`** and
**`color`** — so the consumer apps can stop hardcoding them.

Every app kept its own map keyed on `dataset_key`: db-viz-station had
`DATASET_META` (label/realm/colour) plus `DATASET_CATEGORY`, db-viz-hex
had `DATASET_LABELS`. A rename or a new dataset silently produced a grey
card labelled with the raw key, and a human had to notice — which is
exactly what happened when `cdfw_dungeness-crab` entered the release.

All three are optional and absent means absent, not empty-string: a
consumer falls back to `dataset_name`, then to the key, so a dataset
that declares none of them degrades instead of disappearing. The columns
are always emitted even when no dataset declares any, so a consumer can
`SELECT` them blindly rather than hitting a binder error.

`color` is deliberately separate from the existing `erd.color`. That one
is an ERD fill pastel and three datasets share `#bbe0f0` — harmless in a
diagram, fatal in a legend.

## calcofi4db 3.14.0

### `cc_calcofi_to_lonlat()` / `cc_lonlat_to_calcofi()`

The CalCOFI station plan is a coordinate system, and PROJ ships it as
`+proj=calcofi` — so converting line/station to lon/lat is a
**projection**, not a lookup against `grid`. The difference matters: a
lookup only resolves stations present in the grid table, while the
transform resolves any line/station pair, including the historical
inshore stations and the Gulf of California and Baja lines the modern
pattern dropped.

Use it to recover a position for a row that records where it was in
CalCOFI terms but carries no lon/lat; `hex_id` and `grid_key` then
follow in the usual way, and the row stops being an ungridded remainder.

The inverse returns the CONTINUOUS position (90.7 is a real answer, not
a rounding error) — round deliberately at the call site if a station
label is what you want, rather than silently moving a sample onto a
station it was not taken at.

Scope, measured rather than assumed: across every ingest exactly **5
rows** carry line/station without a position (1 `cce-lter_euphausiids`,
4 `cdfw_dungeness-crab`), so this recovers almost nothing today. The
large position-less populations cannot use it — `calcofi_mets` 1207OS
publishes TSG-only files with no position and no station, `swfsc_cufes`
has no line/station columns at all, and `cce-lter_zoodb`’s 155 are
region-pooled with line/station genuinely NA.

## calcofi4db 3.13.1

### `append_obs()` normalises NaN/Inf coordinates to NULL

[`append_sample()`](https://calcofi.io/calcofi4db/reference/append_sample.md)
has done this since 3.4.2; the observation side never did, and it did
not show until 3.13.0 released ungridded observations. A NaN coordinate
cannot grid, so the old `WHERE grid_key IS NOT NULL` filter had been
hiding every one of them. Without it, 9,030 rows (9,016 `swfsc_cufes`,
14 `calcofi_mets`) reached a release carrying a “position” that produced
no `hex_id` — caught by `test_release`’s
`obs.hex_id present where lat/lng` contract, which withheld promotion.

`NaN` is not `NULL`: it survives `IS NOT NULL`, so it passes validation
and then poisons what follows — `h3_latlng_to_cell(NaN, NaN)` yields no
cell, `MAX(longitude)` becomes NaN for a whole dataset, and
`ST_Point(NaN, NaN)` makes `ST_Intersects` drop unrelated pairs at
different thread counts. NULL is the honest value: a real observation
with no known position, counted as such by
[`check_ungridded_obs()`](https://calcofi.io/calcofi4db/reference/check_ungridded_obs.md)’s
`n_no_position`.

The normalisation runs in an inner query so `hex_id` is computed from
the normalised values, rather than relying on DuckDB resolving a lateral
column alias over a source column of the same name.

## calcofi4db 3.13.0

### `obs` carries ungridded observations, and `check_ungridded_obs()` reports them

Every ingest’s core projection filtered `WHERE grid_key IS NOT NULL`, so
an observation whose event resolved no CalCOFI grid cell never reached
`obs` — while the `sample` arm kept the event. That asymmetry is how
four `calcofi_mets` cruises reached a release as 11,762 underway samples
with **zero** observations, their 1.7M measurements reachable only
through the supplemental table.

The exclusion also contradicted the pipeline’s own reasoning.
`obs_mets_full` was already deliberately gated on *a position* rather
than on `grid_key`, on the grounds that “a ship on transit is
legitimately outside the CalCOFI station grid”, and
`calcofi_phytoplankton` is region-pooled and has emitted ungridded `obs`
since it landed. The headline table now agrees with both: **no grid cell
is not a reason to delete an observation.**

It is a reason to ASK, which is what
[`check_ungridded_obs()`](https://calcofi.io/calcofi4db/reference/check_ungridded_obs.md)
is for. An ungridded observation is one of three things and the pipeline
cannot tell them apart:

- a genuinely off-grid position (transit, historical stations outside
  the modern pattern),
- a coarser spatial notion (region-pooled, no point at all), or
- **a coordinate error** — the sign-flipped `Longitude_W` that put five
  CalCOFI cruises in the Taiwan Strait was invisible *precisely because*
  being off-grid silently removed the rows.

So it returns per-dataset counts plus a `finding` sentence written to be
pasted into a `questions.csv` `context` cell, and separates
`n_no_position` (ungridded AND no lat/lon at all) from merely off-grid,
because that is the distinction a provider needs in order to answer.

## calcofi4db 3.12.0

### `check_cruise_coverage()` — the cruise that leaves `obs` and keeps its samples

Release `v2026.08.08` shipped 10 `calcofi_ctd-cast` cruises that had
lost **every one of their 874,000 observations** while keeping all 1,186
of their casts. The CTD transects app went from 142 cruises to 132
overnight; nothing in the pipeline said a word.

Nothing was going to. PK/FK validation runs child -\> parent, so every
`obs` row that remained still had a parent cast — and a parent with **no
children** violates no constraint. The bounds backstop only inspects
`obs`, which these cruises had entirely left. There was no check
anywhere that looked at the parent side.

`check_cruise_coverage(con)` is that check: one row per `dataset_key`
with `cruises`, `cruises_no_obs` and `orphan_samples`, halting when a
dataset exceeds its allowance. Three things it gets right that a first
cut would not:

- **The grain is the cruise, not the sample.** A CTD `sample` row is one
  physical cast *per direction* while `obs` keeps one direction, so
  ~half of `calcofi_ctd-cast`’s cast rows legitimately carry no
  observations. A per-sample assertion is wrong on arrival; a whole
  cruise with none never is.
- **It joins through `sample_key`, never `obs.cruise_key`.** That
  denormalized column is NULL on 59,274 `swfsc_cufes` rows and 14,170
  euphausiid ones, which would invent orphans that do not exist.
- **A dataset emitting no observations at all is exempt.**
  `sio_pic-zooplankton` is a net-tow registry whose biovolumes are
  pending from the provider, so `sample`-only is its designed state —
  587 cruises that must not fail. The rule is relative (“if a dataset
  contributes observations, every one of its cruises must”), so it needs
  no allowlist to say so.

`max_orphan_cruises` takes a named per-dataset vector so the release can
ratchet a documented backlog while a *new* orphan still fails; an ingest
that knows its own correct answer passes `0`.

## calcofi4db 3.11.0

### `build_targets_list()` refuses a directory `output:`

Every pipeline target is `format = "file"`, so `targets` hashes whatever
path the command returns. If that path is a **directory**, anything
later written underneath it — by a downstream target, or by hand — moves
the hash and leaves the owning target reported outdated forever.

`release_database` shipped in that state: it declared `data/releases`,
and `test_release` writes `data/releases/{version}/test_results.json`.
On v2026.08.08 the release’s own files landed 16:46-17:06 and
`test_results.json` at 17:08:47, so the target went stale the moment the
pipeline finished, and every subsequent
[`tar_make()`](https://docs.ropensci.org/targets/reference/tar_make.html)
on it or anything downstream re-ran a ~40 minute freeze and a multi-GB
re-upload of an already-promoted release.

`check_nested_outputs()` now fails the build on any directory `output:`,
and on one declared output nested inside another. Worth knowing why it
checks what it checks: `test_release` declares
`_output/test_release.html` and writes into `data/releases` as a **side
effect**, so no comparison of the `output:` fields could ever have
related the two — a first cut that only compared declared paths passed
the real broken configuration. What *is* statically visible is that a
target claimed a directory at all, and that is what is enforced.

The fix for such a target is a single small file it alone writes — for
the release, `data/releases/_release_stamp.json` carrying the version
and a digest of the frozen catalog, deterministic so a no-op re-run does
not cascade.

## calcofi4db 3.10.0

### `declare_measurement_bounds()` — put a bound on a type that already exists

[`register_measurement_types()`](https://calcofi.io/calcofi4db/reference/register_measurement_types.md)
only ever *appends*, by design, so an ingest cannot silently rewrite a
type another dataset depends on. That left no way to do the thing the
bounds convention asks for most often: declare `valid_min`/`valid_max`
on a type that is **already registered without one** — which was all 73
unbounded types. “Declare it with
[`register_measurement_types()`](https://calcofi.io/calcofi4db/reference/register_measurement_types.md)”
was advice that could not be followed.

[`declare_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/declare_measurement_bounds.md)
is the narrow counterpart: it touches only the four bound columns, only
on rows that already exist, and errors on an unknown `measurement_type`
rather than inserting a bound-carrying orphan no observation would ever
match. Re-declaring the same value is a no-op, so a re-run stays
idempotent; changing an already-declared bound requires
`overwrite = TRUE`, because an agreed bound is a commitment to a
provider and not something an ingest should move as a side effect.

### Declared measurement bounds are checked, by every dataset

`metadata/measurement_type.csv` has carried `valid_min` / `valid_max`
since the CTD registry was built. They were emitted as netCDF variable
attributes and shown on the schema site, which made them look enforced;
nothing compared a value to them. v2026.08.07 shipped ~31k impossible
CTD values as a result (pH to -10, `oxygen_ml_l_1` to -79.5,
`temperature_ave` to -47.6), and the fix landed as inline SQL in one
notebook.

New, and called by every ingest plus `release_database.qmd`:

- **[`check_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/check_measurement_bounds.md)**
  — compares a long-format measurement table against the registry and
  returns a per-type tally. Read-only. Works on a per-dataset
  `{dataset}_measurement`, on `obs`, or on `sample_measurement`; takes
  the registry as a data.frame, a path, or the `measurement_type` table
  in the connection.
- **[`bounds_datatable()`](https://calcofi.io/calcofi4db/reference/bounds_datatable.md)**
  — the standard render, with `status` coloured.
- **[`drop_out_of_bounds()`](https://calcofi.io/calcofi4db/reference/drop_out_of_bounds.md)**
  — the enforcement, deliberately a *separate* call so a bound must be
  agreed before it is allowed to delete data.

Three things the check does that the inline version did not:

- **Reports `undeclared` types as findings.** The bigger problem was
  never “bounds declared and unchecked” — it was bounds not declared at
  all. At v2026.08.07, 73 of 98 (dataset, `measurement_type`) pairs in
  `obs` and 17.6M of 26.3M rows (67%) had neither bound, and only
  `calcofi_ctd-cast` had more than one. A violations-only report on that
  data reads as clean. The `finding` column is prose ready to paste into
  a `questions.csv` `context` cell, so an unanswerable range becomes a
  provider question rather than a silent gap.
- **Supports one-sided bounds.** `valid_min = 0` with no ceiling is the
  useful declaration for counts, abundances and biomasses — agreeable
  without knowing the maximum, and it is what catches a negative
  sentinel. The inline version required both bounds and skipped the type
  otherwise.
- **Splits `n_low` / `n_high`.** Too-low and too-high usually have
  different causes (an unconverted sentinel vs a scaling error).

Applied to the released `obs`, this immediately found a live defect the
CTD-only guard could not see: `calcofi_mets.sw_ph` holds 494 values
(16.6% of the type) at `-99`, outside its declared 6..9 — an unconverted
sentinel, with the bound present and unread since the type was
registered.

Counts are returned as `double`, not `integer`: `obs_ctd_full` is ~216M
rows and [`as.integer()`](https://rdrr.io/r/base/integer.html) goes
`NA`-with-a-warning past 2^31, which would blank a real violation count
on the largest table.

[`check_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/check_measurement_bounds.md)
also takes an optional `depth_col` to enforce `valid_depth_min_m` /
`valid_depth_max_m` — the depth over which a type is *defined* — so a
value emitted where the registry says the type does not exist is a
finding rather than data.

## calcofi4db 3.9.3

### `qc_run_rule()` skips cleanly when a scope value is absent in any of its forms

A cruise-scoped rule guards on whether a `cruise_key` was supplied, via
`scope_values$cruise_key %||% ""`. `%||%` only replaces `NULL`, and a
scope value goes missing in more ways than that: a caller whose “which
cruise?” query returned no rows passes `character(0)`, and one whose
lookup missed passes `NA`.

Both reached [`nzchar()`](https://rdrr.io/r/base/nchar.html).
`character(0)` yields `logical(0)`, which makes `&&` evaluate to `NA`;
`NA` yields `NA` directly. Either way the guard hit `if (NA)` and
stopped with **“missing value where TRUE/FALSE needed”** — thrown from
inside a rule loop, naming neither the rule nor the cruise.

It now treats a zero-length, `NA`, or empty `cruise_key` as “no cruise
given” and skips, which is what the guard was for.

Worth recording how it surfaced: the CTD ingest scopes its profile rules
to the cruise with the most out-of-range values. Once the two-sensor
average repair and the bounds guard landed there were **no**
out-of-range values anywhere, so that query returned nothing — and the
render aborted precisely because the data had become clean. A guard that
fails when its subject disappears is worse than no guard, because the
failure looks like a bug in whatever ran last.

## calcofi4db 3.9.2

### A dropped object no longer costs the whole ingest

[`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
retries its parallel `rsync` (default 3 attempts, 15s/30s backoff, via
the new `gcs_retries`). rsync compares before it transfers, so a retry
re-sends only what is missing — a transient network failure should cost
the remaining bytes, not the hours of compute that produced them.

It cost the hours: ctd-cast’s 3.2 GB mirror crawled at 540 kiB/s,
dropped one object near the end, and took a 2 h 45 m ingest down at its
final step with every table already written correctly. The identical
command run by hand succeeded a minute later at 3.6 MiB/s.

The failure message was also unusable. It reported `tail(out, 20)` of a
log whose last twenty lines are all successful `Copying ...` entries, so
the actual cause had scrolled past — the error showed nothing but
successes. It now reports the lines that are *not* routine progress.

## calcofi4db 3.9.1

### sync_to_gcs() no longer dies on its own sidecar guard

3.9.0 added an `--exclude ^<name>$` per sidecar so that
`--delete-unmatched-destination-objects` could not delete a release’s
schema record. The escape it built that pattern with used R’s default
TRE engine, which reads the [`{}`](https://rdrr.io/r/base/Paren.html)
inside the character class as an interval quantifier and rejects the
whole pattern: **every** ingest aborted at the upload step with “invalid
regular expression … reason ‘Invalid contents of {}’” — after an hour or
more of successful work, with parquet already written.

The escape is now `re_escape()`, an internal helper using `perl = TRUE`,
where `{`, `}`, `[` and `]` are literal inside a character class.
Reordering the class so `]` comes first — the usual TRE workaround —
does not help; TRE then reads `[][` as a collating element and fails
differently. Regression-tested in `test-cloud.R`, including an assertion
that the old TRE form still errors, so the test cannot quietly become
vacuous.

## calcofi4db 3.9.0

### Coverage is measured, not asserted

[`observed_coverage()`](https://calcofi.io/calcofi4db/reference/observed_coverage.md)
derives each dataset’s real temporal and spatial extent from the
assembled core (`sample` + `obs`), replacing the `coverage_temporal` /
`coverage_spatial` strings each ingest hand-wrote into its
`calcofi.dataset_meta` YAML.
[`format_bbox()`](https://calcofi.io/calcofi4db/reference/format_bbox.md)
renders a bounding box the way a catalog writes one — unsigned
magnitudes with a hemisphere suffix, in geographic order
(`"29.8–37.8°N, 126.5–117.3°W"`), labelling both ends when a span
crosses the equator or prime meridian.

An asserted extent cannot help going stale: it is authored once and the
data grows underneath it. Checked against release `v2026.08.06`, **7 of
15 were wrong** — `cce-lter_zoodb` claimed coverage through 2021-05 when
its data ends 2015-04, `calcofi_phyllosoma` stopped a year short of its
own rows, and three said `"present"` while in fact stalling in 2019,
2022 and 2023.

Two things the implementation is deliberate about:

- **`NaN` is not `NULL`.** A `NaN` coordinate survives `IS NOT NULL` and
  [`min()`](https://rdrr.io/r/base/Extremes.html)/[`max()`](https://rdrr.io/r/base/Extremes.html)
  propagate it, so one poisoned row would blow a dataset’s whole
  bounding box out to `NaN` with every nullity check still passing. The
  filter is `isfinite()`.
- **The halves are measured independently.** `calcofi_phytoplankton` is
  region-pooled: real coordinates, no `datetime` anywhere. It measures
  spatially and returns `NA` temporally rather than inventing a range,
  so a caller can fall back to a declared value for that half alone.

### netCDF no longer asserts a license nobody confirmed

[`nc_global_atts()`](https://calcofi.io/calcofi4db/reference/nc_global_atts.md)
defaulted `license` to `"CC-BY 4.0"`. Only two ingests (`calcofi_dic`,
`sio_mesopelagic-fish`) ever declared a license, so the other 14
published netCDFs claiming terms for other people’s data on no authority
at all. An undeclared license now **omits the attribute** — the same
rule `valid_min`/`valid_max` already followed, and for the same reason:
a plausible default is indistinguishable from a real one downstream.

### Bulk parquet stages outside the repo

[`cc_stage_dir()`](https://calcofi.io/calcofi4db/reference/cc_stage_dir.md)
/
[`cc_stage_path()`](https://calcofi.io/calcofi4db/reference/cc_stage_path.md)
resolve a local staging root from `CALCOFI_STAGE_DIR`, defaulting to
`~/_big/calcofi`. An ingest’s output now splits across two roots:

- **bulk parquet** → the staging root, on its way to `gs://calcofi-db/`;
- **JSON sidecars** (`manifest.json`, `metadata.json`,
  `relationships.json`) → the repo, where they are small, diffable, and
  reviewable.

24 GB of parquet sat inside a git working tree, which forced a blanket
ignore rule that swept the sidecars out of version control as collateral
— the schema and provenance record for every dataset was untracked.

- [`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)
  gains `parquet_dir` (default: the staging root); `output_dir` now
  means the sidecar directory. Pass `parquet_dir = output_dir` to
  restore the old single-directory layout.
- [`write_spatial_manifest()`](https://calcofi.io/calcofi4db/reference/write_spatial_manifest.md)
  gains `output_dir` for the same split.
- [`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  gains `sidecar_dir`, so both roots mirror to one `gcs_prefix`.
  Sidecars are **exempted from `delete_stale`**: they are not under
  `local_dir`, so an unguarded `--delete-unmatched-destination-objects`
  would have deleted the release’s entire schema record on every sync.
- [`core_shard_paths()`](https://calcofi.io/calcofi4db/reference/core_shard_paths.md)
  /
  [`assemble_core_table()`](https://calcofi.io/calcofi4db/reference/assemble_core_table.md)
  /
  [`assemble_core()`](https://calcofi.io/calcofi4db/reference/assemble_core.md)
  default `parquet_dir` to the staging root and accept an absolute path
  (previously it was always pasted onto `root`).
- [`build_release_table_registry()`](https://calcofi.io/calcofi4db/reference/build_release_table_registry.md)
  gains `manifest_dir` alongside `parquet_dir`, which used to mean both
  the manifest location and the byte location.

**Manifest paths are now relative.** `files$path` recorded an absolute
path, so committing a manifest would bake one machine’s home directory
into the repo. Where the bytes live is a property of the environment,
not of the release.

## calcofi4db 3.8.0

### Every taxon gets its classification, not just the ones that were asked for

`.lineage_flat()` emitted one row per **requested** id, so a taxon that
entered the release only as somebody else’s lineage ancestor arrived
with a key, a name and a rank and **no classification at all**. In
v2026.08.06 that was 430 of `swfsc_ichthyo`’s 1,553 taxa at or below
family rank carrying neither `family` nor `kingdom`, and it was not an
ITIS quirk — 44% of ITIS ancestors and 34% of WoRMS ancestors alike. An
ancestor is a real taxon a consumer can select and roll up on; it should
not be a second-class row because of how it happened to be fetched.

It now emits **one row per distinct taxon across every chain**, with the
five headline ranks derived from that taxon’s own ancestors-or-self. No
API call is involved: every chain passing through a node already
contains its ancestors, so this is a re-read of data the cache holds.

Two details that matter:

- **The walk follows parent pointers, not row order.**
  [`fetch_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/fetch_taxon_lineage.md)
  sorts by `(authority, requested_id, taxonID)`, which destroys the
  root→self ordering the fetchers produce — so anything positional (like
  the old “the last row is the taxon itself”) was reading an arbitrary
  row. A single parent map is built across all chains and climbed level
  by level.
- **A deprecated requested id still gets a row.** ITIS answers 174553
  (*Puffinus griseus*) with 1255050 (*Ardenna grisea*), so no node
  matches what was asked for.
  [`ensure_taxon_xref()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_xref.md)
  normally re-keys onto the accepted id first, but cannot when `taxize`
  is unavailable; an alias row now points such a taxon at its chain’s
  leaf rather than letting it lose its classification.

Ranks above family correctly keep `family = NA` — a phylum has no family
— so coverage is asserted by rank position, not as a blanket non-NULL.

[`taxa_rank_reference()`](https://calcofi.io/calcofi4db/reference/taxa_rank_reference.md)
also gained **`Section` and `Subsection`**, which WoRMS nests *below*
Infraorder for decapods (Brachyura \> Eubrachyura \> Heterotremata \>
Cancroidea) rather than between order and family as in botany. They were
the last two ranks in the release with no `rank_order`; a new test
asserts the vocabulary covers every rank the shards actually carry,
since a rank it lacks releases as a silent NULL — which is exactly how
100% of ITIS taxa went unnoticed.

### Not fixed, deliberately

`gbif_id` and `ncbi_id` stay as they are. WoRMS rejects `type = "gbif"`
outright (HTTP 400) and returns no content for `ncbi` on the taxa we
carry, so there is no crosswalk to make; filling them would mean a third
authority’s API and a separate sweep. `ncbi_id`/`inat_id` remain
declared-but-NULL by design.

## calcofi4db 3.7.0

### `rank_order` for every taxon, not just one dataset’s

[`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md)
takes `rank_order` from a `taxa_rank` lookup in the connection. That
lookup was built in exactly one place — an inline vector inside
[`build_taxon_hierarchy()`](https://calcofi.io/calcofi4db/reference/build_taxon_hierarchy.md),
which only `swfsc_ichthyo` calls — so it existed in that one connection
and nowhere else, and the left join produced `NA` for everybody else. In
release v2026.08.06 that was **100% of ITIS-keyed taxa** (all 169: every
seabird and marine mammal) plus 252 WoRMS-keyed ones — 172 species, 83
genera and 49 families with no sortable rank, in a column whose entire
job is sorting a hierarchy.

New exported
**[`taxa_rank_reference()`](https://calcofi.io/calcofi4db/reference/taxa_rank_reference.md)**
is that vocabulary, promoted to the package and covering **both**
authorities. Eight ranks the release actually carries were missing from
the old vector — `Gigaclass`, `Infrakingdom`, `Megaclass`, `Parvphylum`,
`Phylum (Division)`, `Subphylum (Subdivision)`, `Subterclass`,
`Superdomain` — so those taxa had no `rank_order` even where the lookup
was present. WoRMS and ITIS do not share a rank set, and a vocabulary
derived from one of them cannot order the other.

- [`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md)
  now uses the connection’s `taxa_rank` where it has an answer and the
  package reference for the rest, so **no notebook changes**: every
  ingest gets `rank_order` by re-running.
- It also **dedups the lookup to one row per rank**. A rank carrying
  both an order and a NULL (which is what a partially-populated
  `taxa_rank` looks like) fans the left join out and silently doubles
  every taxon of that rank.
- [`build_taxon_hierarchy()`](https://calcofi.io/calcofi4db/reference/build_taxon_hierarchy.md)
  reads the same reference instead of its own copy.

### Lineage ancestors are no longer second-class

[`ensure_taxon_xref()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_xref.md)
runs *before*
[`ensure_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_lineage.md)
— it has to, so the lineage fetch asks about the accepted id rather than
the deprecated one — which means it only ever sees the dataset’s own
vocabulary. The ancestors are discovered afterwards, so nothing
cross-referenced them: 657 of 732 ancestor rows released with no
`itis_id` and 198 with no `taxonomic_status`, while every one of those
answers was already sitting in the xref cache.

[`ensure_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_lineage.md)
now tops up the staged `_taxon_xref` for the ancestors it just fetched
(new `xref_cache_csv` argument, defaulting to `taxon_xref.csv` beside
the lineage cache — the layout every ingest already uses, so again no
notebook change). Cached ids cost no API call.

`.apply_xref()` gained `rekey = FALSE` for this path: an ancestor’s key
comes from the classification chain it was fetched in, so its ids may be
*filled* but never *replaced* — swapping one would break the parent
links that chain just established.

## calcofi4db 3.6.0

### Taxa reach the release with BOTH authorities’ ids, and a status that is checked

[`taxon_key_of()`](https://calcofi.io/calcofi4db/reference/taxon_key_of.md)
keys birds on `itis:<TSN>` because WoRMS bird taxonomy lags — it still
calls these *Oceanodroma*, *Puffinus*, *Phalacrocorax*. That rule is
right and is unchanged. What was missing is that nothing ever populated
the `worms_id` **column** for those taxa, and the key authority and the
cross-reference columns are different questions. A consumer joining on
`worms_id` (`db-viz-hex::get_sp()`) therefore matched **zero rows for
every seabird and marine mammal**: 59,858 of the Farallon census’s
64,956 `obs` rows, 92.2% of the dataset, unreachable with no error
anywhere.

#### New: `fetch_taxon_xref()` / `ensure_taxon_xref()` (`R/xref.R`)

A cache-backed authority cross-reference, built on the same contract as
[`ensure_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_lineage.md):
it stages a `_taxon_xref` table that `.taxon_norm_sources()` reads, so
every builder picks it up and a re-run is free and offline.

- **ITIS TSN → WoRMS AphiaID** via
  `worrms::wm_record_by_external(type = "tsn")` — an *exact id
  crosswalk*, not a name match. 91 of the 92 Farallon bird TSNs resolve
  through it (the miss is a trinomial subspecies); 7 need
  `valid_AphiaID` synonym-following.
- **WoRMS AphiaID → ITIS TSN** via `wm_external()`, backfilling
  `itis_id` on the 753 `worms:`-keyed taxa that had none — including 34
  Farallon mammals whose source TSN the override registry was
  discarding. Batched 50 at a time (`wm_record()` and `wm_external_()`
  both take a vector), which turns ~2,000 sequential request pairs into
  ~40 calls; a chunk that errors falls back to one-at-a-time so a single
  bad id costs only itself.
- **name → AphiaID** via `wm_records_name()` as the last resort, for
  taxa carrying neither id.

Two invariants the module enforces: a **key** must be an *accepted* id,
so a deprecated one is re-keyed; a **cross-reference** is whatever the
authority links, stored verbatim.

#### New: `clean_taxon_name()`

Strips open-nomenclature and qualifier noise (`" sp."`, `" spp."`,
`" cf "`, `"indistinguished "`, parenthetical authorship, trailing
variant letters) so a source column header reaches WoRMS in a form it
can match. `"Bathophilus sp."` → `"Bathophilus"`; this is the whole
reason 6 `sio_mesopelagic-fish` taxa had no id. It generalizes the
hand-maintained `name_query` column that one dataset’s cache already
carried.

**The cleaned name is the lookup query only.** `ds_taxa_code` is left
verbatim — for mesopelagic fish the code *is* the spreadsheet header and
is the join key from `obs`, so rewriting it would orphan every
observation.

#### `taxon` gains `status_checked` and an append-only `notes`

`taxonomic_status` used to be the literal string `"accepted"`, stamped
by
[`ensure_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_lineage.md)
onto all 2,090 released taxa — including 28 whose ITIS TSN is
demonstrably deprecated, and override rows whose own note reads “WoRMS
status: unaccepted”. It is now **fetched**, and carries
`status_checked`: a status with no date is not a fact.

`notes` accumulates datestamped lines and is never rewritten, recording
how each id was resolved and any re-key, e.g.

    2026-08-05: worms_id 137202 via WoRMS TSN crosswalk (status accepted);
                itis:174553 deprecated in ITIS -> itis:1255050 (Ardenna grisea)

Both columns are additive; the dataset’s own original code and name
remain in `dataset_taxon`.

#### `taxon_override.csv` is now actually generic

The registry’s schema was always dataset-agnostic, but its
**`match_column` was never read anywhere in `R/`**: `.apply_overrides()`
was called from exactly two hardcoded sites passing a literal dataset
name and a literal match vector, so a row added for any of the other
five arms was parsed and then dropped without a word. Every arm now
consults it, dispatching on the declared `match_column`, and a row
naming an unknown `dataset_key` or a `match_column` the source does not
expose **errors** — a typo must fail the ingest, not vanish. Same
failure class as the unregistered-provider bug.

#### `.fetch_itis_chain()` follows `acceptedTSN`

ITIS returns *no* classification for a TSN it has deprecated, and an
empty result is indistinguishable from “no such taxon”. That is why 28
Farallon birds reached the release with no rank, no parent and no
classification at all. The fetcher now resolves to the accepted TSN and
retries, and `.lineage_flat()` falls back to the chain’s leaf when no
row matches the requested id.

#### New: `check_taxon_ids()`

Reports, per dataset, the taxa and observations with no `worms_id`, no
authority key, or no rank — and **fails** on a dataset-local `taxon_key`
that is not in an explicit `allow` list. The 19 genuinely non-taxonomic
classes (zooscan eggs/multiples/nauplii/others, phytoplankton
“other”/“undefined code”) are declared one key at a time, in the open,
so a *new* unresolved taxon can never hide among the known ones.

## calcofi4db 3.5.0

### `match_cruise_by_track()` recovers `cruise_key` from where the platform was

New exported helper (`R/spatial.R`, `@concept spatial`) that assigns
`cruise_key` to rows carrying a date and a position but no cruise FK, by
finding the nearest station occupation in a reference *track* — any
table of `cruise_key` + datetime + lon/lat, such as the `sample` shard
of an already-ingested dataset.

The motivating case is the bird/mammal census (workflows#74), whose
60,715 transects shipped with `cruise_key` NULL on every row — and
therefore on all 66,272 `obs` rows — because the source records a survey
label (`CAC1987_05`) rather than a cruise. Parsing year-month out of
that label is not good enough: it is ambiguous whenever several ships
sailed in one month (1998-10 had four), and it is simply wrong for a
survey that straddles a month boundary (`CAC2014_01` ran 2014-01-29 →
02-04 and belongs to `2014-02-3322`).

With `group_col` set the match is a **consensus** rather than a per-row
assignment: every row of a group votes with its own nearest-station
match, the modal `cruise_key` wins if it holds at least `min_share` of
the votes, and the winner is written to *all* rows of the group —
including rows too far from any station to have voted. One survey is one
cruise, so this is both more robust (a transect that strays near another
ship’s station cannot mis-assign itself) and higher-yield (32,599 voting
transects resolve all 60,010). A group whose vote is too split, or that
has no vote at all, is left NULL rather than guessed.

Notes on the implementation:

- Distance is the cosine-corrected equirectangular approximation, well
  under 1% error at the separations that matter and far cheaper than
  `ST_Distance_Sphere()` over the candidate join. Candidates are
  pre-filtered to a `max_km` bounding box, so an antipodal row can never
  become the “nearest” one — matching against the full release track
  produced exactly that, a 21,982 km match.
- `NaN`/`Inf` coordinates are excluded explicitly on both sides. They
  survive `IS NOT NULL`, so filtering on NULL alone is not enough
  (cf. 3.4.2).
- Only cruises present in the reference track can be assigned, so
  pointing `ref_tbl` at a track whose keys all exist in the `cruise`
  reference table guarantees the emitted FK resolves.

## calcofi4db 3.4.3

### `append_sample()` tags geometry EPSG:4326

`ST_Point()` alone tags `OGC:CRS84`, while `ST_Read()` over GeoJSON —
which is how `ingest_spatial.qmd` builds the polygon layers — tags
`EPSG:4326`. Both label the same WGS 84 lon/lat coordinates, but
**DuckDB refuses `ST_Intersects` across differing CRS tags**, so joining
`sample` to `spatial` errored outright rather than returning a wrong
answer.

`ST_SetCRS` relabels without transforming; nothing is reprojected.
EPSG:4326 is the conventional label, is what
[`calcofi4r::cc_tbl()`](https://calcofi.io/calcofi4r/reference/cc_tbl.html)
assigns to consumers, and is what the ingests already document.

`release_database.qmd` additionally normalises **every** geometry column
to EPSG:4326 immediately before the freeze, so the guarantee holds for
the release without re-running all 16 ingests, and a future ingest
minting geometry a third way cannot reintroduce the mismatch.

## calcofi4db 3.4.2

### `append_sample()` normalises non-finite coordinates

`NaN` is not `NULL`, and that difference shipped. A `NaN` latitude
survives an `IS NOT NULL` check, so it passed validation and reached
release v2026.08.02 — **1,590 rows** (`swfsc_cufes` 1,583,
`calcofi_mets` 7, all `sample_type = 'underway'`). Worse,
`ST_Point(NaN, NaN)` produces a real, non-NULL `GEOMETRY`, so
`WHERE geom IS NOT NULL` did not filter it either: any consumer doing a
spatial join silently carried a point that is nowhere. It also poisons
aggregates — a single `NaN` makes `MAX(longitude)` `NaN` for the entire
column, which is how it was found.

`NaN`/`Inf` latitude and longitude are now normalised to `NULL` before
the geometry is minted, so no geometry is created for them. Done here
rather than in each ingest because it fixes every dataset at once and
belongs where the geometry is created. Reported with a count rather than
silent — a coordinate quietly becoming `NULL` is its own kind of
surprise.

## calcofi4db 3.4.1

### `flag_invalid_rows()` no longer rewrites a file that did not change

Flagged-row CSVs are committed and reviewed in diffs, but `_ingested_at`
is stamped per row at read time, so re-running an ingest over unchanged
source data rewrote every row with a new timestamp.
`data/flagged/invalid_egg_stages.csv` churned the same 790 rows on every
run — noise that hides the diff that would matter.

The write is now skipped when the new rows match the file on disk apart
from `volatile_cols` (default `"_ingested_at"`; pass
[`character()`](https://rdrr.io/r/base/character.html) to force a
rewrite). The comparison is done on **character** values on both sides:
the on-disk copy has been through a CSV round trip and the in-memory
tibble has not, so a typed comparison would see integer `1` against the
string `"1"` and rewrite forever. Column order is normalised too.
`append = TRUE` never takes the skip path — it is additive by
definition.

Also writes with `na = ""`, for the reason the metadata registries do:
DuckDB’s `read_csv_auto` does not treat `"NA"` as NULL, so readr’s
default would ship a literal two-character value to anything reading
these files.

## calcofi4db 3.4.0

### `data_stage` on core `sample` — optional, trailing, opt-in

The source CTD files mark preliminary cruises **“for non-publication
use”** and warn that oxygen, nitrate and chlorophyll may change
significantly after post-cruise calibration.
`ingest_calcofi_ctd-cast.qmd` has always known which cruises are which,
and the released `sample` had nowhere to put it — so the caveat stopped
at the notebook (question `calcofi_ctd-cast_14`).

- **[`append_sample()`](https://calcofi.io/calcofi4db/reference/append_sample.md)
  now accepts 15** or\*\* 16 columns.\*\* The 16th, trailing, is
  `data_stage`; a 15-column arm gets `NULL`. `select_sql` is bound
  positionally and 16 ingests call it, so inserting the column into the
  contract would have broken all 16 at once — trailing and optional
  means only the dataset that has a meaningful stage changes, and the
  rest opt in later.
- A 14- or 17-column arm now fails with a named error rather than
  DuckDB’s “table function has N columns but M names were given”.
- `sample` gains `data_stage VARCHAR`. `.ensure_sample_schema()` also
  ALTERs an existing table, since each ingest’s wrangling DB survives
  across runs and `CREATE TABLE IF NOT EXISTS` alone would leave a
  pre-3.4.0 `sample` a column short.

Release assembly needed no change:
[`assemble_core_table()`](https://calcofi.io/calcofi4db/reference/assemble_core_table.md)
unions the shards `BY NAME`, so a shard written before this release
simply reads `NULL`.

### The provider-question registry gets one reader and one vocabulary

`metadata/{provider}/{dataset}/questions.csv` — 136 questions across 17
files — was read by each of the 16 ingest notebooks with its own
`read_csv()` + `arrange(factor(priority, …))` + `select(…)`. The level
vectors disagreed, so a status nobody listed sorted silently to the
bottom and was never seen again; `ingest_calcofi_mets.qmd` ranked by a
vector containing `"blocker"` and `"asked"`, neither of which is a
status. Four spellings of “done” and two of “normal” had accumulated.

- **[`read_questions()`](https://calcofi.io/calcofi4db/reference/read_questions.md)**
  — the one validated read. Strict (`na = ""`, everything character, so
  an id suffix of `01` is never retyped to `1`), checks the controlled
  vocabulary, and returns the questions ranked `blocker` → `low`. An
  unknown `status`/`priority`, a duplicate `label` or a missing column
  is an error naming the value, not a silent drop.
- **[`questions_datatable()`](https://calcofi.io/calcofi4db/reference/questions_datatable.md)**
  — the standard render every notebook now calls. Columns empty for
  every question are dropped, so a dataset with no answers yet does not
  show two blank columns.
- **[`question_statuses()`](https://calcofi.io/calcofi4db/reference/question_statuses.md)
  /
  [`question_priorities()`](https://calcofi.io/calcofi4db/reference/question_statuses.md)**
  — the vocabulary itself: `open | proposed | answered | wontfix` and
  `blocker | high | normal | low`.

**`proposed` is the new state and the point of the exercise**: we have
already built or reasoned an answer and want it *confirmed*.
`proposed_answer` carries it, so the provider approves a solution rather
than being handed a problem.

### The measurement registry can now state a depth range and a derivation

[`merge_metadata_json()`](https://calcofi.io/calcofi4db/reference/merge_metadata_json.md)
carries three more `measurement_type.csv` columns into the release
sidecar’s `measurement_types` block, alongside the existing
`valid_min`/`valid_max`:

- **`valid_depth_min_m` / `valid_depth_max_m`** — the depth range over
  which the type is *defined*. `est_chlorophyll_a_*` is computed by
  applying the fluorometer regression to 0–200 m alone, so a null at 300
  m is by construction, not missing data, and a completeness check had
  no way to know that.
- **`derivation`** — free text on how a derived type was produced. The
  CTD files publish every property three times (SBE-processed,
  `_CruiseCorr`, `_StaCorr`) and the suffix was the only thing
  distinguishing them.

Every one of these is **omitted** from the sidecar when the registry
cell is empty. An emitted `"valid_max": null` reads as “no upper bound”
— an assertion the registry never made.

## calcofi4db 3.3.0

### The QA/QC rule engine moves into the package

The engine that runs `workflows/metadata/qc_rules/` (`rules.csv` +
`sql/*.sql`) was a private copy inside `apps/ctd-qaqc/R/rules.R` while
it had one caller. It now has two — the app, and
`ingest_calcofi_ctd-cast.qmd`, which reports the condition of the data
it just published — so it lives here instead, with tests. Two copies of
a scientific rule is the same drift that the per-dataset core-projection
[`switch()`](https://rdrr.io/r/base/switch.html) arms produced.

- **[`qc_read_rules()`](https://calcofi.io/calcofi4db/reference/qc_read_rules.md)**
  — read a rule registry, attaching each rule’s SQL text and parsed
  `params`. Refuses a registry it cannot execute: an active rule with no
  `sql_file`, or one pointing at an absent file, errors at read time
  rather than becoming a rule that quietly checks nothing.
- **[`qc_run_rule()`](https://calcofi.io/calcofi4db/reference/qc_run_rule.md)
  /
  [`qc_run_all()`](https://calcofi.io/calcofi4db/reference/qc_run_all.md)**
  — execute rules. An unmet precondition (`requires_types` absent from
  `obs`, or a `scope = "cruise"` rule with no cruise) returns `skipped`,
  **never** a zero-row pass. A rule that reports green without having
  checked anything is worse than no rule.
- **[`qc_summarize()`](https://calcofi.io/calcofi4db/reference/qc_summarize.md)**
  — one row per rule with a `status` of `pass` / `flag` / `FAIL` /
  `ERROR` / `skip`.
- **[`qc_parse_params()`](https://calcofi.io/calcofi4db/reference/qc_parse_params.md)
  /
  [`qc_render_sql()`](https://calcofi.io/calcofi4db/reference/qc_render_sql.md)**
  — the `k=v;k=v` params cell and `{{placeholder}}` substitution. An
  unsupplied placeholder errors.
- **[`qc_stage_reference()`](https://calcofi.io/calcofi4db/reference/qc_stage_reference.md)**
  — stage the reference data the rules join against (`measurement_type`
  from the workflows registry, `measurement_qual`, the Access-master
  climatology/station tables, and a GEBCO-derived `sample_seafloor`)
  onto one connection. A missing input is left as a **missing table**,
  so its rules error rather than returning zero rows and reading as
  clean.

New `Suggests: terra` (only for `qc_stage_reference(gebco_tif = )`).

### Uploads: shipboard files -\> the core model

An uploaded cast can now be checked before it ever reaches a release.
The design principle that makes it cheap: every rule targets `obs` /
`sample`, so projecting a file into that shape runs the whole registry
unchanged.

- **[`read_ctd_upload()`](https://calcofi.io/calcofi4db/reference/read_ctd_upload.md)**
  — dispatches on extension: `.csv` (CalCOFI cast file), `.cnv`, `.asc`,
  `.btl`. `.hex` is **refused with its reason** — it is raw A/D counts
  and needs the `.xmlcon` calibration file, so any conversion without it
  would be invented numbers.
- **[`sbe_split_header()`](https://calcofi.io/calcofi4db/reference/sbe_split_header.md)**
  — the trap that makes `.asc` hard: the header is fixed-width and
  adjacent names run together (`Sbeox0ML/LSbeox0Mm/Kg`) in **179 of
  200** CalCOFI files, so a whitespace split mis-assigns every column
  after the collision. Names and numbers are right-aligned, so columns
  are cut at the data rows’ stop positions — and when the result is not
  self-consistent it **errors rather than guessing**, asking for the
  `.cnv` whose header is unambiguous. Measured: ~86% of `.asc` and ~47%
  of `.btl` read cleanly; the rest say why.
- **[`read_sbe_cnv()`](https://calcofi.io/calcofi4db/reference/read_sbe_cnv.md)
  /
  [`read_sbe_asc()`](https://calcofi.io/calcofi4db/reference/read_sbe_asc.md)
  /
  [`read_sbe_btl()`](https://calcofi.io/calcofi4db/reference/read_sbe_btl.md)
  /
  [`read_sbe_header()`](https://calcofi.io/calcofi4db/reference/read_sbe_header.md)**
  — including `bad_flag` → `NA`, and the `.btl` quirks (one `Date`
  header word over three data fields; several tagged statistic rows per
  bottle).
- **[`ctd_map_columns()`](https://calcofi.io/calcofi4db/reference/ctd_map_columns.md)**
  — CalCOFI names map through `measurement_type.csv` `_source_column`;
  Sea-Bird names through the new `metadata/sbe_name_map.csv`. **Unmapped
  columns are a result, not an error** — they are where a format change
  announces itself.
- **[`ctd_upload_to_core()`](https://calcofi.io/calcofi4db/reference/ctd_upload_to_core.md)**
  — the projection, applying the same `-99` / `-9.99e-29` sentinel
  deletion and `"9.0"` → `"9"` quality-code repair the pipeline already
  knows, because a new file is exactly where those arrive.
- **[`qc_upload_con()`](https://calcofi.io/calcofi4db/reference/qc_upload_con.md)**
  — an in-memory connection where the upload *is* `obs` / `sample` /
  `obs_ctd_full`. Nothing touches a release; it dies with the session.

### Cast profiles for review

- **[`qc_cast_profile()`](https://calcofi.io/calcofi4db/reference/qc_cast_profile.md)**
  — the full-resolution scans for the physical cast a `sample_key`
  belongs to, **both** directions, since the point of plotting a profile
  during review is to see them overlaid. Two traps are why this is
  packaged rather than inline in an app callback: `cruise_key` is a
  performance *precondition* (`obs_ctd_full` is hive-partitioned by it,
  so an unscoped fetch scans ~212M rows) and is looked up when not
  supplied; and the direction suffix must be stripped without eating the
  `d` in `calcofi_ctd-cast`.
- **[`qc_cast_base()`](https://calcofi.io/calcofi4db/reference/qc_cast_base.md)
  /
  [`qc_cast_direction()`](https://calcofi.io/calcofi4db/reference/qc_cast_direction.md)**
  — that suffix, handled once.

The rule contract gained two columns, documented in `R/qc.R`: a finding
about a particular scan now returns `depth_min_m` **and**
`measurement_type`, which is what lets a reviewer click a finding and
land on the right profile at the right depth without the app knowing
anything about the rule that produced it.

### Input fingerprinting — skip an ingest’s heavy path when nothing changed

An ingest is re-rendered for reasons that have nothing to do with its
inputs: a narrative edit, a new diagnostic, a fixed typo. Re-running an
hour of download → parse → pivot for those buys nothing, and it stops
the notebook being usable as a living document — you do not add a
paragraph to something that takes an hour to check. Same idea as
[`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)’s
per-table content hash, lifted one level up to the whole ingest.

- **[`input_fingerprint()`](https://calcofi.io/calcofi4db/reference/input_fingerprint.md)**
  — hash the source list and metadata registries an ingest’s outputs
  depend on. A **missing** file is recorded as `"<missing>"` rather than
  skipped, so deleting a registry invalidates the outputs.
- **[`write_input_fingerprint()`](https://calcofi.io/calcofi4db/reference/write_input_fingerprint.md)
  /
  [`read_input_fingerprint()`](https://calcofi.io/calcofi4db/reference/read_input_fingerprint.md)**
  — record and recall it beside the parquet. An absent or corrupt state
  file reads as `NULL`, which falls through to a full run rather than
  erroring.
- **[`changed_inputs()`](https://calcofi.io/calcofi4db/reference/changed_inputs.md)**
  — name *which* inputs moved, so a rebuild says why.

### Also in this release

- **[`supplemental_core_tables()`](https://calcofi.io/calcofi4db/reference/supplemental_core_tables.md)**
  — reads every ingest’s `calcofi.tables_owned` and returns the tables
  flagged `supplemental: true` (`obs_ctd_full`, `obs_mets_full`): the
  full-resolution products hosted alongside the thinned core but hidden
  from the default table list and the ERD. Only `obs`-shaped tables are
  returned, since \[assemble_core()\] renumbers `obs_id` and orders by
  the core’s columns — `calcofi_mets` previously declared the raw
  `mets_measurement` here, which carried neither an `obs_id` nor a
  coordinate. `release_database.qmd` depends on it.

### Provider renames (breaking: three `dataset_key` values change)

Provider is the **curating organization** — not the hosting portal, and
not a collection or lab within the org. Three keys were wrong on that
test and are now corrected, in `.taxon_norm_sources()`,
[`merge_taxon_shards()`](https://calcofi.io/calcofi4db/reference/merge_taxon_shards.md)’s
priority vector and the tests:

| from | to | why |
|----|----|----|
| `calcofi_bird_mammal_census` | `farallon_bird-mammal` | Farallon Institute (William Sydeman, PI) — CalCOFI is the sampling program, not the curator |
| `pic_zooplankton` | `sio_pic-zooplankton` | the Pelagic Invertebrate Collection is the *dataset*; SIO is the org |
| `ucsd_sio_mesopelagic-fish` | `sio_mesopelagic-fish` | redundant prefix |

`dataset_key` is stamped on every `obs` / `sample` row and is what
consumers filter on, so this changes the released data, not just file
names. See the workflows repo for the matching notebook/registry/GCS
renames.

## calcofi4db 3.1.0

### Taxon lineage: taxa no longer reach the release as bare keys

[`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md)
takes `rank` / `parent_taxon_key` / classification from a DwC-shaped
hierarchy table named `taxon` in the connection. **Exactly one ingest
ever built one** — `swfsc_ichthyo`, via
[`build_taxon_hierarchy()`](https://calcofi.io/calcofi4db/reference/build_taxon_hierarchy.md)
over its own species list. Every other dataset’s taxa therefore reached
the release with a `taxon_key` and a `scientific_name` and nothing else:

| dataset                      | taxa | with `rank` | with `parent_taxon_key` |
|------------------------------|------|-------------|-------------------------|
| `swfsc_ichthyo`              | 1687 | 1687        | 1686                    |
| `calcofi_bird_mammal_census` | 128  | 32          | **0**                   |
| `ucsd_sio_mesopelagic-fish`  | 90   | 90          | **0**                   |
| `cce-lter_euphausiids`       | 38   | **0**       | **0**                   |
| `cce-lter_zoodb`             | 33   | 33          | **0**                   |
| `calcofi_phytoplankton`      | 26   | 11          | **0**                   |
| `swfsc_cufes`                | 6    | **0**       | **0**                   |
| `cdfw_dungeness-crab`        | 3    | **0**       | **0**                   |
| `calcofi_phyllosoma`         | 1    | **0**       | **0**                   |

So a hierarchy rollup — “all Decapoda” — silently returned nothing for
the *Metacarcinus magister* records, and **no error was raised anywhere
along the way**. `family` was populated by no dataset at all, ichthyo
included.

**New:
`ensure_taxon_lineage(con, measurement_taxon, overrides, cache_csv)`.**
Resolves every authority id this dataset’s vocabulary reaches — from its
own taxon tables *and* from `measurement_taxon.csv`, which is where the
wholly-bare taxa came from — fetches each one’s WoRMS classification (or
ITIS, for the Aves-keyed seabirds), and stages it as that same `taxon`
hierarchy table. Call it before the three builders;
[`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md)
needs no new argument, because it already reads that table as its
authority. An existing hierarchy is **merged, not replaced**, so
`swfsc_ichthyo` keeps what it builds and gains only what is missing.

**New:
[`fetch_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/fetch_taxon_lineage.md)**,
the cache underneath it. One row per (requested taxon,
ancestor-or-self), written to a reviewable CSV
(`metadata/taxon_lineage.csv` in the workflows repo) so a re-run costs
no API calls and works offline. A taxon the authority cannot resolve
stays bare rather than aborting the other three hundred. The cache is
**global and shared**, but the return value is scoped to the ids asked
for — returning the whole cache put every dataset’s lineage into every
shard (`calcofi_phyllosoma`: 1 taxon becoming 2,101), and only
`swfsc_ichthyo` looked right, because it prunes afterwards. Pinned by a
regression test.

Two things follow from the shape of that cache:

- **Ancestors become `taxon` rows.** Descendant expansion walks
  `parent_taxon_key`, so a chain with a missing link is a broken rollup;
  [`prune_taxon_shard()`](https://calcofi.io/calcofi4db/reference/prune_taxon_shard.md)
  correspondingly keeps the transitive parent closure.
- **`kingdom` / `phylum` / `class` / `order_taxon` / `family` are
  flattened** onto each taxon from its own chain, at the highest
  coalesce priority — WoRMS is the authority, and it is the only source
  that ever populated `family`.

#### `parent_taxon_key` is carried, not pasted

It used to be derived at the end as `paste0("worms:", parent_worms_id)`.
That is wrong for an ITIS-keyed taxon:
[`taxon_key_of()`](https://calcofi.io/calcofi4db/reference/taxon_key_of.md)
keys Aves on `itis:`, so a seabird whose parent was minted `worms:<tsn>`
got a key resolving to nothing. It is now a carried column on the
normalized taxon frame, coalesced like every other field, with the old
paste kept only as the fallback for sources that supply just
`parent_worms_id`.

#### `ncbi_id` / `inat_id`

Populated by no source we have. Kept as declared-but-NULL columns rather
than dropped, so the release schema does not change under consumers the
day one does.

## calcofi4db 3.0.0

### Breaking: the per-dataset core projections now live in the ingest notebooks

`R/model.R` carried **~600 lines of dataset-specific SQL across six
functions** — a `switch(dataset_key, ...)` per core table. Every arm is
gone. Each dataset’s projection into `sample` / `obs` / `obs_attribute`
/ `sample_measurement` is now declared in the ingest notebook that owns
the dataset (`ingest_{provider}_{dataset}.qmd`, “Emit Core Tables”),
which is where its grain rules belong and where they can be asserted
against the real data.

**Removed** (no replacement — write the projection in the notebook):

| removed                                   | arms it held    |
|-------------------------------------------|-----------------|
| `build_sample_reference()`                | 18              |
| `emit_core_tables()`                      | the wrapper     |
| `create_compat_views()`                   | 16 compat specs |
| `.obs_arm_sql()` (private)                | 14              |
| `.obs_attribute_arm_sql()` (private)      | 3               |
| `.sample_measurement_arm_sql()` (private) | 2               |

Two things made this necessary. First, reading a migrated notebook made
the switch look mandatory, so a new ingest (`cdfw_dungeness-crab`) was
written without emitting the core at all. Second and worse: **a
projection that exists twice drifts.** `release_database.qmd` re-derived
the core using its own inline copy of every arm, and by the time the two
were compared they had separated in four places, each a silent data
error — euphausiids flattened all 37 species to `worms:110513`
(Euphausiidae) and nulled `life_stage`; bird_mammal summed every
unresolved species on a transect into one NULL-taxon row; phytoplankton
emitted **zero** observations; cufes and phyllosoma lost their taxa
entirely. The release is now a pure union of parquet shards precisely so
there is only one copy to keep correct.

Nothing was lost from the package that a notebook cannot say for itself:
every `append_*` helper always took an arbitrary `SELECT`, and
`emit_core_tables()` was only ever a convenience wrapper over them.

### New: the generic shapes those notebooks declare against

The arms were mostly *declarative calls to private helpers*, which is
**why** the projections had to live here — you cannot declare a
projection from a notebook if the vocabulary for declaring one is
private. Now exported:

- **[`compat_event_sql()`](https://calcofi.io/calcofi4db/reference/compat_event_sql.md)**
  — rebuild a per-dataset event table as a VIEW over the core: source id
  from the namespaced `sample_key`, containment FK from
  `parent_sample_key`, effort columns pivoted back out of
  `sample_measurement`. Was `.compat_event_sql()`; `.compat_specs()` was
  nothing but 16 calls to it.
- **`prune_taxon_shard(con, dataset_key)`** — trim `taxon` /
  `dataset_taxon` / `taxon_group` to one dataset’s shard, **keeping the
  transitive parent closure** (descendant expansion walks
  `parent_taxon_key`, so dropping an ancestor breaks the chain). This
  was the load-bearing half of the private `.build_taxa_slices()`, and
  it matters for `swfsc_ichthyo`, whose WoRMS lineage table is broader
  than the taxa its own observations reach.

Joining
[`sample_arm_self()`](https://calcofi.io/calcofi4db/reference/sample_arm_self.md),
[`compat_measurement_sql()`](https://calcofi.io/calcofi4db/reference/compat_measurement_sql.md),
[`ns_key()`](https://calcofi.io/calcofi4db/reference/ns_key.md) and
[`ensure_measurement_taxon()`](https://calcofi.io/calcofi4db/reference/ensure_measurement_taxon.md)
(2.20.0/2.21.0), a migrated notebook now reads as a declaration rather
than copied SQL.

### Tests

The per-dataset grain tests went with the arms — re-testing them here
would mean a second copy of every projection in the package, which is
the exact duplication that let the two copies drift. Each notebook
asserts its own rules instead (grain, row parity, FK integrity,
`taxon_key` *resolution* rather than mere non-NULLness, and regression
guards for all four historical divergences). What remains, and grew, is
coverage of the generic machinery: `test-append_sample.R`,
`test-compat_views.R`, `test-measurement_taxon.R`, plus
[`prune_taxon_shard()`](https://calcofi.io/calcofi4db/reference/prune_taxon_shard.md)
cases in `test-taxa.R`. 375 tests, all passing.

## calcofi4db 2.21.0

- **New:
  [`scan_metadata_gaps()`](https://calcofi.io/calcofi4db/reference/scan_metadata_gaps.md),
  called automatically by
  [`build_metadata_json()`](https://calcofi.io/calcofi4db/reference/build_metadata_json.md).**
  Empty table/column descriptions and missing units travel from an
  ingest’s `metadata.json` into the release sidecar and out through
  [`calcofi4r::cc_describe_table()`](https://calcofi.io/calcofi4r/reference/cc_describe_table.html)
  /
  [`cc_db_catalog()`](https://calcofi.io/calcofi4r/reference/cc_db_catalog.html),
  where they render as blank documentation — and nothing surfaced them.
  The check existed only as a snippet in the `ingest-new` skill that a
  human was expected to run once, by hand, after the first render; it
  appeared in **no** notebook. Running it inside
  [`build_metadata_json()`](https://calcofi.io/calcofi4db/reference/build_metadata_json.md)
  (rather than
  [`finalize_ingest()`](https://calcofi.io/calcofi4db/reference/finalize_ingest.md))
  covers the three ingests that still hand-roll their outputs too.
  Across the 16 current sidecars it finds **29 tables and 395 columns
  with no description, and 223 unit-less measurement columns**.

  A missing `units` is reported only where a unit could exist: keys,
  names, flags, timestamps, vocabulary columns and the long-format
  `measurement_value` / `measurement_prec` are exempt. The last of those
  matters — the unit lives in `measurement_type`, one per row, so
  flagging the value column would tell a maintainer to do something
  actively wrong. Un-exempted, the same scan reported 484 “gaps”, more
  than half of them noise.

- **[`plan_dataset_netcdf()`](https://calcofi.io/calcofi4db/reference/plan_dataset_netcdf.md)
  now distinguishes four shapes, not two.** The old rule — one sampling
  level plus a depth axis is a CF profile — held for the two datasets
  that had publish notebooks, and broke as soon as it was applied to all

  15. *Every* CalCOFI dataset carries a depth on its observations, but
      only `calcofi_ctd-cast` has many depths per event (median **74**);
      a tow, a transect, an underway record and a region pool each carry
      exactly one. The rule therefore stamped `featureType=profile` on
      **10 of 15** datasets that are nothing of the kind, and a file
      claiming a feature type it does not have is worse than one
      claiming none, because CF-aware tools act on the claim.

  | levels | depths/instance | `sample_type` | shape |
  |----|----|----|----|
  | 1 | \> 1 | any | `profile` (ragged array) |
  | 1 | \<= 1 | `underway` | `trajectory` (ragged array per cruise) |
  | 1 | \<= 1 | other | `point` (one flat dimension) |
  | \> 1 | any | any | `groups` (netCDF-4 + `parent_index`, no CF claim) |

  New `depths_per_instance` in the plan and in
  [`summarise_netcdf_plan()`](https://calcofi.io/calcofi4db/reference/summarise_netcdf_plan.md)
  makes the discriminator visible rather than implicit.
  `moving_sample_types` (default `"underway"`) names the vocabulary
  terms that mean “moving platform” — that is not inferable from row
  counts, since an underway series looks exactly like scattered points
  until you know the ship was under way between them.

- **Fix:
  [`discover_sample_levels()`](https://calcofi.io/calcofi4db/reference/discover_sample_levels.md)
  crashed on a cross-dataset parent.** The parent join was not
  dataset-scoped, and `sample_key` is globally unique, so `calcofi_dic`
  — which parents 6 of its bottles onto `calcofi_bottle` **casts**, the
  mechanism behind the DIC/bottle dedup — resolved to a `sample_type`
  that `calcofi_dic` does not have. The depth walk then indexed a name
  that was not there: `subscript out of bounds`, mid-loop over all 15
  datasets. Such a parent is now reported in a new `n_external_parent`
  column and the level is treated as a root *of that file*, since the
  parent’s rows are not part of the dataset and so cannot be one of its
  groups. An unresolved parent (`n_orphan`) and an external one are
  counted separately; every row stays accounted for.

- **New:
  [`obs_wide_sql()`](https://calcofi.io/calcofi4db/reference/obs_wide_sql.md)**
  builds the long→wide pivot at the **occurrence grain** (`sample_key`,
  `depth_min_m`, `taxon_key`, `life_stage`), not the event grain.
  Grouping by `sample_key` alone collapses every taxon in a sample into
  one row — on `cce-lter_zooscan` that is 34,109 occurrences over 23
  taxa reduced to 1,483 rows, 96% of the data gone, with `MAX()`
  silently choosing one taxon’s value and the resulting file still
  well-formed and plausible. Also rejects a `measurement_type` that
  cannot be a netCDF variable name or that collides with a coordinate
  the writers create, and takes an optional `count_col` so a caller can
  assert that no value was silently discarded at the grain.

- **The DSG writers cover trajectory and point, not just profile.** CF
  profile and CF trajectory are the *same* contiguous ragged array and
  differ only in which dimension the coordinates sit on, so
  [`nc_profile_def()`](https://calcofi.io/calcofi4db/reference/nc_profile_def.md)/[`nc_profile_write()`](https://calcofi.io/calcofi4db/reference/nc_profile_write.md)
  gained `obs_cols` (default `"depth"` = profile;
  `c("time","latitude", "longitude","depth")` = trajectory) and
  [`nc_profile_atts()`](https://calcofi.io/calcofi4db/reference/nc_profile_atts.md)
  gained `feature_type`, which selects `cf_role` (`profile_id` vs
  `trajectory_id`) and omits the ragged-array attributes for a point
  collection.
  [`nc_level_vars()`](https://calcofi.io/calcofi4db/reference/nc_level_vars.md)
  /
  [`nc_level_put()`](https://calcofi.io/calcofi4db/reference/nc_level_put.md)
  accept `group = ""` to write at the file root, which is exactly what a
  `featureType=point` file is — so the point shape needed no new writer.
  Declaring one column on both dimensions is now an error.

- **Exported
  [`ensure_measurement_taxon()`](https://calcofi.io/calcofi4db/reference/ensure_measurement_taxon.md)**
  (was `.`-internal). Staging the `_measurement_taxon` crosswalk is part
  of a per-dataset projection, and the derived `taxon_key` is the piece
  that must not be hand-rolled: it is
  [`taxon_key_of()`](https://calcofi.io/calcofi4db/reference/taxon_key_of.md)
  over `worms_id`/`itis_id`, so a `'worms:' || worms_id` string built
  inline in SQL silently mis-keys any ITIS-resolved taxon.

## calcofi4db 2.20.0

- **The netCDF writers moved into the package**, joining the planner
  added in 2.19.x, so one generic publish notebook can serve every
  dataset:
  [`nc_level_vars()`](https://calcofi.io/calcofi4db/reference/nc_level_vars.md)
  /
  [`nc_level_put()`](https://calcofi.io/calcofi4db/reference/nc_level_put.md)
  (netCDF-4 groups, previously in `workflows/libs/publish_netcdf.R`),
  plus the CF profile half that each notebook had hand-rolled —
  [`nc_profile_def()`](https://calcofi.io/calcofi4db/reference/nc_profile_def.md)
  /
  [`nc_profile_write()`](https://calcofi.io/calcofi4db/reference/nc_profile_write.md)
  /
  [`nc_profile_atts()`](https://calcofi.io/calcofi4db/reference/nc_profile_atts.md)
  — and the two metadata derivations,
  [`measurement_var_meta()`](https://calcofi.io/calcofi4db/reference/measurement_var_meta.md)
  (registry → per-variable units/long_name/standard_name) and
  [`nc_global_atts()`](https://calcofi.io/calcofi4db/reference/nc_global_atts.md)
  (ingest `dataset_meta` → CF/ACDD globals). New assertions the
  notebooks could not make:
  - [`nc_profile_write()`](https://calcofi.io/calcofi4db/reference/nc_profile_write.md)
    takes write offsets, so the single-shot and chunked-by-partition
    paths are the same tested code (the 216M-row `obs_ctd_full` is
    written one cruise at a time); a test asserts the two agree
    value-for-value.
  - **Non-contiguous profile rows are now an error.** A contiguous
    ragged array encodes each profile as a run of `rowSize` consecutive
    rows, so unordered input produced a file that read cleanly and
    assigned depths to the wrong casts.
  - **An identifier longer than `strlen` is an error** rather than a
    silent truncation, and `NA` in a character column is written as
    empty rather than as the literal string `"NA"`.
  - `valid_min`/`valid_max` are emitted only when `measurement_type.csv`
    actually carries them.
- **[`nc_global_atts()`](https://calcofi.io/calcofi4db/reference/nc_global_atts.md)
  dates a file by its release, not by wall clock.** A
  [`Sys.time()`](https://rdrr.io/r/base/Sys.time.html) `date_created`
  put a fresh timestamp inside every build, so no rebuild could ever be
  byte-identical to an earlier release and the publisher’s “bytes
  written once” sha256 check silently degraded to “always re-upload”.
- **Exported the generic core-projection shape builders**:
  [`sample_arm_self()`](https://calcofi.io/calcofi4db/reference/sample_arm_self.md),
  [`compat_measurement_sql()`](https://calcofi.io/calcofi4db/reference/compat_measurement_sql.md)
  and [`ns_key()`](https://calcofi.io/calcofi4db/reference/ns_key.md)
  (were `.`-internal). A dataset’s projection belongs in the ingest
  notebook that owns it, and these are what keep that a short
  declaration rather than copied SQL — most `build_sample_reference()`
  arms are a single
  [`sample_arm_self()`](https://calcofi.io/calcofi4db/reference/sample_arm_self.md)
  call with a few column expressions. No behaviour change; internal call
  sites renamed.

## calcofi4db 2.19.1

- **Fix:
  [`derive_measurement_type_datasets()`](https://calcofi.io/calcofi4db/reference/derive_measurement_type_datasets.md)
  attributed every measurement type to every dataset sharing its
  table.** It took `SELECT DISTINCT measurement_type` per table and then
  unioned *all* of that table’s datasets onto *each* type — a cross
  product. Since `obs` holds 14 dataset_keys and 116 distinct types, all
  116 types inherited all 14 datasets.

  This shipped in `v2026.07.30`’s `metadata.json`, and because that map
  supersedes the CSV `_source_datasets` hint when present, it drove the
  calcofi.io/db-schema Measurements tab: `abundance` (“specimen count
  per net tow”) was listed as belonging to `calcofi_ctd-cast`,
  `euphausiid_abundance` to all 14 datasets, and filtering on
  `calcofi_ctd-cast` returned 116 types instead of its actual 54. The
  parquet `_source_datasets` column was correct throughout — only the
  derived sidecar was wrong.

  Now grouped by `(dataset_key, measurement_type)`. A table carrying
  `measurement_type` but no `dataset_key` (a shared reference rather
  than a per-dataset shard) still falls back to table-level attribution,
  which is the best available there. 6 regression assertions, including
  the exact `abundance`-must-not-claim-ctd-cast case.

  Regenerating `metadata.json` requires re-running the release metadata
  step; released parquet is unaffected.

## calcofi4db 2.19.0

- **Fix: shared registries could be silently corrupted by their own
  round trip** (`R/registry.R`, new).
  [`readr::write_csv()`](https://readr.tidyverse.org/reference/write_delim.html)
  defaults to `na = "NA"`, so an empty cell in
  `metadata/measurement_type.csv` came back as the two-character string
  `"NA"`. That is invisible from R — `read_csv()` reads `"NA"` straight
  back to `NA` — but *not* from DuckDB’s `read_csv_auto`, whose default
  `nullstr` is the empty string only. `release_database.qmd` loaded the
  registry that way, so the released `measurement_type` table shipped
  literal `"NA"` values: 161 rows of `_qual_column`, 192 of
  `_prec_column`, plus `units`, `is_canonical`, `grain` and
  `_source_column`. Nine ingest notebooks wrote the file without
  `na = ""`; only one did it correctly.

  - [`check_registry_na_strings()`](https://calcofi.io/calcofi4db/reference/check_registry_na_strings.md)
    (new, exported) rejects sentinel strings (`"NA"`, `"NaN"`, `"NULL"`,
    `"N/A"`, `"na"`) in a registry, naming the columns and rows and
    pointing at the cause.
  - [`read_measurement_type()`](https://calcofi.io/calcofi4db/reference/read_measurement_type.md)
    (new, exported) reads the registry **strictly** (`na = ""`, so only
    genuinely empty cells become `NA`) and validates. The strict read is
    load-bearing: a default `read_csv()` converts `"NA"` back to `NA`,
    so no validator downstream of one could ever see the corruption.
  - [`register_measurement_types()`](https://calcofi.io/calcofi4db/reference/register_measurement_types.md)
    (new, exported) replaces the read / `bind_rows` / `write_csv` cycle
    each ingest hand-rolled: appends only genuinely new types, never
    overwrites an existing row, refuses to widen the registry with
    unknown columns, and always writes `na = ""`.
  - [`build_metadata_json()`](https://calcofi.io/calcofi4db/reference/build_metadata_json.md)
    and
    [`collect_measurement_type_mismatches()`](https://calcofi.io/calcofi4db/reference/collect_measurement_type_mismatches.md)
    now read the registry through
    [`read_measurement_type()`](https://calcofi.io/calcofi4db/reference/read_measurement_type.md),
    so a corrupted file fails rather than reaching the schema site’s
    `metadata.json`.

## calcofi4db 2.18.0

- **New: hold an in-progress ingest out of the release** — an ingest
  notebook can now declare `in_release: false` in its `calcofi:` YAML
  block. It still runs in the pipeline and writes its full
  `data/parquet/{provider}_{dataset}/` outputs (tables, `manifest.json`,
  `relationships.json`, `metadata.json`), but every release-side
  discovery step skips it, so a dataset under review cannot leak into a
  frozen release.

  The flag is **opt-out**: a notebook with no `in_release:` key is in
  the release, so existing ingests are unaffected.

  - [`release_excluded_datasets()`](https://calcofi.io/calcofi4db/reference/release_excluded_datasets.md)
    (new, exported) resolves the flagged-out `provider_dataset` labels
    from the notebooks in a workflows directory.
  - [`read_ingest_yaml()`](https://calcofi.io/calcofi4db/reference/read_ingest_yaml.md)
    gains `in_release_only` (default `FALSE`).
  - [`parse_qmd_frontmatter()`](https://calcofi.io/calcofi4db/reference/parse_qmd_frontmatter.md)
    returns a new `in_release` logical column.
  - [`build_release_table_registry()`](https://calcofi.io/calcofi4db/reference/build_release_table_registry.md)
    omits flagged-out ingests entirely.
  - [`core_shard_paths()`](https://calcofi.io/calcofi4db/reference/core_shard_paths.md),
    [`assemble_core_table()`](https://calcofi.io/calcofi4db/reference/assemble_core_table.md),
    [`merge_taxon_shards()`](https://calcofi.io/calcofi4db/reference/merge_taxon_shards.md)
    and
    [`assemble_core()`](https://calcofi.io/calcofi4db/reference/assemble_core.md)
    gain `exclude`, defaulting to
    [`release_excluded_datasets()`](https://calcofi.io/calcofi4db/reference/release_excluded_datasets.md),
    so a flagged-out dataset’s core shards are never unioned into the
    release.
  - [`build_targets_list()`](https://calcofi.io/calcofi4db/reference/build_targets_list.md)
    no longer makes a flagged-out ingest an `[auto]` dependency of the
    release caboose. The release ignores its outputs, so the edge only
    served to invalidate and re-freeze the whole release whenever an
    in-progress ingest changed. The ingest still runs as its own target.

## calcofi4db 2.17.0

- **New: dataset-agnostic netCDF planning** —
  [`discover_sample_levels()`](https://calcofi.io/calcofi4db/reference/discover_sample_levels.md),
  [`plan_dataset_netcdf()`](https://calcofi.io/calcofi4db/reference/plan_dataset_netcdf.md)
  and
  [`summarise_netcdf_plan()`](https://calcofi.io/calcofi4db/reference/summarise_netcdf_plan.md)
  (`R/netcdf.R`). These recover a dataset’s sampling hierarchy by
  walking the core `sample` `parent_sample_key` adjacency list, and
  decide whether it publishes as a flat CF Discrete Sampling Geometry
  profile (`featureType=profile`) or as nested netCDF-4 groups — with no
  per-dataset configuration.

  This replaces judgement that was previously hardcoded once per dataset
  in each `publish_{dataset}_to-netcdf.qmd`. The old rationale (“the
  nesting differs per dataset, which is why these are notebooks rather
  than one generic script”) predates the consolidated core: now that
  every ingest emits `sample` with `sample_type` + `parent_sample_key`,
  the nesting is *data* rather than code, so one generic publish step
  can serve every dataset.

  [`plan_dataset_netcdf()`](https://calcofi.io/calcofi4db/reference/plan_dataset_netcdf.md)
  returns `measurement_types` as the union across the whole dataset,
  which is a fix as much as a feature: the published `ctd-cast_full.nc`
  declared 32 of 54 measurement types because that notebook inferred its
  variable list from a single cruise partition (bottle nutrients were
  not folded into the CTD files until 2008, so the alphabetically-first
  1998 cruise had no column for them, and every later-introduced type —
  including all `btl_*` nutrients — was silently absent from a file
  advertised as full resolution).

  Failure modes are surfaced rather than swallowed: unresolved parents
  are counted as `n_orphan` instead of being dropped, a level’s parent
  is a majority vote so a single mislabelled row cannot invent a level,
  self-referential (within-level) chains are not treated as nesting, and
  a genuine cycle errors instead of hanging.

## calcofi4db 2.16.1

- **Fix: drop the redundant `bottom_depth` arm** added to
  `.sample_measurement_arm_sql("calcofi_bottle")` in 2.14.0.
  `bottom_depth` already reaches `sample_measurement`: the bottle ingest
  pivots the source `Bottom_D` column into `cast_condition` (33,363
  rows) and drops it from `casts`, so the extra
  `UNION ALL SELECT ... bottom_depth_m FROM casts` was both duplicative
  and a binder error against a column that no longer exists by the time
  the arm runs. `create_compat_views()` no longer filters `bottom_depth`
  out of the rebuilt `cast_condition` either — it is a genuine cast
  condition, and excluding it silently dropped a real row.

  Registering `bottom_depth` in `metadata/measurement_type.csv`
  (workflows) was still required and is unaffected: the vocabulary
  genuinely lacked it, which the release FK check on
  `sample_measurement.measurement_type` now catches.

## calcofi4db 2.16.0

- **`create_compat_views()` rebuilds `casts` and `bottle`** from the
  core, and gained a `sample_tbl` argument. `calcofi_dic` matches its
  samples against `calcofi_bottle`’s cast/bottle event tables
  ([`match_by_site_datetime()`](https://calcofi.io/calcofi4db/reference/match_by_site_datetime.md)
  then
  [`match_nearest_by_depth()`](https://calcofi.io/calcofi4db/reference/match_nearest_by_depth.md)),
  which stopped existing once bottle began publishing the core — the one
  ingest that depends on another’s *event* tables rather than just the
  shared references. `cast_id`/`bottle_id` come back from the namespaced
  `sample_key` and the cast FK from `parent_sample_key`.

  `sample_tbl` matters for correctness, not convenience: dic builds its
  own `sample` later in `emit_core_tables()`, so loading bottle’s shard
  as plain `sample` would have it replaced mid-render and the views
  would break. dic loads it as `_bottle_sample` and points the views
  there.

## calcofi4db 2.15.0

- **[`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  transfers in parallel by default** (`parallel = TRUE`). It previously
  spawned one `gcloud storage cp` process per file and one
  `gcloud storage rm` per stale object, so an ingest with a
  Hive-partitioned table serialised its whole upload — `obs_ctd_full` is
  96 partitions / 4.9 GB, and on a slow link that upload ran at ~1.3
  MiB/s and dominated the ingest’s wall clock. The default path now
  issues a single `gcloud storage rsync -r`, which transfers
  concurrently and applies `delete_stale` via
  `--delete-unmatched-destination-objects`. The per-file path remains at
  `parallel = FALSE` for callers that need the per-file action tibble;
  its stale deletes are now batched into one `rm` invocation.

## calcofi4db 2.14.0

- **`site_key` and `order_occ` promoted onto the core `sample` table.**
  Both are event-level and cross-dataset — `site_key` appears on 13 of
  the 18 source event tables and is the station natural key (`grid_key`
  is the *derived* grid cell, not the source’s own id); `order_occ` is
  the order of station occupation. Previously both were dropped by
  consolidation, which made `site`, `casts` and `ctd_cast`
  unreconstructable from the core. Source spelling varies (`order_occ`
  vs `ord_occ`) and CTD stores it as text, so it is normalised to
  `INTEGER`. `tow`/`net` inherit both from their parent site, as they
  already do for `grid_key`/`cruise_key`.

- **`bottom_depth_m` now projects into `sample_measurement`** as
  `bottom_depth` on the cast event — it describes the sampling event
  (how deep the water was), not an observation, so it belongs with the
  other event-level effort measures rather than in `obs`.
  `create_compat_views()` excludes it when rebuilding `cast_condition`,
  so no phantom condition row appears.

- **`create_compat_views()`** rebuilds the retired per-dataset tables as
  VIEWs over the core: the source id from the namespaced `sample_key`,
  the containment FK from `parent_sample_key`, event effort by pivoting
  `sample_measurement` out of long form, and the measurement triples
  from `obs`. Verified against the shipped data — `net` (76,512), `tow`
  (75,506) and `site` (61,104) round-trip identically for every column
  the core models. It is **exact for those columns and lossy for the
  rest**; see `?create_compat_views` for what does not come back
  (notably CTD scan-grain columns, since `sample` holds one row per
  physical cast).

- Fixed `.sample_arm_self()` emitting `site_key AS site_key`, which
  DuckDB resolves against the alias being defined in the same `SELECT`
  (lateral column alias) rather than the source column; all
  caller-supplied expressions are now table-qualified.

## calcofi4db 2.13.0

- **`emit_core_tables()` is now the authoritative core projection.** It
  gains `measurement_taxon` / `overrides` / `taxa` arguments and builds
  this dataset’s slice of `taxon` / `dataset_taxon` / `taxon_group`, so
  `obs.taxon_key` resolves at ingest time. Each ingest can now emit the
  consolidated core as its parquet output instead of per-dataset tables
  that `release_database.qmd` re-derives.

- **Realigned four `obs` arms that had drifted from the release
  projection.** The projection existed twice — here and inline in
  `release_database.qmd` — and the copies had separated:

  - `calcofi_bird_mammal_census`: the headline is one row per (transect,
    species) with `count` SUMmed across behaviors, and the behavior
    breakdown moves to `obs_attribute` (with `bin_label` from
    `bird_mammal_behavior`). Previously behavior rode on the headline’s
    `life_stage`, counting the same birds once per behavior code.
  - `calcofi_phytoplankton`: **new arm** — the region-pooled `obs`
    projection existed only in the release, so the per-ingest projection
    emitted no phytoplankton observations at all.
  - `swfsc_cufes` / `calcofi_phyllosoma`: decompose the taxon out of the
    measurement type name via the new `_measurement_taxon` registry,
    yielding a real `taxon_key` + canonical type + `life_stage` (and,
    for phyllosoma, routing the per-stage counts to `obs_attribute`
    rather than the headline).
  - `cce-lter_euphausiids`: unchanged here, but a regression test now
    pins the species x life-stage grain. The release arm still
    decomposed via `measurement_taxon`, which collapses all 37 BTEDB
    species to family Euphausiidae and drops `life_stage`.

- **[`core_output_tables()`](https://calcofi.io/calcofi4db/reference/core_output_tables.md)**
  returns the non-empty core shards an ingest should write to parquet,
  so datasets without attribution/effort/taxa do not emit empty files.

## calcofi4db 2.12.0

- **`calcofi_mets` projects into the core model.** Underway
  TSG/meteorology now emits `sample` at the existing `underway` grain
  (the one `swfsc_cufes` already uses) and an `env`-realm `obs` fed by
  `mets_thin` — the same thinned-table pattern `calcofi_ctd-cast` uses,
  where `obs` carries `ctd_thin` rather than the full scan set. `sample`
  is restricted to the samples `mets_thin` references, so the event
  dimension stays proportionate to `obs` instead of carrying the full
  ~1-minute series; that remains a supplemental parquet output. Depth is
  recorded as surface pending the hull-intake depth (workflows
  questions.csv mets_25).

## calcofi4db 2.11.0

- **[`derive_cruise_key_on_casts()`](https://calcofi.io/calcofi4db/reference/derive_cruise_key_on_casts.md)
  gains `table_name =`.** It previously required a table literally named
  `casts`; any other dataset had to rename its table or hand-roll the
  same SQL. It now annotates whichever table you name (default
  `"casts"`, so existing calls are unchanged), needing only a
  `ship_code` column and `datetime_col`. A `ship_name` column is used
  for the unmatched-ship report when present and treated as NULL when
  absent, so bottle/underway-grain tables that carry only an embedded
  ship code work directly. Interpolated ship values are now quoted with
  [`DBI::dbQuoteString()`](https://dbi.r-dbi.org/reference/dbQuoteString.html).
- **Core arms for two new datasets.** `ucsd_sio_mesopelagic-fish` (MOHT
  trawl, self-leaf `tow` grain, `bio` realm, `taxon_key` crosswalked
  from the source’s scientific names via a new `mesopelagic_fish_taxon`
  arm in
  [`build_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md))
  and `cce-lter_picoplankton-bacteria` (self-leaf `bottle` grain, `env`
  realm — the four flow-cytometry counts are a measurement vocabulary,
  not taxa) now project into `sample` + `obs`, so both reach the frozen
  release instead of stopping at per-dataset parquet.
- **`emit_core_tables()` no longer requires `dataset_taxon` to
  pre-exist.** Every bio arm `LEFT JOIN`s `dataset_taxon`, but that
  crosswalk is built centrally by the release
  ([`build_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md)),
  so calling `emit_core_tables()` from an ingest raised
  `Catalog Error: Table with name dataset_taxon does not exist` for
  ichthyo / zoodb / zooscan / bird_mammal / euphausiids. An empty stub
  is now created when absent: the ingest-local projection runs with
  `taxon_key` NULL and the release resolves it for real.
- **`euphausiids` projects into the core with real taxonomy.** The
  species- and life-stage-resolved BTEDB export replaces the old
  single-`Abundance` column, so `.obs_arm_sql("cce-lter_euphausiids")`
  now resolves `taxon_key` through `dataset_taxon` and carries
  `life_stage` on the `obs` headline (as zoodb / zooscan do) instead of
  leaving both NULL.
  [`build_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md)
  /
  [`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md)
  gained a `euphausiids_taxon` source arm, so the 37 BTEDB species
  crosswalk to WoRMS AphiaIDs rather than resolving through
  `metadata/measurement_taxon.csv`.

## calcofi4db 2.10.0

- **`tow_type` (net gear) promoted into the core `sample` table.**
  `build_sample_reference()` /
  [`append_sample()`](https://calcofi.io/calcofi4db/reference/append_sample.md)
  now carry a `tow_type` column (added to the `sample` schema): the
  CalCOFI ichthyo net gear code (`C1`/`CB`/`CV`/`PV` oblique & vertical
  tows, `MT` manta surface tows), denormalized onto both the `tow` and
  `net` sample rows and `NULL` for gears / datasets without one.
  Consumers (e.g. `db-viz-hex` CPUE) can now read net gear straight from
  `sample` instead of re-deriving it from per-dataset ingest tables.

## calcofi4db 2.9.0

- **Unified taxon model** (new `R/taxa.R`):
  [`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md),
  [`build_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md),
  [`build_taxon_group()`](https://calcofi.io/calcofi4db/reference/build_taxon_group.md),
  and
  [`taxon_key_of()`](https://calcofi.io/calcofi4db/reference/taxon_key_of.md)
  collapse the per-dataset taxon tables (`species`, the `taxon`
  hierarchy, `phyto_taxon`, `zoodb_taxon`, `zooscan_taxon`,
  `bird_mammal_species`) into a single `taxon` reference keyed by an
  authority-prefixed `taxon_key` (`worms:<worms_id>`, or
  `itis:<itis_id>` for birds), a `dataset_taxon` crosswalk (per-dataset
  vocabulary → `taxon_key`), and a `taxon_group` grouping table.
  Cross-dataset duplicates (same AphiaID) collapse to one row.
  Coarse/composite taxa resolve to real WoRMS/ITIS ids via
  caller-supplied `measurement_taxon` / `overrides` registries.
- **`append_obs_freq()` →
  [`append_obs_attribute()`](https://calcofi.io/calcofi4db/reference/append_obs_attribute.md)**
  (table `obs_freq` → `obs_attribute`): generalizes the (bin, count)
  frequency table to any sub-occurrence attribution —
  length-/stage-frequency plus categorical breakdowns such as seabird
  behavior. Columns unchanged (`bin_value`/`bin_label`/`count`).
- **`obs.taxon_id` → `obs.taxon_key`** in the `obs` / `obs_attribute`
  DDL and the `append_*` helpers; the bio `emit_core_tables()` arms
  resolve the global `taxon_key` via `dataset_taxon` instead of emitting
  dataset-local ids.

## calcofi4db 2.8.2

- **[`merge_metadata_json()`](https://calcofi.io/calcofi4db/reference/merge_metadata_json.md)**
  adds each dataset’s `workflow_url` (from the ingest `calcofi:` YAML)
  to its `datasets[]` entry, so the schema site can link the rendered
  ingest notebook next to the calcofi.org / data-source links.

## calcofi4db 2.8.1

- **Content-hash dedup ignores provenance columns** — the
  per-table/partition signature now always excludes `_source_file`,
  `_source_row`, `_source_uuid`, and `_ingested_at` (even when
  `strip_provenance = FALSE`). Otherwise `_ingested_at` (set to the
  current time on every ingest) made every table look changed, defeating
  the dedup for tables exported with provenance.

## calcofi4db 2.8.0

*Content-hash dedup of parquet uploads + Parquet V2 / zstd defaults*

- **[`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)
  content-hash dedup** — computes an order-independent content signature
  per table (and per partition for partitioned tables), stored in
  `manifest.json` as `data_hash`. On re-run, unchanged tables/partitions
  are **reused from the previous run** instead of being re-written and
  re-uploaded. A few new cruises (or a metadata-only change) now rewrite
  only the affected partitions, not all 15 GB of `ctd_measurement`.
  Replaces the previous coarse row-count check that forced a full-table
  rewrite whenever any partition value changed.
- **Parquet V2 + zstd defaults** — `COPY TO` now writes
  `PARQUET_VERSION V2` and defaults `compression = "zstd"` (was
  `"snappy"`) for better compression at minimal cost. Native DuckDB
  GEOMETRY (v1.5+) round-trips correctly under both. The encoding is
  recorded in `manifest.json` as `parquet_format`; a format change
  forces a one-time full rewrite so the new encoding actually applies
  (content hashes track data, not file bytes). `ROW_GROUP_SIZE_BYTES` is
  intentionally not set on these writes because it requires
  `preserve_insertion_order=false`, which conflicts with ordered output.
- **`primary_keys` parameter** — optional named list (table → PK column)
  appended as a final `ORDER BY` tiebreaker for a stable total order
  (better row-group statistics; byte-stable single-file outputs).
- **[`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  crc32c fix** — `gcloud storage hash` is now called without the removed
  `--crc32c` flag (rejected by gcloud ≥ 5xx), which had silently
  degraded change detection to a size-only comparison.

## calcofi4db 2.7.1

- **[`parse_qmd_frontmatter()`](https://calcofi.io/calcofi4db/reference/parse_qmd_frontmatter.md)**
  now reads the whole file when locating the YAML front matter
  delimiters instead of only the first 50 lines, so workflows with long
  `calcofi:` blocks (e.g. `dataset_meta` + `additional_datasets`) are
  parsed and not silently dropped from the targets pipeline / release
  registry.

## calcofi4db 2.7.0

*YAML-authoritative dataset metadata, per-dataset contributions, and
richer release sidecars*

- **[`read_ingest_yaml()`](https://calcofi.io/calcofi4db/reference/read_ingest_yaml.md)
  /
  [`read_calcofi_meta()`](https://calcofi.io/calcofi4db/reference/read_calcofi_meta.md)**
  read the `calcofi:` YAML block from `ingest_*.qmd` workflows — the
  authoritative source for `provider`/`dataset`, `dataset_meta`,
  `tables_owned`, `workflow_url`, and `erd.color`. Replaces
  `metadata/dataset.csv`.
- **[`ingest_yaml_to_dataset_df()`](https://calcofi.io/calcofi4db/reference/ingest_yaml_to_dataset_df.md)**
  rebuilds the in-database `dataset` registry table from the ingest YAML
  (including `additional_datasets:` folded into one ingest,
  e.g. `swfsc_invert`), so ingests no longer read `dataset.csv`.
- **[`build_metadata_json()`](https://calcofi.io/calcofi4db/reference/build_metadata_json.md)**
  gains `tables_owned` — emits a `contributions` block (per-table
  `COUNT(*)`, `owned`/`shared` flags) for owned tables only, avoiding
  mis-attribution of reference tables loaded from prior ingests.
  Per-ingest schema bumped to `"1.1"`.
- **[`merge_metadata_json()`](https://calcofi.io/calcofi4db/reference/merge_metadata_json.md)**
  now (a) builds the `datasets` block from `ingest_yaml=`
  (authoritative; `dataset_csv=` kept as deprecated fallback), (b)
  propagates each table’s `workflow` link, (c) aggregates a
  release-level `contributions` block (rows + `pct` per dataset, with
  `over_attributed` flag and `table_rows=` denominators), (d) adds
  `erd_legend`, `datasets[].tables`, and `measurement_types[].datasets`
  (from `_source_datasets`). Release schema bumped to `"1.2"`. All new
  fields are additive.

## calcofi4db 2.6.2

*Invert consolidation, pipeline exclusions, and missing species
corrections*

- **[`consolidate_ichthyo_tables()`](https://calcofi.io/calcofi4db/reference/consolidate_ichthyo_tables.md)**
  gains `invert_tbl` parameter — folds Ed Weber’s `inverts.csv` into the
  unified `ichthyo` table with `life_stage = "invert"`.
- **[`build_targets_list()`](https://calcofi.io/calcofi4db/reference/build_targets_list.md)**
  gains `exclude` parameter — skip targets by name (e.g.,
  `exclude = "ingest_calcofi_ctd-cast"`). Excluded targets are also
  stripped from other targets’ dependency lists. Normalizes hyphens to
  underscores for matching.
- **[`apply_data_corrections()`](https://calcofi.io/calcofi4db/reference/apply_data_corrections.md)**
  adds 6 missing invert species (including Market squid, *Doryteuthis
  opalescens*) sourced from ERDDAP `erdCalCOFIinvcnt`. Dynamically
  matches columns to avoid errors when `gbif_id` hasn’t been added yet.

## calcofi4db 2.6.1

*Sorted parquet output with ST_Hilbert spatial ordering*

- **`sort_by` parameter**
  [`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)
  gains a `sort_by` named list to specify row ordering per table. Sorted
  row groups enable predicate pushdown (min/max statistics skip
  irrelevant chunks).
- **Hilbert spatial sort** Use `"hilbert:lon_col,lat_col"` syntax in
  `sort_by` to order rows by `ST_Hilbert()` curve position — clusters
  spatially nearby records for fast bounding-box queries.
- **[`paste0()`](https://rdrr.io/r/base/paste.html) in COPY TO** SQL
  construction in
  [`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)
  uses [`paste0()`](https://rdrr.io/r/base/paste.html) instead of
  [`glue::glue()`](https://glue.tidyverse.org/reference/glue.html) to
  prevent cli `{variable}` interpolation errors when propagating through
  targets.
- **sort_by in manifest.json** Sort specifications recorded alongside
  `partition_by` for downstream consumers.

## calcofi4db 2.6.0

*Native GEOMETRY storage via DuckDB v1.5 — removes spatial workaround*

- **`storage_compatibility_version = 'latest'`**
  [`get_duckdb_con()`](https://calcofi.io/calcofi4db/reference/get_duckdb_con.md)
  now sets this in the default config, enabling DuckDB v1.5’s native
  built-in GEOMETRY type. This fixes the “Buffer overflow” / “Skipping
  beyond end of binary data” spatial serialization bug that occurred
  with the old v0.10.2 storage format.
- **Removed geom_wkb workaround**
  [`assign_grid_key()`](https://calcofi.io/calcofi4db/reference/assign_grid_key.md)
  no longer refreshes grid geometry from a stored WKB column — native
  GEOMETRY storage is reliable.
- **Requires `duckdb >= 1.5.1`** Added minimum version constraint in
  DESCRIPTION to ensure the native GEOMETRY type is available.
- **Avoid glue in spatial.R**
  [`assign_grid_key()`](https://calcofi.io/calcofi4db/reference/assign_grid_key.md)
  uses [`paste0()`](https://rdrr.io/r/base/paste.html) instead of
  [`glue::glue()`](https://glue.tidyverse.org/reference/glue.html) to
  prevent cli from intercepting `{variable}` patterns in error messages
  propagated through targets.

## calcofi4db 2.5.6 (superseded)

*Grid geometry refresh workaround for DuckDB spatial bug (removed in
2.6.0)*

## calcofi4db 2.5.5

*Server-side GCS copy for archives & sync_to_gcs replaces put_gcs_file
loops*

- **Server-side archive copy** `.sync_to_gcs_archive()` now checks
  `_sync/{provider}/{dataset}/` on GCS before uploading from local. If a
  file exists with matching MD5, uses
  [`copy_gcs_file()`](https://calcofi.io/calcofi4db/reference/copy_gcs_file.md)
  for instant server-side copy — no local I/O or GD mount needed.
- **`copy_gcs_file(src, dst)`** New helper for server-side GCS-to-GCS
  copy via `gcloud storage cp`.
- **Bottle & DIC uploads** replaced
  [`put_gcs_file()`](https://calcofi.io/calcofi4db/reference/put_gcs_file.md)
  loops in QMDs with
  [`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  for hash-based deduplication (idempotent re-renders).

## calcofi4db 2.5.4

*Consolidated
[`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
with archive mode, exclude patterns & GCS logging*

- **Unified sync function**
  [`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  gains `archive`, `exclude`, and `log_to_gcs` parameters. When
  `archive = TRUE`, creates timestamped immutable snapshots (replacing
  [`sync_to_gcs_archive()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs_archive.md)
  internals). When `FALSE` (default), standard mirror mode.
- **Exclude patterns** New `exclude` parameter accepts glob patterns
  (e.g., `c(".DS_Store", "*.tmp")`) to skip files during sync.
- **GCS action logging** `log_to_gcs = TRUE` writes a timestamped JSON
  log to `gs://{bucket}/{prefix}/_logs/sync_YYYY-MM-DD_HHMMSS.json`
  documenting every upload, skip, and delete.
- **Richer results** Sync results tibble now includes `size` and
  `reason` columns (e.g., “checksum match”, “new file”, “crc32c
  changed”).
- **[`sync_to_gcs_archive()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs_archive.md)
  deprecated** Now a thin wrapper calling `sync_to_gcs(archive = TRUE)`.
  Existing callers work unchanged.

## calcofi4db 2.5.3

*DuckDB driver lifecycle, idempotent ingestion & defensive ALTER TABLE*

- **DuckDB driver lifecycle**
  [`get_duckdb_con()`](https://calcofi.io/calcofi4db/reference/get_duckdb_con.md)
  now creates a named driver via `duckdb::duckdb(dbdir=...)` and stores
  it as an attribute;
  [`close_duckdb()`](https://calcofi.io/calcofi4db/reference/close_duckdb.md)
  calls `duckdb_shutdown()` for proper WAL flush. Also sets
  `autoload_known_extensions = "true"` so the spatial extension loads
  during WAL replay.
- **Idempotent DuckLake ingestion**
  [`ingest_to_working()`](https://calcofi.io/calcofi4db/reference/ingest_to_working.md)
  checks `_source_file` before appending — skips if rows from the same
  source already exist, making notebook re-renders safe.
- **Defensive `ADD COLUMN IF NOT EXISTS`** All
  `ALTER TABLE … ADD COLUMN` calls across
  [`load_prior_tables()`](https://calcofi.io/calcofi4db/reference/load_prior_tables.md),
  [`load_gcs_parquet_to_duckdb()`](https://calcofi.io/calcofi4db/reference/load_gcs_parquet_to_duckdb.md),
  [`standardize_species_local()`](https://calcofi.io/calcofi4db/reference/standardize_species_local.md),
  [`standardize_species()`](https://calcofi.io/calcofi4db/reference/standardize_species.md),
  [`finalize_ingest()`](https://calcofi.io/calcofi4db/reference/finalize_ingest.md),
  [`create_cruise_key()`](https://calcofi.io/calcofi4db/reference/create_cruise_key.md),
  [`propagate_natural_key()`](https://calcofi.io/calcofi4db/reference/propagate_natural_key.md),
  [`assign_sequential_ids()`](https://calcofi.io/calcofi4db/reference/assign_sequential_ids.md),
  and
  [`replace_uuid_with_id()`](https://calcofi.io/calcofi4db/reference/replace_uuid_with_id.md)
  now use `IF NOT EXISTS` to prevent errors on re-runs.
- **Better duplicate-key warnings**
  [`create_cruise_key()`](https://calcofi.io/calcofi4db/reference/create_cruise_key.md)
  now shows top-10 examples with counts in the warning message.

## calcofi4db 2.5.2

*VIEWs for dependencies, GCS server-side copy, crc32c sync & spatial
consolidation*

- **VIEW-based dependency loading**
  [`load_prior_tables()`](https://calcofi.io/calcofi4db/reference/load_prior_tables.md)
  gains `as_view` parameter — creates VIEWs instead of TABLEs for
  zero-copy parquet reads. Dependency tables no longer duplicated across
  ingests.
- **`calcofi.modifies` frontmatter** New YAML field declares which
  dependency tables an ingest modifies (e.g., `ship`).
  [`parse_qmd_frontmatter()`](https://calcofi.io/calcofi4db/reference/parse_qmd_frontmatter.md)
  parses it;
  [`build_release_table_registry()`](https://calcofi.io/calcofi4db/reference/build_release_table_registry.md)
  discovers `_new` delta sidecars from the filesystem.
- **GCS server-side copy for releases** `release_database.qmd` copies
  parquet from `ingest/` to `releases/` on GCS via `gcloud storage cp`
  instead of re-uploading from local. Only derived/merged tables
  exported locally.
- **crc32c hash comparison**
  [`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  uses `gcloud storage ls --json` for crc32c hashes;
  [`list_gcs_files()`](https://calcofi.io/calcofi4db/reference/list_gcs_files.md)
  returns `crc32c` column. Unchanged files skipped entirely.
- **Stale file cleanup**
  [`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  gains `delete_stale` parameter to remove orphaned GCS files after
  partition key or table renames.
- **[`export_parquet()`](https://calcofi.io/calcofi4db/reference/export_parquet.md)**
  New helper using DuckDB native `COPY TO PARQUET` — handles GEOMETRY
  columns (as WKB), preferred over
  [`arrow::write_parquet()`](https://arrow.apache.org/docs/r/reference/write_parquet.html).
- **[`build_release_table_registry()`](https://calcofi.io/calcofi4db/reference/build_release_table_registry.md)**
  Auto-discovers table-to-ingest mapping from manifests with canonical
  source marking for duplicates.
- **Archive listing fix**
  [`get_latest_archive_timestamp()`](https://calcofi.io/calcofi4db/reference/get_latest_archive_timestamp.md)
  uses non-recursive `gcloud storage ls` instead of recursive `--json`
  scan that was hanging on large archives.

## calcofi4db 2.5.1

*Mismatch tracking, supplemental table support, targets integration &
bug fix*

- **New mismatch collectors** Added
  [`collect_ship_mismatches()`](https://calcofi.io/calcofi4db/reference/collect_ship_mismatches.md),
  [`collect_measurement_type_mismatches()`](https://calcofi.io/calcofi4db/reference/collect_measurement_type_mismatches.md),
  and
  [`collect_cruise_key_mismatches()`](https://calcofi.io/calcofi4db/reference/collect_cruise_key_mismatches.md)
  to detect unresolved entities and populate `manifest.json` mismatches
  section.
- **Supplemental table support**
  [`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)
  gains `mismatches` and `supplemental` parameters;
  [`load_prior_tables()`](https://calcofi.io/calcofi4db/reference/load_prior_tables.md)
  and
  [`finalize_ingest()`](https://calcofi.io/calcofi4db/reference/finalize_ingest.md)
  gain `include_supplemental` to exclude supplemental tables
  (e.g. wide-format ERDDAP outputs) by default.
- **New spatial manifest** Added
  [`write_spatial_manifest()`](https://calcofi.io/calcofi4db/reference/write_spatial_manifest.md)
  to generate `manifest.json` for spatial parquet directories.
- **New ship helper** Added
  [`ensure_interim_ships()`](https://calcofi.io/calcofi4db/reference/ensure_interim_ships.md)
  to insert placeholder ship entries for unmatched codes so downstream
  FK joins can proceed.
- **Targets integration** Added
  [`parse_qmd_frontmatter()`](https://calcofi.io/calcofi4db/reference/parse_qmd_frontmatter.md)
  and
  [`build_targets_list()`](https://calcofi.io/calcofi4db/reference/build_targets_list.md)
  to build a `targets` pipeline from `calcofi:` YAML frontmatter in
  `.qmd` workflow files. Added `yaml` to Imports and `targets` to
  Suggests.
- **Relationships refactor**
  [`build_relationships_json()`](https://calcofi.io/calcofi4db/reference/build_relationships_json.md)
  now accepts a `rels` list as an alternative to a `dm` object, removing
  the hard dependency on the `dm` package.
- **Partition change detection**
  [`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)
  now detects when partition values change and forces a re-write.
- **Bug fix** Fixed
  [`print_csv_change_stats()`](https://calcofi.io/calcofi4db/reference/print_csv_change_stats.md)
  using `fields_added` instead of `fields_removed` when counting removed
  fields.

## calcofi4db 2.5.0

*Simplified provider/dataset naming, taxonomy & workflow improvements*

- **Dataset renaming** Renamed dataset providers from URL-style to short
  names (e.g., `swfsc.noaa.gov/calcofi-db` -\> `swfsc/ichthyo`,
  `calcofi.org/bottle-database` -\> `calcofi/bottle`); moved
  corresponding `inst/ingest/` config files to match.
- **New taxonomy functions** Added
  [`standardize_species_local()`](https://calcofi.io/calcofi4db/reference/standardize_species_local.md)
  for fast local species standardization via `spp.duckdb` with optional
  WoRMS API fallback. Added
  [`build_taxon_hierarchy()`](https://calcofi.io/calcofi4db/reference/build_taxon_hierarchy.md)
  to build taxonomic hierarchies from local `spp.duckdb` using recursive
  CTEs.
- **New workflow function** Added
  [`finalize_ingest()`](https://calcofi.io/calcofi4db/reference/finalize_ingest.md)
  high-level function to push parquet tables to Working DuckLake with
  provenance tracking.
- **New cloud helpers** Added GCS cleanup helpers:
  [`delete_gcs_prefix()`](https://calcofi.io/calcofi4db/reference/delete_gcs_prefix.md),
  [`cleanup_gcs_obsolete()`](https://calcofi.io/calcofi4db/reference/cleanup_gcs_obsolete.md).
- **New display helper** Added
  [`dt()`](https://calcofi.io/calcofi4db/reference/dt.md) display helper
  for interactive DataTables with CSV export.
- **New wrangle helpers** Added relationship JSON helpers:
  [`build_relationships_json()`](https://calcofi.io/calcofi4db/reference/build_relationships_json.md),
  [`merge_relationships_json()`](https://calcofi.io/calcofi4db/reference/merge_relationships_json.md),
  [`read_relationships_json()`](https://calcofi.io/calcofi4db/reference/read_relationships_json.md).
  Added
  [`assign_deterministic_uuids_md5()`](https://calcofi.io/calcofi4db/reference/assign_deterministic_uuids_md5.md)
  using DuckDB-native md5.
- **Improved
  [`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)**
  to support recursive/hive-partitioned subdirectories.

## calcofi4db 2.4.0

\*Use \_uuid over \_id, smarter sync with GCS\*

- Revert from int `_id` to `_uuid` preferred unique identifiers for
  SWFSC icthyo db
- Use smarter synchronizing with GCS using md5 hash checks and modified
  time filenaming

## calcofi4db 2.3.0

*Addition of ship, taxonomy functions*

Added helper functions for processing:

- ships:
  [`fetch_ship_ices()`](https://calcofi.io/calcofi4db/reference/fetch_ship_ices.md),
  [`match_ships()`](https://calcofi.io/calcofi4db/reference/match_ships.md),
  `add_ship_info()`.
- taxonomy:
  [`build_taxon_table()`](https://calcofi.io/calcofi4db/reference/build_taxon_table.md),
  [`standardize_species()`](https://calcofi.io/calcofi4db/reference/standardize_species.md)

## calcofi4db 2.2.1

*Addition of spatial, parquet, viz helper functions*

- Added functions to help with spatial data processing including:
  [`add_point_geom()`](https://calcofi.io/calcofi4db/reference/add_point_geom.md),
  [`assign_grid_key()`](https://calcofi.io/calcofi4db/reference/assign_grid_key.md).
- Added parquet helper function:
  [`load_gcs_parquet_to_duckdb()`](https://calcofi.io/calcofi4db/reference/load_gcs_parquet_to_duckdb.md).
- Added ingest workflow helper visualzation of table function:
  [`preview_tables()`](https://calcofi.io/calcofi4db/reference/preview_tables.md).

## calcofi4db 2.2.0

*Improvements to cloud plan functions*

Workflow ingest_swfsc.noaa.gov_calcofi-db.qmd now fully automates
ingestion of CalCOFI database from SWFSC NOAA archive to parquet files
in Google Cloud Storage. Many new functions added.

## calcofi4db 2.1.0

*Addition of functions for phase 2 of cloud plan*

- Added ducklake and freeze functions. Updated documentation with
  concepts.

## calcofi4db 1.2.0

*Addition of functions for phase 1 of cloud plan*

## calcofi4db 1.1.0

*Addition of CalCOFI Bottle Database*

## calcofi4db 1.0.0

*Initial production release with NOAA CalCOFI Database*

- Complete NOAA CalCOFI Database ingestion with spatial features
- Add synchronized versioning system for package and database
- Create master ingestion workflow with integrity checks
- Implement comprehensive metadata management

## calcofi4db 0.1.1

- Fix
  [`detect_csv_changes()`](https://calcofi.io/calcofi4db/reference/detect_csv_changes.md)
  to compare CSV files with
  [`read_csv_files()`](https://calcofi.io/calcofi4db/reference/read_csv_files.md)
  output.
  - Add type mismatch checks for fields in the CSV files.
- Add
  [`print_csv_change_stats()`](https://calcofi.io/calcofi4db/reference/print_csv_change_stats.md)
  functions for textual summary of changes.
- Add
  [`display_csv_changes()`](https://calcofi.io/calcofi4db/reference/display_csv_changes.md)
  to display changes in a color-coded table and
  - Ensure compatibility with multiple output formats: interactive
    DataTable, static kable, or raw tibble.
- Expand documentation for
  [`read_csv_files()`](https://calcofi.io/calcofi4db/reference/read_csv_files.md)
  and
  [`detect_csv_changes()`](https://calcofi.io/calcofi4db/reference/detect_csv_changes.md).
