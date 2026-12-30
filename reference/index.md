# Package index

## Cloud Storage (GCS)

functions for Google Cloud Storage operations

- [`CC_PUBLIC_BUCKETS`](https://calcofi.io/calcofi4db/reference/CC_PUBLIC_BUCKETS.md)
  : Buckets anyone can read

- [`cc_stage_dir()`](https://calcofi.io/calcofi4db/reference/cc_stage_dir.md)
  : Local Staging Root for Bulk Data

- [`cc_stage_path()`](https://calcofi.io/calcofi4db/reference/cc_stage_path.md)
  : Path Within the Local Staging Root

- [`check_release_complete()`](https://calcofi.io/calcofi4db/reference/check_release_complete.md)
  : Assert a frozen release is structurally complete

- [`cleanup_gcs_obsolete()`](https://calcofi.io/calcofi4db/reference/cleanup_gcs_obsolete.md)
  : Clean up obsolete GCS directories from dataset renames

- [`copy_gcs_file()`](https://calcofi.io/calcofi4db/reference/copy_gcs_file.md)
  : Server-side copy between GCS paths

- [`create_gcs_manifest()`](https://calcofi.io/calcofi4db/reference/create_gcs_manifest.md)
  : Create a manifest of current GCS files

- [`delete_gcs_prefix()`](https://calcofi.io/calcofi4db/reference/delete_gcs_prefix.md)
  : Delete all objects under a GCS prefix

- [`gcs_bucket_for_dataset()`](https://calcofi.io/calcofi4db/reference/gcs_bucket_for_dataset.md)
  : The bucket an upload of one dataset may go to

- [`gcs_object_md5()`](https://calcofi.io/calcofi4db/reference/gcs_object_md5.md)
  [`local_md5_base64()`](https://calcofi.io/calcofi4db/reference/gcs_object_md5.md)
  : The MD5 of a GCS object, as GCS reports it (base64), or NA when it
  does not exist

- [`get_calcofi_file()`](https://calcofi.io/calcofi4db/reference/get_calcofi_file.md)
  : Get a CalCOFI file from the immutable archive

- [`get_gcs_file()`](https://calcofi.io/calcofi4db/reference/get_gcs_file.md)
  : Get a file from Google Cloud Storage

- [`get_historical_file()`](https://calcofi.io/calcofi4db/reference/get_historical_file.md)
  : Get historical file from a specific date

- [`get_manifest()`](https://calcofi.io/calcofi4db/reference/get_manifest.md)
  : Get manifest for a specific date

- [`list_calcofi_files()`](https://calcofi.io/calcofi4db/reference/list_calcofi_files.md)
  : List CalCOFI files from manifest

- [`list_gcs_files()`](https://calcofi.io/calcofi4db/reference/list_gcs_files.md)
  : List files in a GCS bucket/prefix

- [`list_gcs_versions()`](https://calcofi.io/calcofi4db/reference/list_gcs_versions.md)
  : List versions of a file in GCS archive

- [`promote_release()`](https://calcofi.io/calcofi4db/reference/promote_release.md)
  :

  Promote a release to `latest.txt`

- [`publish_release_shared()`](https://calcofi.io/calcofi4db/reference/publish_release_shared.md)
  : Publish the files every release shares

- [`put_gcs_file()`](https://calcofi.io/calcofi4db/reference/put_gcs_file.md)
  : Upload a file to Google Cloud Storage

- [`read_promoted_release()`](https://calcofi.io/calcofi4db/reference/read_promoted_release.md)
  : Read the currently promoted release, authoritatively

- [`sync_to_gcs()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs.md)
  : Sync local files to GCS, skipping unchanged files

## Parquet

functions for Apache Parquet file operations

- [`add_parquet_metadata()`](https://calcofi.io/calcofi4db/reference/add_parquet_metadata.md)
  : Add metadata to Parquet file
- [`csv_to_parquet()`](https://calcofi.io/calcofi4db/reference/csv_to_parquet.md)
  : Convert CSV file to Parquet format
- [`export_parquet()`](https://calcofi.io/calcofi4db/reference/export_parquet.md)
  : Export a DuckDB Table or Query to Parquet
- [`get_parquet_metadata()`](https://calcofi.io/calcofi4db/reference/get_parquet_metadata.md)
  : Get Parquet file metadata
- [`read_parquet_table()`](https://calcofi.io/calcofi4db/reference/read_parquet_table.md)
  : Read a Parquet table
- [`upload_parquet()`](https://calcofi.io/calcofi4db/reference/upload_parquet.md)
  : Upload Parquet file to GCS
- [`write_parquet_table()`](https://calcofi.io/calcofi4db/reference/write_parquet_table.md)
  : Write data to Parquet format

## DuckDB

basic DuckDB database operations

- [`close_duckdb()`](https://calcofi.io/calcofi4db/reference/close_duckdb.md)
  : Disconnect from DuckDB and shutdown
- [`create_duckdb_from_parquet()`](https://calcofi.io/calcofi4db/reference/create_duckdb_from_parquet.md)
  : Create DuckDB from Parquet files
- [`create_duckdb_views()`](https://calcofi.io/calcofi4db/reference/create_duckdb_views.md)
  : Create views from a manifest
- [`duckdb_to_parquet()`](https://calcofi.io/calcofi4db/reference/duckdb_to_parquet.md)
  : Export DuckDB table to Parquet
- [`get_duckdb_con()`](https://calcofi.io/calcofi4db/reference/get_duckdb_con.md)
  : Get a DuckDB connection
- [`get_duckdb_tables()`](https://calcofi.io/calcofi4db/reference/get_duckdb_tables.md)
  : Get table information from DuckDB
- [`load_duckdb_extension()`](https://calcofi.io/calcofi4db/reference/load_duckdb_extension.md)
  : Install and load DuckDB extension
- [`save_duckdb_to_gcs()`](https://calcofi.io/calcofi4db/reference/save_duckdb_to_gcs.md)
  : Save DuckDB to GCS
- [`set_duckdb_comments()`](https://calcofi.io/calcofi4db/reference/set_duckdb_comments.md)
  : Set table and column comments in DuckDB

## Working DuckLake

functions for the internal Working DuckLake with provenance tracking

- [`add_provenance_columns()`](https://calcofi.io/calcofi4db/reference/add_provenance_columns.md)
  : Add provenance columns to a data frame
- [`get_working_ducklake()`](https://calcofi.io/calcofi4db/reference/get_working_ducklake.md)
  : Get Working DuckLake connection
- [`ingest_dataset()`](https://calcofi.io/calcofi4db/reference/ingest_dataset.md)
  : Ingest Dataset into Working DuckLake
- [`ingest_to_working()`](https://calcofi.io/calcofi4db/reference/ingest_to_working.md)
  : Ingest data to Working DuckLake
- [`list_working_tables()`](https://calcofi.io/calcofi4db/reference/list_working_tables.md)
  : List tables with provenance in Working DuckLake
- [`load_prior_tables()`](https://calcofi.io/calcofi4db/reference/load_prior_tables.md)
  : Load Tables from a Prior Ingest's Parquet Directory
- [`query_at_time()`](https://calcofi.io/calcofi4db/reference/query_at_time.md)
  : Query Working DuckLake at a point in time
- [`save_working_ducklake()`](https://calcofi.io/calcofi4db/reference/save_working_ducklake.md)
  : Save Working DuckLake to GCS
- [`strip_provenance_columns()`](https://calcofi.io/calcofi4db/reference/strip_provenance_columns.md)
  : Strip provenance columns from data

## Frozen Releases

functions for creating and managing frozen DuckLake releases

- [`compare_releases()`](https://calcofi.io/calcofi4db/reference/compare_releases.md)
  : Compare two frozen releases
- [`freeze_release()`](https://calcofi.io/calcofi4db/reference/freeze_release.md)
  : Freeze a release of the DuckLake
- [`get_release_metadata()`](https://calcofi.io/calcofi4db/reference/get_release_metadata.md)
  : Get metadata for a frozen release
- [`list_frozen_releases()`](https://calcofi.io/calcofi4db/reference/list_frozen_releases.md)
  : List available frozen releases
- [`upload_frozen_release()`](https://calcofi.io/calcofi4db/reference/upload_frozen_release.md)
  : Upload Frozen Release to GCS
- [`validate_for_release()`](https://calcofi.io/calcofi4db/reference/validate_for_release.md)
  : Validate Working DuckLake for release

## Read

functions reading data, particularly from CSV files in the Google Drive
CalCOFI data folder

- [`create_redefinition_files()`](https://calcofi.io/calcofi4db/reference/create_redefinition_files.md)
  : Create Redefinition Files for Tables and Fields
- [`determine_field_types()`](https://calcofi.io/calcofi4db/reference/determine_field_types.md)
  : Determine Field Types for Database
- [`read_csv_files()`](https://calcofi.io/calcofi4db/reference/read_csv_files.md)
  : Read CSV Files and Their Metadata
- [`read_csv_metadata()`](https://calcofi.io/calcofi4db/reference/read_csv_metadata.md)
  : Read CSV Files and Extract Metadata

## Transform

functions to transform data, after reading data and before ingesting
into the database

- [`average_duplicate_values()`](https://calcofi.io/calcofi4db/reference/average_duplicate_values.md)
  : Average each duplicate with its primary where the two agree
- [`detect_csv_changes()`](https://calcofi.io/calcofi4db/reference/detect_csv_changes.md)
  : Detect Changes in CSV Files
- [`display_csv_changes()`](https://calcofi.io/calcofi4db/reference/display_csv_changes.md)
  : Display CSV Changes in a Formatted Table
- [`pair_duplicate_samples()`](https://calcofi.io/calcofi4db/reference/pair_duplicate_samples.md)
  : Pair each duplicate sample with the primary it duplicates
- [`print_csv_change_stats()`](https://calcofi.io/calcofi4db/reference/print_csv_change_stats.md)
  : Print CSV Change Statistics
- [`transform_data()`](https://calcofi.io/calcofi4db/reference/transform_data.md)
  : Transform Data for Database Ingestion

## Check

functions for data validation and integrity checking

- [`cc_test_suites()`](https://calcofi.io/calcofi4db/reference/cc_test_suites.md)
  : The unit test suites a release depends on
- [`check_cruise_coverage()`](https://calcofi.io/calcofi4db/reference/check_cruise_coverage.md)
  : Cruises that carry samples but no observations — the silent-loss
  guard
- [`check_data_integrity()`](https://calcofi.io/calcofi4db/reference/check_data_integrity.md)
  : Check Data Integrity for Ingestion
- [`check_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/check_dataset_taxon.md)
  : The ingest asserts its own taxon crosswalk (taxon plan D6)
- [`check_depth_constant_series()`](https://calcofi.io/calcofi4db/reference/check_depth_constant_series.md)
  : Casts whose series is constant over depth
- [`check_multiple_datasets()`](https://calcofi.io/calcofi4db/reference/check_multiple_datasets.md)
  : Check Multiple Datasets for Integrity
- [`check_taxon_ids()`](https://calcofi.io/calcofi4db/reference/check_taxon_ids.md)
  : The taxa that no authority resolved, per dataset — reported, and
  gated
- [`check_taxon_registries()`](https://calcofi.io/calcofi4db/reference/check_taxon_registries.md)
  : Every dataset a taxon registry names must be one some dataset
  supplies
- [`check_ungridded_obs()`](https://calcofi.io/calcofi4db/reference/check_ungridded_obs.md)
  : Observations that resolve no CalCOFI grid cell — reported, never
  dropped
- [`check_zero_runs()`](https://calcofi.io/calcofi4db/reference/check_zero_runs.md)
  : Runs of exact zeros within a cast
- [`render_integrity_message()`](https://calcofi.io/calcofi4db/reference/render_integrity_message.md)
  : Render Data Integrity Check Message
- [`run_test_suites()`](https://calcofi.io/calcofi4db/reference/run_test_suites.md)
  : Run the unit tests of the CalCOFI repositories, side by side
- [`test_release_datasets()`](https://calcofi.io/calcofi4db/reference/test_release_datasets.md)
  : Test every dataset of a release, the same way

## Validate

functions for referential integrity validation and flagging invalid rows

- [`bounds_datatable()`](https://calcofi.io/calcofi4db/reference/bounds_datatable.md)
  : Render a bounds check as the standard notebook table
- [`check_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/check_measurement_bounds.md)
  : Check measured values against the registry's declared bounds
- [`delete_flagged_rows()`](https://calcofi.io/calcofi4db/reference/delete_flagged_rows.md)
  : Delete Flagged Rows from Database
- [`drop_out_of_bounds()`](https://calcofi.io/calcofi4db/reference/drop_out_of_bounds.md)
  : Delete values outside their declared bounds
- [`flag_invalid_rows()`](https://calcofi.io/calcofi4db/reference/flag_invalid_rows.md)
  : Flag and Export Invalid Rows
- [`validate_dataset()`](https://calcofi.io/calcofi4db/reference/validate_dataset.md)
  : Run All Validations for a Dataset
- [`validate_egg_stages()`](https://calcofi.io/calcofi4db/reference/validate_egg_stages.md)
  : Validate Egg Stage Values
- [`validate_fk_references()`](https://calcofi.io/calcofi4db/reference/validate_fk_references.md)
  : Validate Foreign Key References
- [`validate_lookup_values()`](https://calcofi.io/calcofi4db/reference/validate_lookup_values.md)
  : Validate Lookup Values Exist

## Ingest

functions for ingesting data into the database (PostgreSQL deprecated,
use DuckLake)

- [`changed_inputs()`](https://calcofi.io/calcofi4db/reference/changed_inputs.md)
  : Which inputs changed since a recorded fingerprint
- [`ingest_csv_to_db()`](https://calcofi.io/calcofi4db/reference/ingest_csv_to_db.md)
  **\[deprecated\]** : Ingest CSV data to PostgreSQL database
  (DEPRECATED)
- [`ingest_dataset_pg()`](https://calcofi.io/calcofi4db/reference/ingest_dataset_pg.md)
  **\[deprecated\]** : Ingest a Dataset to PostgreSQL (DEPRECATED)
- [`input_fingerprint()`](https://calcofi.io/calcofi4db/reference/input_fingerprint.md)
  : Fingerprint the inputs an ingest's outputs depend on
- [`read_input_fingerprint()`](https://calcofi.io/calcofi4db/reference/read_input_fingerprint.md)
  : Read a previously recorded input fingerprint
- [`write_input_fingerprint()`](https://calcofi.io/calcofi4db/reference/write_input_fingerprint.md)
  : Record an input fingerprint next to an ingest's outputs

## Version

functions for schema and package versioning

- [`get_schema_versions()`](https://calcofi.io/calcofi4db/reference/get_schema_versions.md)
  : Get Schema Version History
- [`init_schema_version_csv()`](https://calcofi.io/calcofi4db/reference/init_schema_version_csv.md)
  : Initialize Schema Version CSV
- [`record_schema_version()`](https://calcofi.io/calcofi4db/reference/record_schema_version.md)
  : Record Schema Version

## Utilities

utility functions for database operations (PostgreSQL deprecated)

- [`copy_schema()`](https://calcofi.io/calcofi4db/reference/copy_schema.md)
  : Copy Database Schema
- [`get_db_con()`](https://calcofi.io/calcofi4db/reference/get_db_con.md)
  **\[deprecated\]** : Get a database connection to the CalCOFI
  PostgreSQL database (DEPRECATED)

## Wrangle

functions for local DuckDB wrangling (keys, IDs, table consolidation)

- [`apply_data_corrections()`](https://calcofi.io/calcofi4db/reference/apply_data_corrections.md)
  : Apply Data Corrections

- [`assign_deterministic_uuids()`](https://calcofi.io/calcofi4db/reference/assign_deterministic_uuids.md)
  : Assign deterministic UUIDs from composite key columns

- [`assign_deterministic_uuids_md5()`](https://calcofi.io/calcofi4db/reference/assign_deterministic_uuids_md5.md)
  : Assign deterministic UUIDs using DuckDB-native md5

- [`assign_sequential_ids()`](https://calcofi.io/calcofi4db/reference/assign_sequential_ids.md)
  : Assign Sequential IDs with Deterministic Sort Order

- [`build_metadata_json()`](https://calcofi.io/calcofi4db/reference/build_metadata_json.md)
  : Build Metadata JSON for Parquet Outputs

- [`build_relationships_json()`](https://calcofi.io/calcofi4db/reference/build_relationships_json.md)
  : Build Relationships JSON from dm Object

- [`collect_cruise_key_mismatches()`](https://calcofi.io/calcofi4db/reference/collect_cruise_key_mismatches.md)
  : Collect Cruise Key Mismatches

- [`collect_measurement_type_mismatches()`](https://calcofi.io/calcofi4db/reference/collect_measurement_type_mismatches.md)
  : Collect Measurement Type Mismatches

- [`collect_ship_mismatches()`](https://calcofi.io/calcofi4db/reference/collect_ship_mismatches.md)
  : Collect Ship Mismatches

- [`consolidate_ichthyo_tables()`](https://calcofi.io/calcofi4db/reference/consolidate_ichthyo_tables.md)
  : Consolidate Ichthyoplankton Tables into Tidy Format

- [`convert_cruise_key_format()`](https://calcofi.io/calcofi4db/reference/convert_cruise_key_format.md)
  : Convert Old YYMMKK Cruise Key to YYYY-MM-NODC Format

- [`create_cruise_key()`](https://calcofi.io/calcofi4db/reference/create_cruise_key.md)
  : Create Cruise Key from Ship NODC Code and Date

- [`create_lookup_table()`](https://calcofi.io/calcofi4db/reference/create_lookup_table.md)
  : Create Lookup Table from Vocabulary Definitions

- [`derive_measurement_type_datasets()`](https://calcofi.io/calcofi4db/reference/derive_measurement_type_datasets.md)
  : Derive measurement_type → contributing datasets from the data

- [`enforce_column_types()`](https://calcofi.io/calcofi4db/reference/enforce_column_types.md)
  : Enforce Column Types Before Export

- [`ingest_yaml_to_dataset_df()`](https://calcofi.io/calcofi4db/reference/ingest_yaml_to_dataset_df.md)
  : Build the dataset registry table from ingest YAML blocks

- [`merge_metadata_json()`](https://calcofi.io/calcofi4db/reference/merge_metadata_json.md)
  : Merge Per-Ingest metadata.json into a Release-Level Sidecar

- [`merge_relationships_json()`](https://calcofi.io/calcofi4db/reference/merge_relationships_json.md)
  : Merge Multiple Relationships JSON Files

- [`propagate_natural_key()`](https://calcofi.io/calcofi4db/reference/propagate_natural_key.md)
  : Propagate Key from Parent to Child Table

- [`read_calcofi_meta()`](https://calcofi.io/calcofi4db/reference/read_calcofi_meta.md)
  : Read the calcofi YAML block from a single workflow file

- [`read_ingest_yaml()`](https://calcofi.io/calcofi4db/reference/read_ingest_yaml.md)
  : Read calcofi YAML blocks from ingest\_\*.qmd front matter

- [`read_relationships_json()`](https://calcofi.io/calcofi4db/reference/read_relationships_json.md)
  : Read Relationships JSON and Optionally Apply to dm

- [`release_excluded_datasets()`](https://calcofi.io/calcofi4db/reference/release_excluded_datasets.md)
  :

  Datasets held out of the release by `calcofi.in_release: false`

- [`replace_uuid_with_id()`](https://calcofi.io/calcofi4db/reference/replace_uuid_with_id.md)
  : Replace UUIDs with Integer Foreign Keys

- [`scan_metadata_gaps()`](https://calcofi.io/calcofi4db/reference/scan_metadata_gaps.md)
  : Scan a metadata sidecar for missing documentation

- [`standardize_site_key()`](https://calcofi.io/calcofi4db/reference/standardize_site_key.md)
  : Standardize Site Key from Line and Station Columns

- [`write_parquet_outputs()`](https://calcofi.io/calcofi4db/reference/write_parquet_outputs.md)
  : Write Tables to Parquet Files

- [`write_spatial_manifest()`](https://calcofi.io/calcofi4db/reference/write_spatial_manifest.md)
  : Write Spatial Manifest

## Workflow

functions for orchestrating ingestion workflow steps

- [`build_release_table_registry()`](https://calcofi.io/calcofi4db/reference/build_release_table_registry.md)
  : Build Release Table Registry from Ingest Manifests
- [`build_targets_list()`](https://calcofi.io/calcofi4db/reference/build_targets_list.md)
  : Build Targets List from Quarto Frontmatter
- [`finalize_ingest()`](https://calcofi.io/calcofi4db/reference/finalize_ingest.md)
  : Finalize Ingest — Push Parquet Tables to Working DuckLake
- [`integrate_to_working_ducklake()`](https://calcofi.io/calcofi4db/reference/integrate_to_working_ducklake.md)
  : Integrate Ingest Outputs into Working DuckLake
- [`list_ingest_outputs()`](https://calcofi.io/calcofi4db/reference/list_ingest_outputs.md)
  : List Available Ingest Outputs
- [`parse_qmd_frontmatter()`](https://calcofi.io/calcofi4db/reference/parse_qmd_frontmatter.md)
  : Parse YAML Frontmatter from Quarto Notebooks
- [`read_ingest_manifest()`](https://calcofi.io/calcofi4db/reference/read_ingest_manifest.md)
  : Read Ingest Manifest from GCS
- [`read_ingest_parquet()`](https://calcofi.io/calcofi4db/reference/read_ingest_parquet.md)
  : Read Ingest Parquet Table from GCS
- [`write_ingest_outputs()`](https://calcofi.io/calcofi4db/reference/write_ingest_outputs.md)
  : Write Ingest Workflow Outputs to GCS

## Display

helper functions for workflow display outputs (GitHub links, validation
tables)

- [`dt()`](https://calcofi.io/calcofi4db/reference/dt.md) : Create
  Interactive Data Table with CSV Export
- [`github_file_link()`](https://calcofi.io/calcofi4db/reference/github_file_link.md)
  : Create GitHub File Link
- [`preview_tables()`](https://calcofi.io/calcofi4db/reference/preview_tables.md)
  : Preview Tables with Head and Tail Rows
- [`show_flagged_file()`](https://calcofi.io/calcofi4db/reference/show_flagged_file.md)
  : Show Flagged File Result
- [`show_validation_results()`](https://calcofi.io/calcofi4db/reference/show_validation_results.md)
  : Show Validation Results with GitHub Links

## Archive

functions for archiving and managing historical data snapshots

- [`archive_sources()`](https://calcofi.io/calcofi4db/reference/archive_sources.md)
  : Keep every source file an ingest reads in an immutable GCS archive
- [`cleanup_duplicate_archives()`](https://calcofi.io/calcofi4db/reference/cleanup_duplicate_archives.md)
  : Remove duplicate archives from GCS
- [`compare_local_vs_archive()`](https://calcofi.io/calcofi4db/reference/compare_local_vs_archive.md)
  : Compare local files with GCS archive
- [`download_archive()`](https://calcofi.io/calcofi4db/reference/download_archive.md)
  : Download archive to local directory
- [`get_archive_manifest()`](https://calcofi.io/calcofi4db/reference/get_archive_manifest.md)
  : Get archive manifest (file metadata)
- [`get_latest_archive_timestamp()`](https://calcofi.io/calcofi4db/reference/get_latest_archive_timestamp.md)
  : Get latest archive timestamp from GCS
- [`get_local_manifest()`](https://calcofi.io/calcofi4db/reference/get_local_manifest.md)
  : Get local file manifest
- [`plan_source_archive()`](https://calcofi.io/calcofi4db/reference/plan_source_archive.md)
  : Decide what archiving each source file needs
- [`source_archive_path()`](https://calcofi.io/calcofi4db/reference/source_archive_path.md)
  : Where a source file is archived on GCS
- [`sync_to_gcs_archive()`](https://calcofi.io/calcofi4db/reference/sync_to_gcs_archive.md)
  : Sync local files to GCS archive (deprecated wrapper)

## Version Sync

functions for synchronizing schema and package versions

- [`commit_version_and_permalink()`](https://calcofi.io/calcofi4db/reference/commit_version_and_permalink.md)
  : Commit Version Changes and Get Permalink
- [`complete_version_release()`](https://calcofi.io/calcofi4db/reference/complete_version_release.md)
  : Complete Version Release Workflow
- [`get_package_version()`](https://calcofi.io/calcofi4db/reference/get_package_version.md)
  : Get Current Package Version
- [`suggest_next_version()`](https://calcofi.io/calcofi4db/reference/suggest_next_version.md)
  : Suggest Next Version
- [`update_package_version()`](https://calcofi.io/calcofi4db/reference/update_package_version.md)
  : Synchronized Version Management for Package and Database

## Visualize

functions visualizing diagnostic outputs, particularly color coded data
tables

- [`show_fields_redefine()`](https://calcofi.io/calcofi4db/reference/show_fields_redefine.md)
  : Show fields to redefine
- [`show_source_files()`](https://calcofi.io/calcofi4db/reference/show_source_files.md)
  : Show source files
- [`show_tables_redefine()`](https://calcofi.io/calcofi4db/reference/show_tables_redefine.md)
  : Show tables to redefine

## Other

check for other functions or datasets not captured by above categories

- [`CC_DATAPACKAGE_PROFILE`](https://calcofi.io/calcofi4db/reference/CC_DATAPACKAGE_PROFILE.md)
  :

  The Data Package profile every bundle's `datapackage.json` conforms to

- [`CC_DEPTH_MAX_M`](https://calcofi.io/calcofi4db/reference/CC_DEPTH_MAX_M.md)
  : Deepest plausible sample depth in the CalCOFI region, metres

- [`CC_ID_BLOCK_SIZE`](https://calcofi.io/calcofi4db/reference/CC_ID_BLOCK_SIZE.md)
  : Rows of id space each dataset owns in a surrogate id column

- [`CC_PARQUET_WRITER`](https://calcofi.io/calcofi4db/reference/CC_PARQUET_WRITER.md)
  : Pinned parquet writer options for released tables

- [`CC_PUBLISH_FORMAT`](https://calcofi.io/calcofi4db/reference/CC_PUBLISH_FORMAT.md)
  : Pinned output format of each publisher

- [`CC_RELEASE_PREFIX`](https://calcofi.io/calcofi4db/reference/CC_RELEASE_PREFIX.md)
  [`CC_TABLES_PREFIX`](https://calcofi.io/calcofi4db/reference/CC_RELEASE_PREFIX.md)
  : Release layout prefixes (bucket-relative)

- [`CC_ROOT_ID_BLOCK_SIZE`](https://calcofi.io/calcofi4db/reference/CC_ROOT_ID_BLOCK_SIZE.md)
  :

  Rows of id space each dataset owns in `root_id`

- [`EXCEL_MAX_ROWS`](https://calcofi.io/calcofi4db/reference/EXCEL_MAX_ROWS.md)
  [`BUNDLE_XLSX_MAX_ROWS`](https://calcofi.io/calcofi4db/reference/EXCEL_MAX_ROWS.md)
  [`BUNDLE_MAX_ZIP_BYTES`](https://calcofi.io/calcofi4db/reference/EXCEL_MAX_ROWS.md)
  : Limits a bundle is held to

- [`METHODS_SECTIONS`](https://calcofi.io/calcofi4db/reference/METHODS_SECTIONS.md)
  [`METHODS_TODO`](https://calcofi.io/calcofi4db/reference/METHODS_SECTIONS.md)
  : The sections of a dataset's METHODS.md, and the line an unwritten
  one holds

- [`OBS_VIEW_COLUMNS`](https://calcofi.io/calcofi4db/reference/OBS_VIEW_COLUMNS.md)
  :

  The 18 columns of `obs`, in order

- [`add_cruise_date_span()`](https://calcofi.io/calcofi4db/reference/add_cruise_date_span.md)
  : Add the observed date span of each cruise to the cruise reference

- [`add_cruise_median_date()`](https://calcofi.io/calcofi4db/reference/add_cruise_median_date.md)
  : Stamp each cruise's median cast date, month, season and season year

- [`add_measurement_source_dataset()`](https://calcofi.io/calcofi4db/reference/add_measurement_source_dataset.md)
  : Declare that a dataset also publishes measurement types another
  dataset defined

- [`add_point_geom()`](https://calcofi.io/calcofi4db/reference/add_point_geom.md)
  : Add Point Geometry Column to a DuckDB Table

- [`add_release_citation()`](https://calcofi.io/calcofi4db/reference/add_release_citation.md)
  :

  Write the release citation into a `catalog.json` list

- [`add_sample_hex7()`](https://calcofi.io/calcofi4db/reference/add_sample_hex7.md)
  :

  Stamp `hex7` on `sample` (or any table with a position)

- [`add_sample_seafloor()`](https://calcofi.io/calcofi4db/reference/add_sample_seafloor.md)
  :

  Stamp `seafloor_depth_m` onto the sample table

- [`append_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/append_dataset_taxon.md)
  :

  Stage a dataset's taxon vocabulary in `dataset_taxon` (taxon plan D1)

- [`append_obs()`](https://calcofi.io/calcofi4db/reference/append_obs.md)
  :

  Append occurrence-headline rows into the core `obs` table

- [`append_obs_attribute()`](https://calcofi.io/calcofi4db/reference/append_obs_attribute.md)
  :

  Append sub-occurrence attribute rows into the core `obs_attribute`
  table

- [`append_sample()`](https://calcofi.io/calcofi4db/reference/append_sample.md)
  :

  Append event rows into the core `sample` dimension

- [`append_sample_measurement()`](https://calcofi.io/calcofi4db/reference/append_sample_measurement.md)
  :

  Append event-level (effort) rows into the core `sample_measurement`
  table

- [`append_sample_track()`](https://calcofi.io/calcofi4db/reference/append_sample_track.md)
  :

  Append path rows into the core `sample_track` table

- [`apply_taxon_common()`](https://calcofi.io/calcofi4db/reference/apply_taxon_common.md)
  :

  Apply the common-name precedence to the merged `taxon` table

- [`assemble_core()`](https://calcofi.io/calcofi4db/reference/assemble_core.md)
  : Assemble the whole consolidated core from the ingest shards

- [`assemble_core_table()`](https://calcofi.io/calcofi4db/reference/assemble_core_table.md)
  : Assemble one core table from its per-dataset shards

- [`assert_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/assert_dataset_catalog.md)
  :

  Stop on any non-exempt error finding from
  [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)

- [`assert_dataset_citation()`](https://calcofi.io/calcofi4db/reference/assert_dataset_citation.md)
  :

  Stop on any non-exempt error finding from
  [`check_dataset_citation()`](https://calcofi.io/calcofi4db/reference/check_dataset_citation.md)

- [`assert_dwc()`](https://calcofi.io/calcofi4db/reference/assert_dwc.md)
  : Stop when a Darwin Core check found an error

- [`assert_eml()`](https://calcofi.io/calcofi4db/reference/assert_eml.md)
  :

  Stop on any non-exempt error finding from
  [`check_eml()`](https://calcofi.io/calcofi4db/reference/check_eml.md)

- [`assert_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/assert_measurements_catalog.md)
  :

  Stop on any failing check from
  [`check_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/check_measurements_catalog.md)

- [`assert_sitemap()`](https://calcofi.io/calcofi4db/reference/assert_sitemap.md)
  :

  Stop when
  [`check_sitemap()`](https://calcofi.io/calcofi4db/reference/check_sitemap.md)
  found an error

- [`assert_stac()`](https://calcofi.io/calcofi4db/reference/assert_stac.md)
  :

  Stop when
  [`check_stac()`](https://calcofi.io/calcofi4db/reference/check_stac.md)
  found an error

- [`assert_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/assert_taxa_catalog.md)
  :

  Stop on any failing check from
  [`check_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/check_taxa_catalog.md)

- [`assign_grid_key()`](https://calcofi.io/calcofi4db/reference/assign_grid_key.md)
  : Assign Grid Key via Spatial Join

- [`bottle_spice_sigma0()`](https://calcofi.io/calcofi4db/reference/bottle_spice_sigma0.md)
  : Spice and TEOS-10 sigma-theta per bottle

- [`build_climatology()`](https://calcofi.io/calcofi4db/reference/build_climatology.md)
  :

  Build the release's `climatology` table

- [`build_coverage()`](https://calcofi.io/calcofi4db/reference/build_coverage.md)
  : The coverage cube behind the explorer's first paint

- [`build_coverage_stations()`](https://calcofi.io/calcofi4db/reference/build_coverage_stations.md)
  : The per-station coverage card: n obs by dataset x year and by
  dataset x month, for one station

- [`build_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/build_dataset_catalog.md)
  :

  Build the dataset catalog record — `datasets.json`

- [`build_datasets_sitemap()`](https://calcofi.io/calcofi4db/reference/build_datasets_sitemap.md)
  :

  Build the rows of `datasets/sitemap.xml` from the record

- [`build_eml()`](https://calcofi.io/calcofi4db/reference/build_eml.md)
  : Build one dataset's EML 2.2 document from the catalog record

- [`build_eml_catalog()`](https://calcofi.io/calcofi4db/reference/build_eml_catalog.md)
  : Build an EML document for every dataset in the catalog record

- [`build_grid_crosswalk()`](https://calcofi.io/calcofi4db/reference/build_grid_crosswalk.md)
  :

  Build the `grid_crosswalk` release table

- [`build_grid_reference()`](https://calcofi.io/calcofi4db/reference/build_grid_reference.md)
  :

  Build the shared `grid` reference table (deterministic,
  dataset-independent)

- [`build_isopycnal()`](https://calcofi.io/calcofi4db/reference/build_isopycnal.md)
  : Build the release's isopycnal table: conditions on density surfaces,
  every CTD down cast

- [`build_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/build_measurements_catalog.md)
  :

  Build the measurements catalog record (`measurements.json`)

- [`build_obs_slim()`](https://calcofi.io/calcofi4db/reference/build_obs_slim.md)
  :

  The bio or env realm of `obs`, browser-shaped — and, since 3.31.0, its
  physical store

- [`build_release_catalog()`](https://calcofi.io/calcofi4db/reference/build_release_catalog.md)
  : Build the release catalog with per-table hashes and objects

- [`build_sample_root()`](https://calcofi.io/calcofi4db/reference/build_sample_root.md)
  : Root sampling events with an integer id

- [`build_sample_spatial()`](https://calcofi.io/calcofi4db/reference/build_sample_spatial.md)
  : Exact polygon membership of every root sample, one layer at a time

- [`build_spatial_layers()`](https://calcofi.io/calcofi4db/reference/build_spatial_layers.md)
  :

  The explorer's boundary-layer sidecar: the registry joined with the
  release's `spatial` table

- [`build_stac()`](https://calcofi.io/calcofi4db/reference/build_stac.md)
  : Build the static STAC catalog of a release

- [`build_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/build_taxa_catalog.md)
  :

  Build the species catalog record (`taxa.json`)

- [`build_taxon_group()`](https://calcofi.io/calcofi4db/reference/build_taxon_group.md)
  :

  Build the `taxon_group` grouping table (many taxa per group) from the
  registry

- [`build_taxon_hierarchy()`](https://calcofi.io/calcofi4db/reference/build_taxon_hierarchy.md)
  : Build Taxon Hierarchy from Local spp.duckdb via Recursive CTEs

- [`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md)
  :

  Build the unified `taxon` reference table

- [`build_taxon_table()`](https://calcofi.io/calcofi4db/reference/build_taxon_table.md)
  : Build Taxonomic Hierarchy Table from WoRMS

- [`build_versions_json()`](https://calcofi.io/calcofi4db/reference/build_versions_json.md)
  :

  Build the `versions.json` register of every release under a prefix

- [`bundle_borrow_meta()`](https://calcofi.io/calcofi4db/reference/bundle_borrow_meta.md)
  : Describe borrowed columns with their store table's metadata

- [`bundle_build_tables()`](https://calcofi.io/calcofi4db/reference/bundle_build_tables.md)
  : Build a dataset's bundle tables in a DuckDB connection

- [`bundle_citation()`](https://calcofi.io/calcofi4db/reference/bundle_citation.md)
  : The citation a dataset's bundle carries

- [`bundle_columns()`](https://calcofi.io/calcofi4db/reference/bundle_columns.md)
  : The column dictionary of a dataset's bundle

- [`bundle_datapackage()`](https://calcofi.io/calcofi4db/reference/bundle_datapackage.md)
  :

  The `datapackage.json` of a dataset's bundle

- [`bundle_field_type()`](https://calcofi.io/calcofi4db/reference/bundle_field_type.md)
  : The Table Schema field type of a DuckDB column type

- [`bundle_file_name()`](https://calcofi.io/calcofi4db/reference/bundle_file_name.md)
  : The file name of a dataset's bundle

- [`bundle_format_decision()`](https://calcofi.io/calcofi4db/reference/bundle_format_decision.md)
  : Which formats a dataset's bundle is offered in, and why one is not

- [`bundle_formats()`](https://calcofi.io/calcofi4db/reference/bundle_formats.md)
  : The download formats a dataset bundle can be written in

- [`bundle_key_checks()`](https://calcofi.io/calcofi4db/reference/bundle_key_checks.md)
  : Check a release's declared keys on a bundle's own tables

- [`bundle_license()`](https://calcofi.io/calcofi4db/reference/bundle_license.md)
  : The licence a dataset's bundle carries, in words

- [`bundle_manifest_entry()`](https://calcofi.io/calcofi4db/reference/bundle_manifest_entry.md)
  : One dataset's entry in the bundle manifest the website reads

- [`BUNDLE_OBS_BORROW`](https://calcofi.io/calcofi4db/reference/bundle_obs_borrow.md)
  [`bundle_obs_borrow()`](https://calcofi.io/calcofi4db/reference/bundle_obs_borrow.md)
  :

  Borrow the store's own columns back onto a bundle's `obs`

- [`bundle_plan()`](https://calcofi.io/calcofi4db/reference/bundle_plan.md)
  : Plan a dataset's bundle: which tables, cut how, and what is left out

- [`bundle_readme()`](https://calcofi.io/calcofi4db/reference/bundle_readme.md)
  : The README of a dataset's bundle

- [`bundle_table_signatures()`](https://calcofi.io/calcofi4db/reference/bundle_table_signatures.md)
  : Row signatures of a dataset's bundle tables, for its fingerprint

- [`bundle_zip()`](https://calcofi.io/calcofi4db/reference/bundle_zip.md)
  : Zip files so the same content always gives the same bytes

- [`canonical_path()`](https://calcofi.io/calcofi4db/reference/canonical_path.md)
  : Canonical (content-addressed) object path for a table or partition

- [`catalog_findings()`](https://calcofi.io/calcofi4db/reference/catalog_findings.md)
  :

  The findings
  [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  can report, with their level

- [`cc_calcofi_to_lonlat()`](https://calcofi.io/calcofi4db/reference/cc_calcofi_to_lonlat.md)
  : Convert CalCOFI line/station to longitude/latitude

- [`cc_lonlat_to_calcofi()`](https://calcofi.io/calcofi4db/reference/cc_lonlat_to_calcofi.md)
  : Convert longitude/latitude to CalCOFI line/station

- [`cc_station_regions()`](https://calcofi.io/calcofi4db/reference/cc_station_regions.md)
  : Region polygons from a station-membership list

- [`check_core_pk_unique()`](https://calcofi.io/calcofi4db/reference/check_core_pk_unique.md)
  : Fail unless every core table is unique on its primary key

- [`check_cruise_key_integrity()`](https://calcofi.io/calcofi4db/reference/check_cruise_key_integrity.md)
  :

  Fail (or ratchet) the release on a `cruise_key` that does not hold up

- [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  : Check every record of the dataset catalog

- [`check_dataset_citation()`](https://calcofi.io/calcofi4db/reference/check_dataset_citation.md)
  : Check every dataset's citation, license and DOI, structurally and
  against its authority

- [`check_dataset_consent()`](https://calcofi.io/calcofi4db/reference/check_dataset_consent.md)
  : The consent gate: no dataset reaches the public database before its
  provider accepts

- [`check_dataset_meta_split()`](https://calcofi.io/calcofi4db/reference/check_dataset_meta_split.md)
  :

  Assert that no notebook still carries a descriptive `dataset_meta` key

- [`check_dataset_methods()`](https://calcofi.io/calcofi4db/reference/check_dataset_methods.md)
  : Does every dataset have its METHODS.md, with every section

- [`check_depth_bounds()`](https://calcofi.io/calcofi4db/reference/check_depth_bounds.md)
  : Check depth coordinates against an absolute range

- [`check_depth_vs_seafloor()`](https://calcofi.io/calcofi4db/reference/check_depth_vs_seafloor.md)
  : Find samples deeper than the seafloor at their position

- [`check_eml()`](https://calcofi.io/calcofi4db/reference/check_eml.md)
  : Check one dataset's EML document

- [`check_eml_catalog()`](https://calcofi.io/calcofi4db/reference/check_eml_catalog.md)
  : Check every dataset's EML document

- [`check_grid_crosswalk()`](https://calcofi.io/calcofi4db/reference/check_grid_crosswalk.md)
  : Gate the grid crosswalk

- [`check_grid_key_assignment()`](https://calcofi.io/calcofi4db/reference/check_grid_key_assignment.md)
  : Check that every keyed sample sits in the cell its key names

- [`check_id_blocks()`](https://calcofi.io/calcofi4db/reference/check_id_blocks.md)
  : Check that every surrogate id sits in its dataset's block

- [`check_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/check_measurements_catalog.md)
  :

  Check a `measurements.json` against the release it was built from

- [`check_obs_pair_parity()`](https://calcofi.io/calcofi4db/reference/check_obs_pair_parity.md)
  :

  Assert that `obs_bio` + `obs_env` hold exactly the rows of `obs`

- [`check_registry_na_strings()`](https://calcofi.io/calcofi4db/reference/check_registry_na_strings.md)
  : Reject sentinel strings that should have been empty cells

- [`check_release_objects()`](https://calcofi.io/calcofi4db/reference/check_release_objects.md)
  : Check a release catalog's objects as published

- [`check_release_relationships()`](https://calcofi.io/calcofi4db/reference/check_release_relationships.md)
  : Measure every declared primary and foreign key on the frozen tables

- [`check_sample_hex7()`](https://calcofi.io/calcofi4db/reference/check_sample_hex7.md)
  :

  Check `hex7` on `sample` and `sample_root` against the positions and
  against the observations

- [`check_seafloor_nulls()`](https://calcofi.io/calcofi4db/reference/check_seafloor_nulls.md)
  :

  Classify the samples whose `seafloor_depth_m` is NULL, by cause

- [`check_site_key_format()`](https://calcofi.io/calcofi4db/reference/check_site_key_format.md)
  :

  Fail unless every non-NULL `site_key` is in its canonical spelling

- [`check_sitemap()`](https://calcofi.io/calcofi4db/reference/check_sitemap.md)
  : Check a generated sitemap

- [`check_stac()`](https://calcofi.io/calcofi4db/reference/check_stac.md)
  : Validate a written STAC catalog

- [`check_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/check_taxa_catalog.md)
  :

  Check a `taxa.json` against the release it was built from

- [`check_variable_registry()`](https://calcofi.io/calcofi4db/reference/check_variable_registry.md)
  :

  Check `metadata/variable.csv` against `metadata/measurement_type.csv`

- [`citation_findings()`](https://calcofi.io/calcofi4db/reference/citation_findings.md)
  [`citation_error_findings()`](https://calcofi.io/calcofi4db/reference/citation_findings.md)
  :

  The findings
  [`check_dataset_citation()`](https://calcofi.io/calcofi4db/reference/check_dataset_citation.md)
  can report, with their level

- [`classify_portal()`](https://calcofi.io/calcofi4db/reference/classify_portal.md)
  : Which portal family a URL belongs to

- [`clean_taxon_name()`](https://calcofi.io/calcofi4db/reference/clean_taxon_name.md)
  : Normalize a source taxon name for an authority lookup

- [`cogo_destination()`](https://calcofi.io/calcofi4db/reference/cogo_destination.md)
  : Destination point from a position, a true bearing and a distance

- [`cogo_true_bearing()`](https://calcofi.io/calcofi4db/reference/cogo_true_bearing.md)
  : True bearing from the ship's heading and a sighting's angle off the
  bow

- [`combine_sensor_pair()`](https://calcofi.io/calcofi4db/reference/combine_sensor_pair.md)
  [`combine_sensor_pair_sql()`](https://calcofi.io/calcofi4db/reference/combine_sensor_pair.md)
  : Combine a CTD sensor pair by the provider's quality flags

- [`compat_event_sql()`](https://calcofi.io/calcofi4db/reference/compat_event_sql.md)
  :

  Rebuild a per-dataset event table as a VIEW over the core `sample`

- [`compat_measurement_sql()`](https://calcofi.io/calcofi4db/reference/compat_measurement_sql.md)
  :

  Rebuild a per-dataset measurement table as a VIEW over `obs`

- [`complete_cruise_reference()`](https://calcofi.io/calcofi4db/reference/complete_cruise_reference.md)
  :

  Complete the `cruise` reference with cruises no SWFSC site row names

- [`core_output_tables()`](https://calcofi.io/calcofi4db/reference/core_output_tables.md)
  : Core tables an ingest writes to parquet

- [`core_relationships()`](https://calcofi.io/calcofi4db/reference/core_relationships.md)
  : PK/FK spec for the consolidated core tables

- [`core_shard_paths()`](https://calcofi.io/calcofi4db/reference/core_shard_paths.md)
  : Find the per-dataset parquet shards for a core table

- [`correct_cruise_ship()`](https://calcofi.io/calcofi4db/reference/correct_cruise_ship.md)
  : Correct a source's ship code on one cruise only

- [`cruise_quarter_sql()`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md)
  [`cruise_season_sql()`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md)
  [`cruise_season_year_sql()`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md)
  [`cruise_quarter()`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md)
  [`CC_SEASONS`](https://calcofi.io/calcofi4db/reference/cruise_quarter_sql.md)
  : The seasons every CalCOFI anomaly and season filter use: DJF, MAM,
  JJA, SON

- [`ctd_chl_max()`](https://calcofi.io/calcofi4db/reference/ctd_chl_max.md)
  : Depth of the chlorophyll-a maximum (DCM) of one CTD cast

- [`ctd_geostrophic()`](https://calcofi.io/calcofi4db/reference/ctd_geostrophic.md)
  : Relative geostrophic velocity between adjacent CTD stations

- [`ctd_hypoxic_depth()`](https://calcofi.io/calcofi4db/reference/ctd_hypoxic_depth.md)
  : Hypoxic boundary depths of one CTD cast

- [`ctd_integrate()`](https://calcofi.io/calcofi4db/reference/ctd_integrate.md)
  : Depth-integrate one CTD cast's profile

- [`ctd_map_columns()`](https://calcofi.io/calcofi4db/reference/ctd_map_columns.md)
  : Map an uploaded file's columns onto measurement types

- [`ctd_mld()`](https://calcofi.io/calcofi4db/reference/ctd_mld.md) :
  Mixed-layer depth of one CTD cast (threshold criterion)

- [`ctd_n2()`](https://calcofi.io/calcofi4db/reference/ctd_n2.md) :
  Buoyancy frequency squared (N^2) of one CTD cast, TEOS-10

- [`ctd_pycnocline()`](https://calcofi.io/calcofi4db/reference/ctd_pycnocline.md)
  : Pycnocline depth and maximum N^2 of one CTD cast

- [`ctd_sigma_theta_ave()`](https://calcofi.io/calcofi4db/reference/ctd_sigma_theta_ave.md)
  : Averaged sigma-theta from a CTD sensor pair

- [`ctd_spice()`](https://calcofi.io/calcofi4db/reference/ctd_spice.md)
  : Spice (spiciness at 0 dbar, TEOS-10) per CTD sample

- [`ctd_upload_to_core()`](https://calcofi.io/calcofi4db/reference/ctd_upload_to_core.md)
  :

  Project an uploaded file into the core `obs` / `sample` shape

- [`dataset_distributions()`](https://calcofi.io/calcofi4db/reference/dataset_distributions.md)
  : Every endpoint of one dataset, measured and curated

- [`dataset_meta_descriptive_keys()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md)
  [`dataset_meta_structural_keys()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md)
  [`collection_statuses()`](https://calcofi.io/calcofi4db/reference/dataset_meta_descriptive_keys.md)
  :

  The `dataset_meta` keys that live in the descriptive sidecar, not the
  notebook

- [`dataset_methods_path()`](https://calcofi.io/calcofi4db/reference/dataset_methods_path.md)
  : Where a dataset's METHODS.md is

- [`dataset_methods_url()`](https://calcofi.io/calcofi4db/reference/dataset_methods_url.md)
  : The public address of a dataset's METHODS.md

- [`dataset_since_versions()`](https://calcofi.io/calcofi4db/reference/dataset_since_versions.md)
  : The first release each dataset appeared in

- [`declare_measurement_bounds()`](https://calcofi.io/calcofi4db/reference/declare_measurement_bounds.md)
  :

  Declare `valid_min` / `valid_max` on measurement types that already
  exist

- [`declare_measurement_fields()`](https://calcofi.io/calcofi4db/reference/declare_measurement_fields.md)
  :

  Declare `category` / `variable` / `derivation` / `is_canonical` / NERC
  ids on measurement types that already exist

- [`derive_cruise_key_on_casts()`](https://calcofi.io/calcofi4db/reference/derive_cruise_key_on_casts.md)
  : Derive Cruise Key on Bottle Casts via Ship Matching

- [`derive_registration_id()`](https://calcofi.io/calcofi4db/reference/derive_registration_id.md)
  : The identifier a portal knows a dataset by, read off its own URL

- [`diff_stage_vs_release()`](https://calcofi.io/calcofi4db/reference/diff_stage_vs_release.md)
  [`diff_stage_vs_release_rows()`](https://calcofi.io/calcofi4db/reference/diff_stage_vs_release.md)
  : Diff an ingest's staged output against a published release

- [`discover_sample_levels()`](https://calcofi.io/calcofi4db/reference/discover_sample_levels.md)
  :

  Discover a dataset's sampling hierarchy from the core `sample` table

- [`distribution_changes()`](https://calcofi.io/calcofi4db/reference/distribution_changes.md)
  : What changed since the last observation

- [`distribution_kinds()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md)
  [`distribution_portals()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md)
  [`distribution_statuses()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md)
  [`registration_statuses()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md)
  [`holding_statuses()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md)
  [`visibility_values()`](https://calcofi.io/calcofi4db/reference/distribution_kinds.md)
  : The controlled vocabularies of the dataset catalog registries

- [`distribution_targets()`](https://calcofi.io/calcofi4db/reference/distribution_targets.md)
  : Every external endpoint worth observing: the registry plus the
  holdings' links

- [`dwc_absence_rule()`](https://calcofi.io/calcofi4db/reference/dwc_absence_rule.md)
  :

  Which `occurrenceStatus` rule a dataset falls under

- [`dwc_archive()`](https://calcofi.io/calcofi4db/reference/dwc_archive.md)
  : Write a Darwin Core Archive and its manifest

- [`dwc_check()`](https://calcofi.io/calcofi4db/reference/dwc_check.md)
  : Check an archive's three tables before it is written

- [`dwc_datasets()`](https://calcofi.io/calcofi4db/reference/dwc_datasets.md)
  : The biological datasets a Darwin Core Archive can be built for

- [`dwc_emof()`](https://calcofi.io/calcofi4db/reference/dwc_emof.md) :
  Build the ExtendedMeasurementOrFact extension for one dataset

- [`dwc_event()`](https://calcofi.io/calcofi4db/reference/dwc_event.md)
  : Build the Darwin Core Event core for one dataset

- [`dwc_findings()`](https://calcofi.io/calcofi4db/reference/dwc_findings.md)
  :

  The findings
  [`dwc_check()`](https://calcofi.io/calcofi4db/reference/dwc_check.md)
  can report, with their level

- [`dwc_manifest_status()`](https://calcofi.io/calcofi4db/reference/dwc_manifest_status.md)
  : Read a Darwin Core Archive manifest and say whether the OBIS copy is
  current

- [`dwc_meta_xml()`](https://calcofi.io/calcofi4db/reference/dwc_meta_xml.md)
  :

  Generate `meta.xml` for an Event-core archive

- [`dwc_occurrence()`](https://calcofi.io/calcofi4db/reference/dwc_occurrence.md)
  : Build the Darwin Core Occurrence extension for one dataset

- [`dwc_registries()`](https://calcofi.io/calcofi4db/reference/dwc_registries.md)
  : Read the three registries a Darwin Core Archive needs

- [`dwc_term_map()`](https://calcofi.io/calcofi4db/reference/dwc_term_map.md)
  : The Darwin Core term URI for every column the archive can carry

- [`eml_contact_address()`](https://calcofi.io/calcofi4db/reference/eml_contact_address.md)
  : The CalCOFI role address used as the EML contact of last resort

- [`eml_findings()`](https://calcofi.io/calcofi4db/reference/eml_findings.md)
  :

  The findings
  [`check_eml()`](https://calcofi.io/calcofi4db/reference/check_eml.md)
  can report, with their level

- [`ensure_interim_ships()`](https://calcofi.io/calcofi4db/reference/ensure_interim_ships.md)
  : Ensure Interim Ship Entries for Unmatched Ships

- [`ensure_measurement_taxon()`](https://calcofi.io/calcofi4db/reference/ensure_measurement_taxon.md)
  :

  Stage the `_measurement_taxon` crosswalk in a connection

- [`ensure_taxon_common()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_common.md)
  : Fetch and cache vernacular (common) names from WoRMS

- [`ensure_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_lineage.md)
  :

  Materialize the WoRMS/ITIS lineage
  [`build_taxon_reference()`](https://calcofi.io/calcofi4db/reference/build_taxon_reference.md)
  reads

- [`ensure_taxon_xref()`](https://calcofi.io/calcofi4db/reference/ensure_taxon_xref.md)
  :

  Materialize the authority cross-reference `.taxon_norm_sources()`
  reads

- [`erddap_globals()`](https://calcofi.io/calcofi4db/reference/erddap_globals.md)
  : The ERDDAP global attributes of one dataset, from the same record

- [`erddap_grain_description()`](https://calcofi.io/calcofi4db/reference/erddap_grain_description.md)
  : What one ERDDAP grain means, in a sentence

- [`export_release_parquet()`](https://calcofi.io/calcofi4db/reference/export_release_parquet.md)
  : Deterministic parquet export of one released table

- [`fetch_bundle_manifest()`](https://calcofi.io/calcofi4db/reference/fetch_bundle_manifest.md)
  :

  The bundle manifest of every dataset published by `publish_to-zip.qmd`

- [`fetch_erddap_datasets()`](https://calcofi.io/calcofi4db/reference/fetch_erddap_datasets.md)
  [`parse_erddap_all_datasets()`](https://calcofi.io/calcofi4db/reference/fetch_erddap_datasets.md)
  :

  What ERDDAP serves now: `allDatasets` as a table

- [`fetch_netcdf_manifests()`](https://calcofi.io/calcofi4db/reference/fetch_netcdf_manifests.md)
  :

  The netCDF `manifests.json` of every dataset published by
  `publish_to-netcdf.qmd`

- [`fetch_ship_ices()`](https://calcofi.io/calcofi4db/reference/fetch_ship_ices.md)
  : Fetch Ship Codes from ICES Reference Codes API

- [`fetch_taxon_lineage()`](https://calcofi.io/calcofi4db/reference/fetch_taxon_lineage.md)
  : Fetch (and cache) the WoRMS/ITIS lineage for a set of taxon ids

- [`fetch_taxon_xref()`](https://calcofi.io/calcofi4db/reference/fetch_taxon_xref.md)
  : Fetch (and cache) the WoRMS \<-\> ITIS cross-reference for a set of
  taxa

- [`format_bbox()`](https://calcofi.io/calcofi4db/reference/format_bbox.md)
  : Format a Bounding Box as a Human-Readable Extent

- [`freeze_plan()`](https://calcofi.io/calcofi4db/reference/freeze_plan.md)
  : Decide, per object, whether to upload or reuse

- [`gcs_copy_many()`](https://calcofi.io/calcofi4db/reference/gcs_copy_many.md)
  : Copy many objects to GCS, several at a time, and check that each
  arrived

- [`grid_crosswalk()`](https://calcofi.io/calcofi4db/reference/grid_crosswalk.md)
  : Area crosswalk between two grids

- [`h3_parent_sql()`](https://calcofi.io/calcofi4db/reference/h3_parent_sql.md)
  : H3 parent of a cell as plain SQL (no extension)

- [`holdings_from_sidecars()`](https://calcofi.io/calcofi4db/reference/holdings_from_sidecars.md)
  [`write_holdings_csv()`](https://calcofi.io/calcofi4db/reference/holdings_from_sidecars.md)
  :

  The `holdings.csv` index, generated from the holding sidecars

- [`infer_ship_by_occupation()`](https://calcofi.io/calcofi4db/reference/infer_ship_by_occupation.md)
  : Infer a ship-less event's ship from the station occupation it
  matches

- [`license_statuses()`](https://calcofi.io/calcofi4db/reference/license_statuses.md)
  :

  The allowed `status` values of `metadata/license.csv`

- [`load_gcs_parquet_to_duckdb()`](https://calcofi.io/calcofi4db/reference/load_gcs_parquet_to_duckdb.md)
  : Load a GCS Parquet File into DuckDB

- [`mark_taxon_common_manual()`](https://calcofi.io/calcofi4db/reference/mark_taxon_common_manual.md)
  :

  Tag the hand-picked rows of the registry as `source = "manual"`

- [`match_by_site_datetime()`](https://calcofi.io/calcofi4db/reference/match_by_site_datetime.md)
  : Match Records to a Reference Table by Key + Datetime Window

- [`match_cruise_by_track()`](https://calcofi.io/calcofi4db/reference/match_cruise_by_track.md)
  : Match Records to a Cruise by Space-Time Proximity to an
  Occupied-Station Track

- [`match_nearest_by_depth()`](https://calcofi.io/calcofi4db/reference/match_nearest_by_depth.md)
  : Match Records to the Nearest Reference Row Along a Continuous Axis

- [`match_ships()`](https://calcofi.io/calcofi4db/reference/match_ships.md)
  : Match Ship Codes Across Datasets Using Multi-Source References

- [`match_station_occupation()`](https://calcofi.io/calcofi4db/reference/match_station_occupation.md)
  :

  Stamp `sample.station_uuid`: the SWFSC station occupation an event
  belongs to

- [`measurement_flags()`](https://calcofi.io/calcofi4db/reference/measurement_flags.md)
  :

  The `flags[]` a `measurements.json` measurement (a page) can carry

- [`measurement_related_reasons()`](https://calcofi.io/calcofi4db/reference/measurement_related_reasons.md)
  : Why two measurement keys sharing a NERC P01 concept are kept apart

- [`measurement_series_flags()`](https://calcofi.io/calcofi4db/reference/measurement_series_flags.md)
  :

  The `flags[]` a `measurements.json` series can carry

- [`measurement_var_meta()`](https://calcofi.io/calcofi4db/reference/measurement_var_meta.md)
  :

  CF variable metadata from the `measurement_type` registry

- [`measurements_catalog_checks()`](https://calcofi.io/calcofi4db/reference/measurements_catalog_checks.md)
  :

  The checks
  [`check_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/check_measurements_catalog.md)
  runs, with their level

- [`merge_dataset_meta()`](https://calcofi.io/calcofi4db/reference/merge_dataset_meta.md)
  :

  Merge a notebook's structural `dataset_meta` with its descriptive
  sidecar

- [`merge_source_datasets()`](https://calcofi.io/calcofi4db/reference/merge_source_datasets.md)
  :

  Add a dataset to a measurement type's `_source_datasets`, keeping the
  others

- [`merge_taxon_shards()`](https://calcofi.io/calcofi4db/reference/merge_taxon_shards.md)
  :

  Merge the per-dataset `taxon` shards into one authoritative reference

- [`methods_skeleton()`](https://calcofi.io/calcofi4db/reference/methods_skeleton.md)
  : A first METHODS.md for a dataset, filled only from what its record
  already states

- [`nc_global_atts()`](https://calcofi.io/calcofi4db/reference/nc_global_atts.md)
  : Build the CF/ACDD global attributes for a published dataset

- [`nc_level_put()`](https://calcofi.io/calcofi4db/reference/nc_level_put.md)
  :

  Write the data and attributes for one level defined by
  [`nc_level_vars()`](https://calcofi.io/calcofi4db/reference/nc_level_vars.md)

- [`nc_level_vars()`](https://calcofi.io/calcofi4db/reference/nc_level_vars.md)
  : Build the variable definitions for one level of a nested dataset

- [`nc_profile_atts()`](https://calcofi.io/calcofi4db/reference/nc_profile_atts.md)
  : Write the CF Discrete-Sampling-Geometry attributes

- [`nc_profile_def()`](https://calcofi.io/calcofi4db/reference/nc_profile_def.md)
  : Define a CF Discrete-Sampling-Geometry file (profile or trajectory)

- [`nc_profile_write()`](https://calcofi.io/calcofi4db/reference/nc_profile_write.md)
  : Write one chunk of a CF profile file

- [`normalize_citation()`](https://calcofi.io/calcofi4db/reference/normalize_citation.md)
  : Normalize a citation string for comparison

- [`normalize_site_key()`](https://calcofi.io/calcofi4db/reference/normalize_site_key.md)
  :

  Normalize `site_key` strings in R

- [`ns_key()`](https://calcofi.io/calcofi4db/reference/ns_key.md) :

  Namespaced `sample_key` expression: `dataset_key:sample_type:id`

- [`obs_view_sql()`](https://calcofi.io/calcofi4db/reference/obs_view_sql.md)
  :

  `obs` as a view over `obs_bio` + `obs_env`

- [`obs_wide_sql()`](https://calcofi.io/calcofi4db/reference/obs_wide_sql.md)
  :

  SQL that widens long `obs` rows into one column per measurement type

- [`observation_statuses()`](https://calcofi.io/calcofi4db/reference/observation_statuses.md)
  : The statuses an observation can report

- [`observe_distributions()`](https://calcofi.io/calcofi4db/reference/observe_distributions.md)
  : Ask every portal what it says about our external copies

- [`observe_methods()`](https://calcofi.io/calcofi4db/reference/observe_methods.md)
  :

  The observation methods `portal.csv` may declare

- [`observed_coverage()`](https://calcofi.io/calcofi4db/reference/observed_coverage.md)
  : Measure Observed Temporal and Spatial Coverage per Dataset

- [`parse_edi_cite()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md)
  [`parse_erddap_das()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md)
  [`parse_ncei_landing()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md)
  [`parse_datacite()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md)
  [`parse_doi_bibliography()`](https://calcofi.io/calcofi4db/reference/parse_edi_cite.md)
  : Parse a resolver's response into the fields the citation cache
  carries

- [`parse_registration()`](https://calcofi.io/calcofi4db/reference/parse_registration.md)
  :

  Parse one `publish_*` cell of `dataset_status.csv`

- [`plan_dataset_netcdf()`](https://calcofi.io/calcofi4db/reference/plan_dataset_netcdf.md)
  : Plan the netCDF shape for a dataset

- [`profile_threshold_depth()`](https://calcofi.io/calcofi4db/reference/profile_threshold_depth.md)
  : Depth at which a profile reaches a threshold: the nitracline and
  hypoxic-boundary rule

- [`promote_unreleased()`](https://calcofi.io/calcofi4db/reference/promote_unreleased.md)
  :

  Turn `# Unreleased` into the section for a version being cut

- [`prune_taxon_shard()`](https://calcofi.io/calcofi4db/reference/prune_taxon_shard.md)
  : Prune the taxa references to one dataset's shard

- [`publish_code_parts()`](https://calcofi.io/calcofi4db/reference/publish_code_parts.md)
  : Digest a publisher's own code

- [`publish_data_parts()`](https://calcofi.io/calcofi4db/reference/publish_data_parts.md)
  : One dataset's data inputs, table by table

- [`publish_decide()`](https://calcofi.io/calcofi4db/reference/publish_decide.md)
  : Reuse a dataset's previous build, or rebuild it?

- [`publish_fingerprint()`](https://calcofi.io/calcofi4db/reference/publish_fingerprint.md)
  : Fingerprint what one dataset's published output is a function of

- [`publish_object_path()`](https://calcofi.io/calcofi4db/reference/publish_object_path.md)
  : Content-addressed path of a published object

- [`publish_object_signatures()`](https://calcofi.io/calcofi4db/reference/publish_object_signatures.md)
  : Per-dataset row signatures of a release's objects

- [`publish_objects_plan()`](https://calcofi.io/calcofi4db/reference/publish_objects_plan.md)
  : Decide, per published object, whether to upload it or point at the
  one already there

- [`publish_record_digest()`](https://calcofi.io/calcofi4db/reference/publish_record_digest.md)
  : Digest a dataset's catalog record, ignoring what changes every
  release

- [`publish_release_notes()`](https://calcofi.io/calcofi4db/reference/publish_release_notes.md)
  : Render and (re)publish RELEASE_NOTES.md for a version

- [`publish_table_signatures()`](https://calcofi.io/calcofi4db/reference/publish_table_signatures.md)
  : Per-dataset row signatures of tables already in a connection

- [`publish_upload_status()`](https://calcofi.io/calcofi4db/reference/publish_upload_status.md)
  : Does a portal need a fresh upload?

- [`qc_cast_base()`](https://calcofi.io/calcofi4db/reference/qc_cast_base.md)
  :

  Strip the direction suffix from a CTD cast `sample_key`

- [`qc_cast_direction()`](https://calcofi.io/calcofi4db/reference/qc_cast_direction.md)
  :

  Direction of a CTD cast `sample_key`

- [`qc_cast_profile()`](https://calcofi.io/calcofi4db/reference/qc_cast_profile.md)
  : Fetch one physical cast's profile, both directions

- [`qc_parse_params()`](https://calcofi.io/calcofi4db/reference/qc_parse_params.md)
  :

  Parse a rule's `params` cell into a named list

- [`qc_present_types()`](https://calcofi.io/calcofi4db/reference/qc_present_types.md)
  : Which measurement types actually exist for a dataset

- [`qc_read_rules()`](https://calcofi.io/calcofi4db/reference/qc_read_rules.md)
  : Read the rule registry, attaching SQL text and parsed params

- [`qc_render_sql()`](https://calcofi.io/calcofi4db/reference/qc_render_sql.md)
  :

  Substitute `{{param}}` placeholders into a rule's SQL

- [`qc_run_all()`](https://calcofi.io/calcofi4db/reference/qc_run_all.md)
  : Run every rule in a registry, one at a time

- [`qc_run_rule()`](https://calcofi.io/calcofi4db/reference/qc_run_rule.md)
  : Execute one rule, returning its findings

- [`qc_stage_reference()`](https://calcofi.io/calcofi4db/reference/qc_stage_reference.md)
  : Stage the QC reference tables a rule registry expects

- [`qc_summarize()`](https://calcofi.io/calcofi4db/reference/qc_summarize.md)
  : Collapse rule results into one row per rule

- [`qc_upload_con()`](https://calcofi.io/calcofi4db/reference/qc_upload_con.md)
  : A connection an uploaded cast can be QC'd on

- [`question_statuses()`](https://calcofi.io/calcofi4db/reference/question_statuses.md)
  [`question_priorities()`](https://calcofi.io/calcofi4db/reference/question_statuses.md)
  : The controlled vocabulary of the question registry

- [`questions_datatable()`](https://calcofi.io/calcofi4db/reference/questions_datatable.md)
  : Render a question registry as the standard notebook table

- [`read_catalog_registries()`](https://calcofi.io/calcofi4db/reference/read_catalog_registries.md)
  : Read every registry the dataset catalog joins

- [`read_ctd_upload()`](https://calcofi.io/calcofi4db/reference/read_ctd_upload.md)
  : Read any supported CTD upload

- [`read_dataset_methods()`](https://calcofi.io/calcofi4db/reference/read_dataset_methods.md)
  : A dataset's METHODS.md, as a bundle carries it

- [`read_dataset_sidecar()`](https://calcofi.io/calcofi4db/reference/read_dataset_sidecar.md)
  :

  Read one descriptive sidecar,
  `metadata/{provider}/{dataset}/dataset_meta.yml`

- [`read_dataset_sidecars()`](https://calcofi.io/calcofi4db/reference/read_dataset_sidecars.md)
  :

  Read every descriptive sidecar under a `metadata/` root

- [`read_dataset_status()`](https://calcofi.io/calcofi4db/reference/read_dataset_status.md)
  :

  Read `metadata/dataset_status.csv`, the pipeline-stage tracker

- [`read_distribution_observed()`](https://calcofi.io/calcofi4db/reference/read_distribution_observed.md)
  :

  Read `metadata/distribution_observed.json`

- [`read_distribution_registry()`](https://calcofi.io/calcofi4db/reference/read_distribution_registry.md)
  :

  Read `metadata/distribution.csv`, the curated endpoints per dataset

- [`read_gazetteer_layer()`](https://calcofi.io/calcofi4db/reference/read_gazetteer_layer.md)
  : Read one gazetteer layer, pinned and verified

- [`read_gear_registry()`](https://calcofi.io/calcofi4db/reference/read_gear_registry.md)
  [`dataset_gear()`](https://calcofi.io/calcofi4db/reference/read_gear_registry.md)
  :

  Read `metadata/gear.csv`, the net-gear registry

- [`read_id_blocks()`](https://calcofi.io/calcofi4db/reference/read_id_blocks.md)
  : Read the id-block registry

- [`read_license_registry()`](https://calcofi.io/calcofi4db/reference/read_license_registry.md)
  :

  Read `metadata/license.csv`, the registry of dataset licenses

- [`read_life_stage_registry()`](https://calcofi.io/calcofi4db/reference/read_life_stage_registry.md)
  :

  Read `metadata/life_stage.csv`, the life-stage registry

- [`read_measurement_chem()`](https://calcofi.io/calcofi4db/reference/read_measurement_chem.md)
  :

  Read `metadata/measurement_chem.csv`

- [`read_measurement_face()`](https://calcofi.io/calcofi4db/reference/read_measurement_face.md)
  :

  Read `metadata/measurement_face.csv`

- [`read_measurement_method()`](https://calcofi.io/calcofi4db/reference/read_measurement_method.md)
  :

  Read `metadata/measurement_method.csv`

- [`read_measurement_scale()`](https://calcofi.io/calcofi4db/reference/read_measurement_scale.md)
  :

  Read `metadata/measurement_scale.csv`

- [`read_measurement_type()`](https://calcofi.io/calcofi4db/reference/read_measurement_type.md)
  :

  Read `metadata/measurement_type.csv`, refusing a corrupted registry

- [`read_measurement_why()`](https://calcofi.io/calcofi4db/reference/read_measurement_why.md)
  :

  Read `metadata/measurement_why.csv`

- [`read_notebook_display()`](https://calcofi.io/calcofi4db/reference/read_notebook_display.md)
  : Read the display keys each ingest notebook declares

- [`read_portal_registry()`](https://calcofi.io/calcofi4db/reference/read_portal_registry.md)
  :

  Read `metadata/portal.csv`, the portal capability registry

- [`read_questions()`](https://calcofi.io/calcofi4db/reference/read_questions.md)
  :

  Read a dataset's `questions.csv`, validated and ranked

- [`read_sbe_asc()`](https://calcofi.io/calcofi4db/reference/read_sbe_asc.md)
  :

  Read a Sea-Bird `.asc` ASCII export

- [`read_sbe_btl()`](https://calcofi.io/calcofi4db/reference/read_sbe_btl.md)
  :

  Read a Sea-Bird `.btl` bottle summary

- [`read_sbe_cnv()`](https://calcofi.io/calcofi4db/reference/read_sbe_cnv.md)
  :

  Read a Sea-Bird `.cnv` converted data file

- [`read_sbe_header()`](https://calcofi.io/calcofi4db/reference/read_sbe_header.md)
  :

  Parse a Sea-Bird `*` / `**` header block

- [`read_taxon_common()`](https://calcofi.io/calcofi4db/reference/read_taxon_common.md)
  : Read the vernacular-name registry

- [`read_taxon_group_rules()`](https://calcofi.io/calcofi4db/reference/read_taxon_group_rules.md)
  :

  Read the `taxon_group` rule registry (`metadata/taxon_group.csv`)

- [`read_variable()`](https://calcofi.io/calcofi4db/reference/read_variable.md)
  :

  Read `metadata/variable.csv`, refusing a corrupted registry

- [`recheck_pending_urls()`](https://calcofi.io/calcofi4db/reference/recheck_pending_urls.md)
  :

  Re-probe the URLs
  [`check_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/check_dataset_catalog.md)
  left pending, after their upload

- [`register_measurement_chem()`](https://calcofi.io/calcofi4db/reference/register_measurement_chem.md)
  :

  Append-or-update `metadata/measurement_chem.csv` by (key, chebi_id,
  role)

- [`register_measurement_face()`](https://calcofi.io/calcofi4db/reference/register_measurement_face.md)
  :

  Append-or-update `metadata/measurement_face.csv` by key

- [`register_measurement_method()`](https://calcofi.io/calcofi4db/reference/register_measurement_method.md)
  :

  Append-or-update `metadata/measurement_method.csv` by (dataset_key,
  measurement_type)

- [`register_measurement_scale()`](https://calcofi.io/calcofi4db/reference/register_measurement_scale.md)
  :

  Append-or-update `metadata/measurement_scale.csv` by (key, label)

- [`register_measurement_types()`](https://calcofi.io/calcofi4db/reference/register_measurement_types.md)
  : Append new measurement types to the shared registry, safely

- [`register_measurement_why()`](https://calcofi.io/calcofi4db/reference/register_measurement_why.md)
  :

  Append-or-update `metadata/measurement_why.csv` by (key, rank)

- [`register_variables()`](https://calcofi.io/calcofi4db/reference/register_variables.md)
  :

  Append new rows to `metadata/variable.csv`, safely

- [`release_citation()`](https://calcofi.io/calcofi4db/reference/release_citation.md)
  : The citation for a release of the integrated database

- [`release_notes_page()`](https://calcofi.io/calcofi4db/reference/release_notes_page.md)
  : RELEASES.md as the public changelog page shows it

- [`release_notes_section()`](https://calcofi.io/calcofi4db/reference/release_notes_section.md)
  : The RELEASES.md section that documents a version

- [`release_notes_sections()`](https://calcofi.io/calcofi4db/reference/release_notes_sections.md)
  : Split RELEASES.md into its top-level sections

- [`release_objects()`](https://calcofi.io/calcofi4db/reference/release_objects.md)
  : Describe the objects an exported table consists of

- [`release_sort_keys()`](https://calcofi.io/calcofi4db/reference/release_sort_keys.md)
  : Sort keys (and partition column) for every released table

- [`release_stac_base()`](https://calcofi.io/calcofi4db/reference/release_stac_base.md)
  : The STAC root a release writes

- [`release_view_tables()`](https://calcofi.io/calcofi4db/reference/release_view_tables.md)
  [`substitute_view_tables()`](https://calcofi.io/calcofi4db/reference/release_view_tables.md)
  : The tables a catalog view reads, and the SQL with them resolved

- [`release_views()`](https://calcofi.io/calcofi4db/reference/release_views.md)
  : Views a release carries beside its tables

- [`render_release_notes()`](https://calcofi.io/calcofi4db/reference/render_release_notes.md)
  : Render a version's RELEASE_NOTES.md: narrative + generated appendix

- [`report_ship_matches()`](https://calcofi.io/calcofi4db/reference/report_ship_matches.md)
  : Report Ship Matching Status for a Dataset

- [`report_taxon_overrides()`](https://calcofi.io/calcofi4db/reference/report_taxon_overrides.md)
  :

  What each `taxon_override.csv` row matched, applied to and skipped

- [`resolve_cruise_key()`](https://calcofi.io/calcofi4db/reference/resolve_cruise_key.md)
  :

  Resolve `cruise_key` on an event table by span, designation, then
  month

- [`resolve_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md)
  [`build_dataset_taxon()`](https://calcofi.io/calcofi4db/reference/resolve_dataset_taxon.md)
  :

  Fill `taxon_key` on the `dataset_taxon` crosswalk (per-dataset
  vocabulary -\> `taxon`)

- [`resolve_source_accessed()`](https://calcofi.io/calcofi4db/reference/resolve_source_accessed.md)
  :

  Resolve each dataset's `source_accessed`: the ingest's own stamp, else
  git

- [`sample_arm_self()`](https://calcofi.io/calcofi4db/reference/sample_arm_self.md)
  :

  Build a `sample` arm for a single self-contained event table

- [`sample_seafloor()`](https://calcofi.io/calcofi4db/reference/sample_seafloor.md)
  : Seafloor depth at each sample position from a GEBCO GeoTIFF

- [`sbe_split_header()`](https://calcofi.io/calcofi4db/reference/sbe_split_header.md)
  : Recover the column names from a fixed-width Sea-Bird ASCII header

- [`site_key_sql()`](https://calcofi.io/calcofi4db/reference/site_key_sql.md)
  :

  The canonical `site_key` spelling, as a SQL expression

- [`sitemap_findings()`](https://calcofi.io/calcofi4db/reference/sitemap_findings.md)
  :

  The findings
  [`check_sitemap()`](https://calcofi.io/calcofi4db/reference/check_sitemap.md)
  can report

- [`source_accessed_from_git()`](https://calcofi.io/calcofi4db/reference/source_accessed_from_git.md)
  : When was a dataset's source last read? Measured from git

- [`stac_collection()`](https://calcofi.io/calcofi4db/reference/stac_collection.md)
  : A STAC Collection for one dataset record

- [`stac_findings()`](https://calcofi.io/calcofi4db/reference/stac_findings.md)
  :

  The findings
  [`check_stac()`](https://calcofi.io/calcofi4db/reference/check_stac.md)
  can report

- [`stac_item()`](https://calcofi.io/calcofi4db/reference/stac_item.md)
  : A STAC Item for one dataset at one release

- [`stamp_source_access()`](https://calcofi.io/calcofi4db/reference/stamp_source_access.md)
  [`sources_block()`](https://calcofi.io/calcofi4db/reference/stamp_source_access.md)
  : Record when an ingest read its sources

- [`standardize_species()`](https://calcofi.io/calcofi4db/reference/standardize_species.md)
  : Standardize Species Identifiers Using WoRMS/ITIS/GBIF APIs

- [`standardize_species_local()`](https://calcofi.io/calcofi4db/reference/standardize_species_local.md)
  : Standardize Species Using Local spp.duckdb Lookups

- [`summarise_netcdf_plan()`](https://calcofi.io/calcofi4db/reference/summarise_netcdf_plan.md)
  : Summarise a netCDF plan as one row

- [`supplemental_core_tables()`](https://calcofi.io/calcofi4db/reference/supplemental_core_tables.md)
  : Supplemental full-resolution tables declared by the ingests

- [`taxa_catalog_checks()`](https://calcofi.io/calcofi4db/reference/taxa_catalog_checks.md)
  :

  The checks
  [`check_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/check_taxa_catalog.md)
  runs, with their level

- [`taxa_rank_reference()`](https://calcofi.io/calcofi4db/reference/taxa_rank_reference.md)
  :

  The canonical taxonomic rank ordering (`taxa_rank`)

- [`taxa_source_flags()`](https://calcofi.io/calcofi4db/reference/taxa_source_flags.md)
  :

  The `flags[]` a `taxa.json` source row can carry

- [`taxon_key_of()`](https://calcofi.io/calcofi4db/reference/taxon_key_of.md)
  :

  Encode an authority-prefixed `taxon_key`

- [`thin_plan()`](https://calcofi.io/calcofi4db/reference/thin_plan.md)
  : Archive-thinning plan: which versions lose their parquet

- [`unescape_unicode()`](https://calcofi.io/calcofi4db/reference/unescape_unicode.md)
  :

  Decode `\\uXXXX` escapes in a character vector (what ERDDAP's CSV
  emits for non-ASCII)

- [`upload_release_objects()`](https://calcofi.io/calcofi4db/reference/upload_release_objects.md)
  : Execute a freeze plan against GCS

- [`upsert_measurement_types()`](https://calcofi.io/calcofi4db/reference/upsert_measurement_types.md)
  : Replace a measurement type's definition while keeping its curated
  columns

- [`validate_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/validate_dataset_catalog.md)
  :

  Validate a `datasets.json` against the package's JSON schema

- [`validate_measurement_faces()`](https://calcofi.io/calcofi4db/reference/validate_measurement_faces.md)
  : Validate the five measurement-face registries against Appendix A

- [`validate_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/validate_measurements_catalog.md)
  :

  Validate a `measurements.json` against the package's JSON schema

- [`validate_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/validate_taxa_catalog.md)
  :

  Validate a `taxa.json` against the package's JSON schema

- [`versions_record()`](https://calcofi.io/calcofi4db/reference/versions_record.md)
  :

  One release's record in `versions.json`, from its `catalog.json`

- [`write_bundle()`](https://calcofi.io/calcofi4db/reference/write_bundle.md)
  : Write a dataset's bundle zips

- [`write_dataset_catalog()`](https://calcofi.io/calcofi4db/reference/write_dataset_catalog.md)
  :

  Write `datasets.json` and one `datasets/{key}.json` per dataset

- [`write_distribution_observed()`](https://calcofi.io/calcofi4db/reference/write_distribution_observed.md)
  :

  Write `metadata/distribution_observed.json`

- [`write_eml_files()`](https://calcofi.io/calcofi4db/reference/write_eml_files.md)
  :

  Write `eml/{dataset_key}.xml` for every built document

- [`write_measurements_catalog()`](https://calcofi.io/calcofi4db/reference/write_measurements_catalog.md)
  :

  Write `measurements.json`

- [`write_sitemap_xml()`](https://calcofi.io/calcofi4db/reference/write_sitemap_xml.md)
  : Write a sitemap XML file (sitemaps.org 0.9)

- [`write_taxa_catalog()`](https://calcofi.io/calcofi4db/reference/write_taxa_catalog.md)
  :

  Write `taxa.json`

- [`write_taxon_common()`](https://calcofi.io/calcofi4db/reference/write_taxon_common.md)
  : Write the vernacular-name registry

- [`zenodo_doi_for_tag()`](https://calcofi.io/calcofi4db/reference/zenodo_doi_for_tag.md)
  [`zenodo_record_for_tag()`](https://calcofi.io/calcofi4db/reference/zenodo_doi_for_tag.md)
  : Find the Zenodo record (and DOI) minted for a release tag

- [`zenodo_metadata()`](https://calcofi.io/calcofi4db/reference/zenodo_metadata.md)
  [`citation_cff()`](https://calcofi.io/calcofi4db/reference/zenodo_metadata.md)
  [`write_citation_files()`](https://calcofi.io/calcofi4db/reference/zenodo_metadata.md)
  :

  Metadata for `.zenodo.json` and `CITATION.cff` at the workflows repo
  root
