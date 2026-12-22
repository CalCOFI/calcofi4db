test_that("re_escape() escapes regex metacharacters with PCRE, not TRE", {
  # REGRESSION. sync_to_gcs() builds one `--exclude ^<name>$` per sidecar so that
  # --delete-unmatched-destination-objects cannot delete the release's schema
  # record. The escape was written with R's default TRE engine, which reads the
  # `{}` inside the character class as an interval quantifier and rejects the
  # whole pattern — so EVERY ingest died at the upload step, after all its work
  # had succeeded, with "Invalid contents of {}".
  # suppressWarnings: R raises a TRE compilation WARNING alongside the error, and
  # letting it through would leave the suite permanently at 1 warning
  expect_error(
    suppressWarnings(
      gsub("([.\\\\+*?\\[\\]^$(){}|])", "\\\\\\1", "manifest.json")),
    "Invalid contents",
    info = "the TRE form must still fail, or this regression test is vacuous")

  expect_equal(re_escape("manifest.json"), "manifest\\.json")
  expect_equal(re_escape("metadata.json"), "metadata\\.json")

  # the metacharacters that broke it, and the rest of the class
  expect_equal(re_escape("a{1}b"), "a\\{1\\}b")
  expect_equal(re_escape("a[2]b"), "a\\[2\\]b")
  expect_equal(re_escape("a+b*c?d"), "a\\+b\\*c\\?d")
  expect_equal(re_escape("^a$"),    "\\^a\\$")
  expect_equal(re_escape("a(b)c"),  "a\\(b\\)c")
  expect_equal(re_escape("a|b"),    "a\\|b")

  # vectorised, and a name with nothing to escape is returned untouched
  expect_equal(re_escape(c("a.json", "plain")), c("a\\.json", "plain"))
  expect_equal(re_escape(character()), character())
})

test_that("re_escape() output actually anchors to the literal filename", {
  # the escaped form is used as `^<name>$`; it must match the sidecar and nothing
  # else — in particular `manifest.json` must not match `manifestXjson`
  pat <- paste0("^", re_escape("manifest.json"), "$")
  expect_true(grepl(pat, "manifest.json"))
  expect_false(grepl(pat, "manifestXjson"))
  expect_false(grepl(pat, "my-manifest.json"))
  expect_false(grepl(pat, "manifest.json.bak"))
})


# 4.6.1: an upload is a hash comparison first ---------------------------------------------

test_that("local_md5_base64() is the base64 MD5 GCS reports", {
  f <- withr::local_tempfile(fileext = ".txt"); writeLines("calcofi", f)
  expect_equal(local_md5_base64(f), jsonlite::base64_enc(digest::digest(f, algo = "md5", file = TRUE, raw = TRUE)))
  expect_match(local_md5_base64(f), "^[A-Za-z0-9+/]+=*$")
})

test_that("put_gcs_file() skips an object whose MD5 matches, uploads otherwise", {
  f <- withr::local_tempfile(fileext = ".txt"); writeLines("calcofi", f)
  uploads <- character()
  local_mocked_bindings(
    gcs_object_md5 = function(uri) local_md5_base64(f),
    gcloud_upload  = function(local_path, bucket, gcs_path) { uploads <<- c(uploads, gcs_path); invisible(NULL) })
  expect_message(put_gcs_file(f, "gs://b/x/y.txt"), "unchanged")
  expect_length(uploads, 0)
  local_mocked_bindings(gcs_object_md5 = function(uri) NA_character_)
  put_gcs_file(f, "gs://b/x/y.txt")
  expect_equal(uploads, "x/y.txt")
  local_mocked_bindings(gcs_object_md5 = function(uri) "different==")
  put_gcs_file(f, "gs://b/x/z.txt")
  expect_equal(uploads, c("x/y.txt", "x/z.txt"))
  put_gcs_file(f, "gs://b/x/w.txt", skip_unchanged = FALSE)
  expect_equal(length(uploads), 3)
})

test_that("gcs_object_md5() reads a real object's MD5 when gcloud is available", {
  skip_if(is.null(tryCatch(calcofi4db:::find_gcloud(), error = function(e) NULL)), "no gcloud")
  skip_if_offline()
  m <- gcs_object_md5("gs://calcofi-db/ducklake/releases/latest.txt")
  expect_match(m, "^[A-Za-z0-9+/]+=*$")
  expect_true(is.na(gcs_object_md5("gs://calcofi-db/ducklake/releases/no-such-object.txt")))
})


# an unreleased dataset never reaches a public bucket (2026-10-22) -----------
# the withdrawn cetacean notebooks still archived their sources to
# calcofi-files-public and synced parquet to calcofi-db/ingest/ on every render

test_that("gcs_bucket_for_dataset() keeps an unreleased dataset out of the public buckets", {
  ex <- c("sio_cetacean-sightings")
  # released, or a private bucket: unchanged
  expect_equal(gcs_bucket_for_dataset("calcofi-db", "swfsc_ichthyo", ex, ""), "calcofi-db")
  expect_equal(gcs_bucket_for_dataset("calcofi-files-private", "sio_cetacean-sightings", ex, ""),
               "calcofi-files-private")
  # unreleased sources: always the private twin, so a source is still kept
  expect_equal(gcs_bucket_for_dataset("calcofi-files-public", "sio_cetacean-sightings", ex, ""),
               "calcofi-files-private")
  # unreleased parquet: the preview bucket, or NA (skip) without one
  expect_equal(gcs_bucket_for_dataset("calcofi-db", "sio_cetacean-sightings", ex, "calcofi-preview"),
               "calcofi-preview")
  expect_identical(gcs_bucket_for_dataset("calcofi-db", "sio_cetacean-sightings", ex, ""), NA_character_)
  # a "preview" bucket that is itself public is no preview
  expect_identical(gcs_bucket_for_dataset("calcofi-db", "sio_cetacean-sightings", ex, "calcofi-db"),
                   NA_character_)
})

test_that("dataset_key_from_gcs_prefix() reads the ingest and archive prefixes", {
  expect_equal(dataset_key_from_gcs_prefix("ingest/sio_cetacean-edna"), "sio_cetacean-edna")
  expect_equal(dataset_key_from_gcs_prefix("ingest/sio_cetacean-edna/obs"), "sio_cetacean-edna")
  expect_equal(dataset_key_from_gcs_prefix("archive/sio/cetacean-sonobuoy"), "sio_cetacean-sonobuoy")
  expect_equal(dataset_key_from_gcs_prefix("archive", provider = "sio", dataset = "x"), "sio_x")
  expect_identical(dataset_key_from_gcs_prefix("_sync"), NA_character_)
  expect_identical(dataset_key_from_gcs_prefix("ducklake/releases/v1"), NA_character_)
})

test_that("sync_to_gcs() skips an unreleased dataset's public upload without touching gcloud", {
  dir <- withr::local_tempdir()
  writeLines(c("---", "calcofi:", "  target_name: ingest_sio_held", "  workflow_type: ingest",
               "  output: data/parquet/sio_held/manifest.json", "  provider: sio", "  dataset: held",
               "  in_release: false", "---"), file.path(dir, "ingest_sio_held.qmd"))
  withr::local_options(calcofi.workflow_dir = dir)
  withr::local_envvar(CALCOFI_PREVIEW_BUCKET = "")
  local_mocked_bindings(find_gcloud = function(...) stop("gcloud must not be called"))
  src <- withr::local_tempdir(); writeLines("x", file.path(src, "a.csv"))

  expect_warning(r <- sync_to_gcs(src, "ingest/sio_held", "calcofi-db"), "in_release: false")
  expect_equal(nrow(r), 0)
  expect_equal(gcs_bucket_for_dataset("calcofi-files-public", "sio_held"), "calcofi-files-private")
})

test_that("archive_sources() keeps an unreleased dataset's sources in the private twin", {
  dir <- withr::local_tempdir()
  writeLines(c("---", "calcofi:", "  target_name: ingest_sio_held", "  workflow_type: ingest",
               "  output: data/parquet/sio_held/manifest.json", "  provider: sio", "  dataset: held",
               "  in_release: false", "---"), file.path(dir, "ingest_sio_held.qmd"))
  withr::local_options(calcofi.workflow_dir = dir)
  seen <- character()
  local_mocked_bindings(list_gcs_files = function(bucket, ...) {
    seen <<- c(seen, bucket); tibble::tibble(name = character(), md5 = character()) })
  src <- withr::local_tempdir(); f <- file.path(src, "a.csv"); writeLines("x", f)
  expect_message(archive_sources(f, "sio", "held", dry_run = TRUE), "calcofi-files-private")
  expect_equal(unique(seen), "calcofi-files-private")
  seen <- character()
  archive_sources(f, "swfsc", "ichthyo", dry_run = TRUE)
  expect_equal(unique(seen), "calcofi-files-public")
})

test_that("the mirror never uploads DuckDB's .tmp spill, and still uploads the parquet", {
  hit <- function(x) grepl(GCS_SPILL_RX, x, perl = TRUE)
  expect_true(all(hit(c(".tmp/duckdb_temp_35037_0_storage_S32K-0.tmp", "obs/.tmp/x.tmp"))))
  expect_false(any(hit(c("sample.parquet", "obs/cruise_key=2611/data_0.parquet", "a.tmp/x.parquet"))))
  # the argument reaches gcloud intact through the shell
  d <- withr::local_tempdir(); writeLines("x", file.path(d, "sample.parquet"))
  log <- file.path(withr::local_tempdir(), "args"); fake <- file.path(withr::local_tempdir(), "gcloud")
  writeLines(c("#!/bin/sh", sprintf("printf '%%s\\n' \"$@\" > '%s'", log)), fake); Sys.chmod(fake, "755")
  local_mocked_bindings(find_gcloud = function(...) fake)
  sync_to_gcs(d, gcs_prefix = "ingest/x", bucket = "calcofi-db", verbose = FALSE)
  a <- readLines(log)
  expect_identical(a[which(a == "--exclude")[1] + 1], GCS_SPILL_RX)
})
