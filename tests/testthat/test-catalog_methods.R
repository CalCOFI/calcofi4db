# links.methods in a dataset record: the METHODS.md URL, only where the metadata tree holds one

test_that("a record links its METHODS.md only when the metadata tree holds one", {
  cfx <- function(...) testthat::test_path("fixtures", "catalog", ...)
  rec_of <- function(record, key)
    record$datasets[[which(vapply(record$datasets, function(d) d$dataset_key, "") == key)]]
  build <- function(md) build_dataset_catalog(cfx("metadata.json"), cfx("coverage.json"), cfx("catalog.json"),
                                              read_catalog_registries(md))
  root <- withr::local_tempdir()
  file.copy(cfx("metadata"), root, recursive = TRUE)
  md <- file.path(root, "metadata")
  expect_null(rec_of(build(md), "swfsc_ichthyo")$links$methods)
  dir.create(file.path(md, "swfsc", "ichthyo"), recursive = TRUE, showWarnings = FALSE)
  writeLines(methods_skeleton("swfsc_ichthyo"), dataset_methods_path("swfsc_ichthyo", md))
  rec <- build(md)
  expect_equal(rec_of(rec, "swfsc_ichthyo")$links$methods,
               "https://github.com/CalCOFI/workflows/blob/main/metadata/swfsc/ichthyo/METHODS.md")
  expect_null(rec_of(rec, "calcofi_dic")$links$methods)
  expect_true(validate_dataset_catalog(rec))
})
