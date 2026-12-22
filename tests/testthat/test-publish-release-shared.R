# one build is both rehearsal and release (4.49.0): what every release shares is written only once
# the release is promoted, and never by a staging run

fx <- function(env = parent.frame()) {
  d <- withr::local_tempdir(.local_envir = env); log <- file.path(d, "log")
  dir.create(file.path(d, "stac")); for (f in c("stac/catalog.json", "versions.json", "RELEASES.md")) writeLines("{}", file.path(d, f))
  bin <- file.path(d, "gcloud"); writeLines(c("#!/bin/sh", paste0('echo "$*" >> "', log, '"'), "exit ${GC_RC:-0}"), bin); Sys.chmod(bin, "755")
  list(d = d, bin = bin, log = log)
}
call_it <- function(x, ...) suppressMessages(publish_release_shared(
  file.path(x$d, "stac"), file.path(x$d, "versions.json"), file.path(x$d, "RELEASES.md"), ...))

test_that("it writes the STAC catalog, versions.json and RELEASES.md, uncached", {
  x <- fx(); testthat::local_mocked_bindings(find_gcloud = function() x$bin)
  call_it(x)
  l <- readLines(x$log)
  expect_length(l, 4)
  expect_match(l[1], "rsync -r --delete-unmatched-destination-objects .*/stac gs://calcofi-db/stac$")
  expect_match(l[2], "no-cache .*gs://calcofi-db/ducklake/releases/versions.json$")
  expect_match(l[3], "no-cache .*gs://calcofi-db/ducklake/releases/RELEASES.md$")
})

test_that("a staging run cannot write the public catalog, and nothing is written when a file is missing", {
  x <- fx(); testthat::local_mocked_bindings(find_gcloud = function() x$bin)
  expect_error(call_it(x, prefix = "ducklake-staging/releases"), "staging run may not")
  unlink(file.path(x$d, "versions.json")); expect_error(call_it(x), "missing .*versions.json")
  expect_false(file.exists(x$log))
})

test_that("a failed upload stops it", {
  x <- fx(); testthat::local_mocked_bindings(find_gcloud = function() x$bin); withr::local_envvar(GC_RC = "1")
  expect_error(call_it(x), "publish_release_shared")
  expect_length(readLines(x$log), 1)
})
