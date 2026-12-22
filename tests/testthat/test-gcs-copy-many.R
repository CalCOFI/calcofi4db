# a release's ~1,100 server-side copies ran one gcloud at a time, about an hour (2026-12-22)

fake_store <- function(fail = character(), short = character(), heal = TRUE) {
  s <- new.env(); s$have <- numeric(); s$calls <- list()
  s$copy <- function(from, to, workers) {
    s$calls <- c(s$calls, list(to))
    first <- length(s$calls) == 1 || !heal
    for (u in to) if (!(first && u %in% fail)) s$have[u] <- if (first && u %in% short) 1 else 10
  }
  s$sizes <- function(to) unname(s$have[to])
  s
}
to <- paste0("gs://b/t/", 1:5)

test_that("every pair is copied in one pool and checked", {
  s <- fake_store()
  expect_equal(gcs_copy_many(letters[1:5], to, bytes = rep(10, 5), copy = s$copy, sizes = s$sizes), 5)
  expect_length(s$calls, 1)
})

test_that("a copy that is missing or short is made once more, alone", {
  s <- fake_store(fail = to[2], short = to[4])
  expect_message(gcs_copy_many(letters[1:5], to, bytes = rep(10, 5), copy = s$copy, sizes = s$sizes), "2 of 5")
  expect_equal(s$calls[[2]], to[c(2, 4)])
})

test_that("it stops, naming the object, when the second attempt fails too", {
  s <- fake_store(fail = to[3], heal = FALSE)
  expect_error(suppressMessages(gcs_copy_many(letters[1:5], to, bytes = rep(10, 5), copy = s$copy, sizes = s$sizes)),
               "1 object\\(s\\).*gs://b/t/3")
})

test_that("nothing to copy, a dry run and a repeated destination", {
  s <- fake_store()
  expect_equal(gcs_copy_many(character(), character(), copy = s$copy, sizes = s$sizes), 0)
  expect_message(gcs_copy_many("a", to[1], dry_run = TRUE, copy = s$copy, sizes = s$sizes), "dry-run")
  expect_length(s$calls, 0)
  expect_error(gcs_copy_many(c("a", "b"), to[c(1, 1)]), "anyDuplicated")
})

test_that("the pool passes each pair to gcloud, spaces and all", {
  d <- withr::local_tempdir(); log <- file.path(d, "log")
  bin <- file.path(d, "gcloud"); writeLines(c("#!/bin/sh", paste0('echo "$1|$2|$3|$4" >> "', log, '"')), bin)
  Sys.chmod(bin, "755")
  testthat::local_mocked_bindings(find_gcloud = function() bin)
  calcofi4db:::.gcs_copy_pool(c("/x/a b.parquet", "gs://b/c"), c("gs://b/a", "gs://b/d"), 2)
  expect_setequal(readLines(log), c("storage|cp|/x/a b.parquet|gs://b/a", "storage|cp|gs://b/c|gs://b/d"))
})
