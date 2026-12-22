# the rows without a partition value (DuckDB: col=__HIVE_DEFAULT_PARTITION__) across re-runs
np_write <- function(rows, dir) {
  con <- DBI::dbConnect(duckdb::duckdb()); on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  DBI::dbWriteTable(con, "obs", rows)
  suppressMessages(write_parquet_outputs(con, output_dir = file.path(dir, "side"),
    parquet_dir = file.path(dir, "pq"), tables = "obs", partition_by = list(obs = "cruise_key")))
  d <- DBI::dbGetQuery(con, sprintf(
    "SELECT id, v, cruise_key FROM read_parquet('%s/pq/obs/**/*.parquet', hive_partitioning = true) ORDER BY id, cruise_key", dir))
  d$cruise_key <- as.character(d$cruise_key); d
}
np_rows <- function(k, v = 1:4) data.frame(id = 1:4, v = as.numeric(v), cruise_key = k)
a <- "2010-01-32NM"; b <- "1983-04-32WC"

test_that("rows that gain a cruise leave the no-cruise partition: none is staged twice", {
  dir <- withr::local_tempdir()
  np_write(np_rows(c(a, a, NA, NA)), dir)
  expect_equal(np_write(np_rows(c(a, a, b, b)), dir), np_rows(c(a, a, b, b)))
  expect_false(dir.exists(file.path(dir, "pq/obs/cruise_key=__HIVE_DEFAULT_PARTITION__")))
})
test_that("some rows gaining a cruise, or a changed value without one, rewrites that partition", {
  dir <- withr::local_tempdir()
  np_write(np_rows(c(a, a, NA, NA)), dir)
  expect_equal(np_write(np_rows(c(a, a, b, NA)), dir), np_rows(c(a, a, b, NA)))
  expect_equal(np_write(np_rows(c(a, a, b, NA), c(1:3, 99)), dir), np_rows(c(a, a, b, NA), c(1:3, 99)))
})
test_that("a leftover partition an earlier run missed is removed even when nothing changed", {
  dir <- withr::local_tempdir(); r <- np_rows(c(a, a, b, b))
  np_write(r, dir)
  left <- file.path(dir, "pq/obs/cruise_key=__HIVE_DEFAULT_PARTITION__"); dir.create(left)
  file.copy(file.path(dir, "pq/obs", paste0("cruise_key=", b), "data_0.parquet"), left)
  expect_equal(np_write(r, dir), r); expect_false(dir.exists(left))
})
test_that("a partition value DuckDB percent-encodes is kept", {
  dir <- withr::local_tempdir(); r <- np_rows(c("a:b/c", "a:b/c", a, a))
  np_write(r, dir); expect_equal(np_write(r, dir), r)
})
