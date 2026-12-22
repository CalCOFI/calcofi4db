# obs_ctd_full (288 M rows, 3 GB compressed) was assembled as one uncompressed table: ~100 GB of
# spill and over an hour, then 40 min to export. 4.49.0 assembles it a cruise at a time behind a
# view. The rows, the ids and the content hashes must be what the single table gave, or every
# published object would change name.

chunk_root <- function() {
  root <- withr::local_tempdir(.local_envir = parent.frame())
  con <- get_duckdb_con(":memory:"); on.exit(close_duckdb(con))
  dir.create(file.path(root, "metadata"))
  writeLines(c("dataset_key,id_block,added", "ds_a,1,2026-12-22", "ds_b,2,2026-12-22"),
             file.path(root, "metadata", "id_block.csv"))
  # ds_a is hive-partitioned like the CTD shard, with rows of no cruise; ds_b is one file, shares a
  # cruise with ds_a, and has a column ds_a lacks
  mk <- function(d, n, extra = "") glue::glue(
    "SELECT row_number() OVER ()::BIGINT AS obs_id, '{d}' AS dataset_key,
            CASE i % 4 WHEN 0 THEN '2015-01-32OC' WHEN 1 THEN '2016-07-33RL' WHEN 2 THEN '1998-02-31JD' END AS cruise_key,
            '{d}:cast:' || (i % 7) AS sample_key, TIMESTAMP '2015-01-01' + INTERVAL (i % 11) HOUR AS datetime,
            (i * 13 % 50)::DOUBLE AS depth_min_m, 'temperature' AS measurement_type,
            (i * 7919 % 1000) / 10.0::DOUBLE AS measurement_value {extra}
     FROM range({n}) t(i)")
  dir.create(file.path(root, "parquet", "ds_a"), recursive = TRUE)
  dir.create(file.path(root, "parquet", "ds_b"), recursive = TRUE)
  DBI::dbExecute(con, glue::glue("COPY ({mk('ds_a', 400)}) TO '{root}/parquet/ds_a/obs_big' (FORMAT PARQUET, PARTITION_BY (cruise_key))"))
  DBI::dbExecute(con, glue::glue("COPY ({mk('ds_b', 90, \", (i % 3)::INT AS rec_ind\")}) TO '{root}/parquet/ds_b/obs_big.parquet' (FORMAT PARQUET)"))
  root
}

build <- function(root, ...) {
  con <- get_duckdb_con(":memory:")
  assemble_core_table(con, "obs_big", root, id_col = "obs_id",
    order_by = "cruise_key NULLS LAST, datetime NULLS LAST, sample_key NULLS LAST, depth_min_m NULLS LAST",
    parquet_dir = file.path(root, "parquet"), exclude = character(), ...)
  con
}

test_that("a table assembled a cruise at a time has the rows, ids and types of the single table", {
  root <- chunk_root()
  a <- build(root); b <- build(root, chunk_by = "cruise_key", chunk_dir = withr::local_tempdir())
  withr::defer({ DBI::dbDisconnect(a, shutdown = TRUE); DBI::dbDisconnect(b, shutdown = TRUE) })
  q <- "SELECT * FROM obs_big ORDER BY obs_id"
  expect_equal(DBI::dbGetQuery(b, q), DBI::dbGetQuery(a, q))
  expect_equal(DBI::dbGetQuery(b, "DESCRIBE SELECT * FROM obs_big")[, 1:2],
               DBI::dbGetQuery(a, "DESCRIBE SELECT * FROM obs_big")[, 1:2])
  expect_equal(DBI::dbGetQuery(b, "SELECT table_type FROM information_schema.tables WHERE table_name = 'obs_big'")$table_type, "VIEW")
  expect_equal(DBI::dbGetQuery(b, "SELECT count(*) n FROM obs_big WHERE cruise_key IS NULL")$n,
               DBI::dbGetQuery(a, "SELECT count(*) n FROM obs_big WHERE cruise_key IS NULL")$n)
})

test_that("its export has the same content hashes, one file per cruise, rows without a cruise included", {
  root <- chunk_root()
  a <- build(root); b <- build(root, chunk_by = "cruise_key", chunk_dir = withr::local_tempdir())
  b2 <- build(root, chunk_by = "cruise_key", chunk_dir = withr::local_tempdir())
  withr::defer(for (con in list(a, b, b2)) DBI::dbDisconnect(con, shutdown = TRUE))
  ob <- lapply(list(a, b, b2), function(con) {
    d <- withr::local_tempdir(.local_envir = parent.frame(2))
    f <- export_release_parquet(con, "obs_big", file.path(d, "obs_big"),
      c("cruise_key", "depth_min_m NULLS LAST", "obs_id"), partition_by = "cruise_key")
    o <- release_objects(con, "obs_big", d, f, "v2026.12.23", partition_by = "cruise_key")
    o[order(o$partition_value), c("partition_value", "rel_path", "bytes", "content_hash", "sha256")]
  })
  # identity is the content hash; the encoder may lay the same rows out differently when it reads
  # them from parquet, so bytes are compared between two chunked builds
  id <- c("partition_value", "rel_path", "content_hash")
  expect_equal(ob[[2]][id], ob[[1]][id])
  expect_equal(ob[[3]], ob[[2]])
  expect_equal(nrow(ob[[1]]), 4)
  expect_true("__HIVE_DEFAULT_PARTITION__" %in% ob[[1]]$partition_value)
})

test_that("the partition column is in the path and not in the file, and a repeated key still stops", {
  con <- get_duckdb_con(":memory:"); withr::defer(DBI::dbDisconnect(con, shutdown = TRUE))
  DBI::dbExecute(con, "CREATE TABLE t AS SELECT i AS id, CASE WHEN i < 5 THEN 'a b' ELSE 'c/d' END AS p FROM range(10) x(i)")
  d <- withr::local_tempdir()
  f <- export_release_parquet(con, "t", file.path(d, "t"), c("p", "id"), partition_by = "p")
  expect_equal(nrow(f), 2)
  cols <- DBI::dbGetQuery(con, sprintf("SELECT * FROM read_parquet('%s', hive_partitioning = false)", file.path(d, f$rel_path[1])))
  expect_equal(names(cols), "id")
  back <- DBI::dbGetQuery(con, sprintf("SELECT p, count(*)::INT n FROM read_parquet('%s/t/**/*.parquet', hive_partitioning = true) GROUP BY 1 ORDER BY 1", d))
  expect_equal(back$p, c("a b", "c/d")); expect_equal(back$n, c(5L, 5L))
  DBI::dbExecute(con, "INSERT INTO t VALUES (3, 'a b')")
  expect_error(export_release_parquet(con, "t", file.path(d, "t"), c("p", "id"), partition_by = "p"),
               "not a unique key \\(1 duplicate rows\\)")
})

test_that("chunk_by must lead the order the ids are numbered in", {
  root <- chunk_root()
  con <- get_duckdb_con(":memory:"); withr::defer(DBI::dbDisconnect(con, shutdown = TRUE))
  expect_error(assemble_core_table(con, "obs_big", root, id_col = "obs_id", order_by = "datetime, cruise_key",
    parquet_dir = file.path(root, "parquet"), exclude = character(), chunk_by = "cruise_key"), "first term")
})
