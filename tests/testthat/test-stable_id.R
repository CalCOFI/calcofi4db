# Stable surrogate ids (4.42.0): obs_id is a function of the row's natural key, so the same
# observation keeps its id in every release. One test per rule.

sid_con <- function(threads = 4) {
  con <- DBI::dbConnect(duckdb::duckdb())
  DBI::dbExecute(con, sprintf("SET threads = %d", threads))
  con
}
sid_rows <- function() data.frame(
  obs_id = NA_real_,
  dataset_key = c("a", "a", "a", "a", "a", "b", "b"),
  sample_key = c("a:s:1", "a:s:1", "a:s:2", "a:s:2", "a:s:2", "b:s:1", "b:s:1"),
  measurement_type = c("temp", "sal", "temp", "dic", "dic", "count", "count"),
  taxon_key = c(NA, NA, NA, NA, NA, "t1", "t2"),
  life_stage = c(NA, NA, NA, NA, NA, "larva", "larva"),
  depth_min_m = c(10, 10, 10.5, 10, 10, 5, 5), depth_max_m = c(10, 10, 10.5, 10, 10, 5, 5),
  measurement_value = c(12.1, 33.4, 11.9, 2010.5, 2008.1, 3, 4),   # rows 4-5: a replicate pair
  measurement_qual = "2", stringsAsFactors = FALSE)
ids_of <- function(df, threads = 4, ...) {
  con <- sid_con(threads); on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  DBI::dbWriteTable(con, "obs", df)
  assign_stable_ids(con, "obs", "obs_id", ...)
  out <- DBI::dbGetQuery(con, "SELECT * FROM obs")
  out[order(out$dataset_key, out$sample_key, out$measurement_type, out$measurement_value), ]
}
key_of <- function(d) paste(d$dataset_key, d$sample_key, d$measurement_type, d$taxon_key, d$measurement_value)

test_that("ids are unique, 53-bit and positive", {
  o <- ids_of(sid_rows())
  expect_false(anyDuplicated(o$obs_id) > 0)
  expect_true(all(o$obs_id > 0 & o$obs_id < 2^53))
  expect_equal(CC_STABLE_ID_BITS, 53L)
})

test_that("the same rows in any order and at any thread count get the same ids", {
  a <- ids_of(sid_rows(), threads = 1)
  set.seed(1); b <- ids_of(sid_rows()[sample(7), ], threads = 8)
  set.seed(2); c <- ids_of(sid_rows()[sample(7), ], threads = 3)
  expect_equal(setNames(a$obs_id, key_of(a)), setNames(b$obs_id, key_of(b)))
  expect_equal(setNames(a$obs_id, key_of(a)), setNames(c$obs_id, key_of(c)))
})

test_that("unrelated rows added or removed leave every other id alone", {
  a <- ids_of(sid_rows())
  more <- rbind(sid_rows(), transform(sid_rows()[1, ], dataset_key = "c", sample_key = "c:s:9"),
                transform(sid_rows()[3, ], sample_key = "a:s:3"))
  b <- ids_of(more)
  fewer <- ids_of(sid_rows()[-7, ])
  m <- match(key_of(a), key_of(b)); expect_equal(b$obs_id[m], a$obs_id)
  m <- match(key_of(fewer), key_of(a)); expect_equal(a$obs_id[m], fewer$obs_id)
})

test_that("a corrected value, flag or position keeps the id; a corrected key field does not", {
  a <- ids_of(sid_rows())
  fixed <- sid_rows(); fixed$measurement_value[1] <- 12.2; fixed$measurement_qual[1] <- "3"
  b <- ids_of(fixed)
  i <- which(a$sample_key == "a:s:1" & a$measurement_type == "temp")
  expect_equal(b$obs_id[b$sample_key == "a:s:1" & b$measurement_type == "temp"], a$obs_id[i])
  moved <- sid_rows(); moved$depth_min_m[1] <- 11; moved$depth_max_m[1] <- 11
  c <- ids_of(moved)
  expect_false(c$obs_id[c$sample_key == "a:s:1" & c$measurement_type == "temp"] == a$obs_id[i])
})

test_that("replicates (a repeated natural key) get distinct ids, stable under shuffling", {
  a <- ids_of(sid_rows())
  rep <- a[a$measurement_type == "dic", ]
  expect_equal(nrow(rep), 2); expect_false(rep$obs_id[1] == rep$obs_id[2])
  set.seed(9); b <- ids_of(sid_rows()[sample(7), ])
  expect_equal(b$obs_id[b$measurement_type == "dic"], rep$obs_id)
  # two fully identical rows still get two ids
  dup <- rbind(sid_rows(), sid_rows()[1, ]); d <- ids_of(dup)
  expect_false(anyDuplicated(d$obs_id) > 0)
})

test_that("NULL and the empty string are different keys; namespaces keep tables apart", {
  x <- sid_rows()[1:2, ]; x$taxon_key <- c(NA, ""); x$measurement_type <- "temp"
  o <- ids_of(x); expect_false(o$obs_id[1] == o$obs_id[2])
  a <- ids_of(sid_rows()); b <- ids_of(sid_rows(), namespace = "obs_ctd_full")
  expect_false(any(a$obs_id %in% b$obs_id))
})

test_that("collisions are resolved deterministically, and fail loudly when they cannot be", {
  # 6 bits: 64 possible ids for 40 rows forces collisions
  many <- do.call(rbind, lapply(1:40, function(i) transform(sid_rows()[1, ], sample_key = paste0("a:s:", i))))
  a <- ids_of(many, bits = 6); expect_false(anyDuplicated(a$obs_id) > 0)
  set.seed(3); b <- ids_of(many[sample(40), ], bits = 6)
  expect_equal(setNames(b$obs_id, b$sample_key)[a$sample_key], setNames(a$obs_id, a$sample_key))
  expect_error(ids_of(do.call(rbind, lapply(1:40, function(i) transform(sid_rows()[1, ], sample_key = paste0("a:s:", i)))), bits = 4),
               "still collide")
})

test_that("a table lacking a key column is refused", {
  con <- sid_con(); on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  DBI::dbWriteTable(con, "obs", sid_rows()[, setdiff(names(sid_rows()), "life_stage")])
  expect_error(assign_stable_ids(con, "obs", "obs_id"), "lacks key column")
  expect_equal(stable_id_key_for("obs_ctd_full"), stable_id_key_for("obs"))
  expect_null(stable_id_key_for("taxon"))
})

test_that("stable_id_crosswalk() maps every previous id to the id the new rule gives the row", {
  con <- sid_con(); on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  prev <- sid_rows(); prev$obs_id <- c(501, 502, 503, 504, 505, 506, 507)
  DBI::dbWriteTable(con, "prev_obs", prev)
  n <- stable_id_crosswalk(con, "prev_obs", out = "xw")
  xw <- DBI::dbGetQuery(con, "SELECT * FROM xw")
  expect_equal(n, 7); expect_setequal(xw$obs_id_old, prev$obs_id)
  now <- ids_of(sid_rows())
  expect_setequal(xw$obs_id, now$obs_id)
  # the replicate pair maps to the two new replicate ids, whichever old id each had
  expect_setequal(xw$obs_id[xw$obs_id_old %in% c(504, 505)], now$obs_id[now$measurement_type == "dic"])
})

test_that("assemble_core_table() gives the stable id instead of a row number", {
  root <- withr::local_tempdir(); pq <- file.path(root, "pq")
  for (ds in c("a_x", "b_y")) dir.create(file.path(pq, ds), recursive = TRUE)
  con <- sid_con(); on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  r <- sid_rows(); r$obs_id <- 1
  arrow::write_parquet(r[r$dataset_key == "a", ], file.path(pq, "a_x", "obs.parquet"))
  arrow::write_parquet(r[r$dataset_key == "b", ], file.path(pq, "b_y", "obs.parquet"))
  skip_if_not(length(core_shard_paths("obs", root, pq, exclude = character())) == 2, "shard layout differs")
  assemble_core_table(con, "obs", root, id_col = "obs_id", id_key = stable_id_key_for("obs"),
                      parquet_dir = pq, exclude = character())
  got <- DBI::dbGetQuery(con, "SELECT * FROM obs")
  ref <- ids_of(sid_rows())
  expect_setequal(got$obs_id, ref$obs_id)
})
