# pair_duplicate_samples() + average_duplicate_values(): the bottle RecInd 6 rule (Rasmus
# Swalethorp, 2026-12-09/10), one small fixture per branch.
dup_con <- function(env = parent.frame()) {
  con <- get_duckdb_con(":memory:")
  withr::defer(DBI::dbDisconnect(con, shutdown = TRUE), envir = env)
  con
}
# the calcofi4r predicate, pinned as text so this package never depends on calcofi4r
DUP_QUAL_OK <- "COALESCE(regexp_replace(v.measurement_qual, '\\.0+$', '') NOT IN ('8', '9'), TRUE)"

dup_fixture <- function(con) {
  # cast A: primaries p1 (10 m), p2 (20 m), p3 (30 m); duplicates
  #   d1 at 10 m (same depth as p1), d2 at 21 m (1 m below p2), d3 at 25 m (lone: 5 m from both),
  #   d4 at 30.5 m (0.5 m from p3; p3 is flagged for temperature)
  # cast B: p4 (10 m), p5 (12 m); d5 at 11 m: 1 m from both -> the shallower, p4
  DBI::dbExecute(con, "CREATE TABLE smp AS SELECT * FROM (VALUES
    ('p1', 'A', 10.0, TRUE), ('p2', 'A', 20.0, TRUE), ('p3', 'A', 30.0, TRUE),
    ('d1', 'A', 10.0, FALSE), ('d2', 'A', 21.0, FALSE), ('d3', 'A', 25.0, FALSE),
    ('d4', 'A', 30.5, FALSE),
    ('p4', 'B', 10.0, TRUE), ('p5', 'B', 12.0, TRUE), ('d5', 'B', 11.0, FALSE)
    ) t(sample_key, group_key, depth_m, is_primary)")
  DBI::dbExecute(con, "CREATE TABLE val AS SELECT 'calcofi_bottle' AS dataset_key, * FROM (VALUES
    ('p1', 'temperature', 10.00, NULL), ('d1', 'temperature', 10.02, NULL),
    ('p2', 'temperature', 12.00, NULL), ('d2', 'temperature', 12.04, NULL),
    ('p3', 'temperature', 8.00,  '8'),  ('d4', 'temperature', 8.01,  NULL),
    ('p4', 'temperature', 15.00, NULL), ('d5', 'temperature', 16.00, NULL),
    ('d3', 'temperature', 11.00, NULL),
    -- salinity: d1 has one, p1 does not (nothing is filled); p2 has one, d2 does not
    ('d1', 'salinity', 33.5, NULL), ('p2', 'salinity', 33.6, NULL),
    -- a coordinate is never averaged
    ('p1', 'r_depth', 10.0, NULL), ('d1', 'r_depth', 10.0, NULL)
    ) t(sample_key, measurement_type, measurement_value, measurement_qual)")
}

run_dup <- function(con, prob = 0.9, min_pairs = 1L) {
  pair_duplicate_samples(con, "SELECT * FROM smp", max_dz = 1)
  average_duplicate_values(con, "SELECT * FROM val", qual_ok_sql = DUP_QUAL_OK, prob = prob,
                           types_exclude = "r_depth", min_pairs = min_pairs)
}
pair_of <- function(con, dup) DBI::dbGetQuery(con, sprintf(
  "SELECT primary_key FROM dup_pair WHERE dup_key = '%s'", dup))$primary_key
status_of <- function(con, dup, type = "temperature") DBI::dbGetQuery(con, sprintf(
  "SELECT status FROM dup_value_pair WHERE dup_key = '%s' AND measurement_type = '%s'", dup, type))$status
mean_of <- function(con, key, type = "temperature") DBI::dbGetQuery(con, sprintf(
  "SELECT mean_value, n_averaged FROM dup_mean WHERE sample_key = '%s' AND measurement_type = '%s'",
  key, type))

test_that("a duplicate at the primary's depth pairs with it", {
  con <- dup_con(); dup_fixture(con); run_dup(con)
  expect_identical(pair_of(con, "d1"), "p1")
})

test_that("a duplicate 1 m from its primary pairs (the 1 m neighbour)", {
  con <- dup_con(); dup_fixture(con); run_dup(con)
  expect_identical(pair_of(con, "d2"), "p2")
  expect_equal(DBI::dbGetQuery(con, "SELECT dz FROM dup_pair WHERE dup_key = 'd2'")$dz, -1)
})

test_that("equally near primaries: the shallower one wins", {
  con <- dup_con(); dup_fixture(con); run_dup(con)
  expect_identical(pair_of(con, "d5"), "p4")
})

test_that("a lone duplicate (no primary within 1 m) has no primary and no value pair", {
  con <- dup_con(); dup_fixture(con)
  n <- pair_duplicate_samples(con, "SELECT * FROM smp", max_dz = 1)
  expect_equal(n$n_dup, 5L); expect_equal(n$n_paired, 4L); expect_equal(n$n_lone, 1L)
  expect_true(is.na(pair_of(con, "d3")))
  average_duplicate_values(con, "SELECT * FROM val", qual_ok_sql = DUP_QUAL_OK, types_exclude = "r_depth")
  expect_equal(nrow(DBI::dbGetQuery(con, "SELECT * FROM dup_value_pair WHERE dup_key = 'd3'")), 0L)
})

test_that("the limit is the quantile of the unflagged pair differences", {
  con <- dup_con(); dup_fixture(con)
  lim <- run_dup(con)
  # temperature pairs with both values unflagged: d1 0.02, d2 0.04, d5 1.00 (d4's primary is flagged)
  tl <- lim[lim$measurement_type == "temperature", ]
  expect_equal(tl$n_pairs, 3L)
  expect_equal(tl$diff_limit, unname(quantile(c(0.02, 0.04, 1), 0.9)))  # 0.808
})

test_that("a pair within the limit is averaged: the primary's value becomes the mean", {
  con <- dup_con(); dup_fixture(con); run_dup(con)
  expect_identical(status_of(con, "d1"), "averaged")
  expect_identical(status_of(con, "d2"), "averaged")
  m <- mean_of(con, "p2")
  expect_equal(m$mean_value, 12.02)
  expect_equal(m$n_averaged, 2L)
  expect_equal(mean_of(con, "p1")$mean_value, 10.01)
})

test_that("a pair at exactly the limit is averaged (at or within)", {
  con <- dup_con(); dup_fixture(con)
  # prob 0.5 puts the limit at the middle difference, 0.04 (d2's own)
  run_dup(con, prob = 0.5)
  expect_identical(status_of(con, "d2"), "averaged")
  expect_identical(status_of(con, "d5"), "beyond_limit")
})

test_that("a pair beyond the limit keeps the primary alone", {
  con <- dup_con(); dup_fixture(con); run_dup(con)
  expect_identical(status_of(con, "d5"), "beyond_limit")
  expect_equal(nrow(mean_of(con, "p4")), 0L)
})

test_that("a flagged member is never averaged and never sets the limit", {
  con <- dup_con(); dup_fixture(con); run_dup(con)
  expect_identical(status_of(con, "d4"), "flagged")
  expect_equal(nrow(mean_of(con, "p3")), 0L)
  # the duplicate flagged instead of the primary: same outcome
  DBI::dbExecute(con, "UPDATE val SET measurement_qual = NULL WHERE sample_key = 'p3'")
  DBI::dbExecute(con, "UPDATE val SET measurement_qual = '9.0' WHERE sample_key = 'd4'")
  run_dup(con)
  expect_identical(status_of(con, "d4"), "flagged")
  expect_equal(nrow(mean_of(con, "p3")), 0L)
  # no averaged value includes a flagged member
  expect_equal(DBI::dbGetQuery(con, "SELECT count(*) n FROM dup_value_pair
    WHERE status = 'averaged' AND NOT (primary_ok AND dup_ok)")$n, 0)
})

test_that("a value on one side only is neither averaged nor filled", {
  con <- dup_con(); dup_fixture(con); run_dup(con)
  expect_identical(status_of(con, "d1", "salinity"), "primary_missing")
  expect_identical(status_of(con, "d2", "salinity"), "duplicate_missing")
  expect_equal(nrow(DBI::dbGetQuery(con, "SELECT * FROM dup_mean WHERE measurement_type = 'salinity'")), 0L)
})

test_that("an excluded type (a coordinate) is never averaged", {
  con <- dup_con(); dup_fixture(con); run_dup(con)
  expect_identical(status_of(con, "d1", "r_depth"), "excluded_type")
  expect_equal(nrow(mean_of(con, "p1", "r_depth")), 0L)
})

test_that("two duplicates of one primary are both in its mean", {
  con <- dup_con(); dup_fixture(con)
  DBI::dbExecute(con, "INSERT INTO smp VALUES ('d6', 'A', 9.5, FALSE)")
  DBI::dbExecute(con, "INSERT INTO val VALUES ('calcofi_bottle', 'd6', 'temperature', 10.01, NULL)")
  run_dup(con)
  m <- mean_of(con, "p1")
  expect_equal(m$n_averaged, 3L)
  expect_equal(m$mean_value, (10 + 10.02 + 10.01) / 3)
})

test_that("two values for one sample and type stop the call", {
  con <- dup_con(); dup_fixture(con)
  DBI::dbExecute(con, "INSERT INTO val VALUES ('calcofi_bottle', 'p1', 'temperature', 10.5, NULL)")
  pair_duplicate_samples(con, "SELECT * FROM smp")
  expect_error(average_duplicate_values(con, "SELECT * FROM val", qual_ok_sql = DUP_QUAL_OK),
               "more than one value")
})

test_that("a type with fewer pairs than min_pairs has no limit: the primary alone", {
  con <- dup_con(); dup_fixture(con)
  lim <- run_dup(con, min_pairs = 4L)   # temperature has 3 unflagged pairs
  expect_true(is.na(lim$diff_limit[lim$measurement_type == "temperature"]))
  expect_identical(status_of(con, "d1"), "too_few_pairs")
  expect_equal(nrow(DBI::dbGetQuery(con, "SELECT * FROM dup_mean")), 0L)
  expect_equal(lim$n_too_few_pairs[lim$measurement_type == "temperature"], 3L)
})
