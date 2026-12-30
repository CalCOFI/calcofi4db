# the two halves of the release's test gate (R/release_tests.R): the tests every dataset gets, and the unit suites. A gate
# is only worth having if it goes red, so each test is broken once here, on its own.

rt_con <- function(env = parent.frame()) {
  con <- get_duckdb_con(":memory:"); withr::defer(DBI::dbDisconnect(con, shutdown = TRUE), envir = env)
  w <- function(n, d) DBI::dbWriteTable(con, n, d)
  w("dataset", data.frame(dataset_key = c("a_ctd", "b_net", "c_only")))
  w("sample", data.frame(dataset_key = c("a_ctd", "a_ctd", "b_net", "c_only"), sample_key = c("a1", "a2", "b1", "c1"),
    latitude = c(33, 34, 32, NA), longitude = c(-120, -121, -119, NA), datetime = as.POSIXct(c("2020-01-01", "2020-01-02", "1951-05-01", NA), tz = "UTC")))
  w("obs_env", data.frame(dataset_key = "a_ctd", sample_key = c("a1", "a2", "a2"), measurement_type = c("temp", "temp", "free"), value = c(10, 12, 5)))
  w("obs_bio", data.frame(dataset_key = "b_net", sample_key = "b1", measurement_type = "count", value = 3, taxon_key = "worms:1"))
  w("taxon", data.frame(taxon_key = "worms:1"))
  w("measurement_type", data.frame(measurement_type = c("temp", "count", "free"), valid_min = c(-2, 0, NA), valid_max = c(40, NA, NA)))
  con
}
red <- function(d) { d <- d[d$status == "fail", ]; paste(d$dataset_key, d$test, d$n_bad, sep = " / ") }

test_that("a sound release passes: every dataset gets every test, one with samples only included", {
  d <- test_release_datasets(rt_con())
  expect_identical(red(d), character())
  expect_identical(as.vector(table(d$dataset_key)), rep(length(unique(d$test)), 3L))
  expect_match(d$detail[d$dataset_key == "a_ctd" & d$test == "no value outside its declared range"], "1 of 2 measurement types declare no range")
})

test_that("each fault turns exactly its own test red, in its own dataset", {
  hit <- function(sql) { con <- rt_con(); for (s in sql) DBI::dbExecute(con, s); red(test_release_datasets(con)) }
  expect_identical(hit("INSERT INTO dataset VALUES ('d_new')"), "d_new / has rows / 1")
  expect_identical(hit("DELETE FROM sample WHERE sample_key = 'a2'"), "a_ctd / every observation belongs to a sample / 2")
  expect_identical(hit("UPDATE obs_env SET value = -99 WHERE sample_key = 'a1'"), "a_ctd / no value outside its declared range / 1")
  expect_identical(hit("UPDATE obs_bio SET value = -1"), "b_net / no value outside its declared range / 1") # one-sided
  expect_identical(hit("UPDATE obs_env SET value = 'nan'::DOUBLE WHERE sample_key = 'a1'"), "a_ctd / no value infinite or not a number / 1")
  expect_identical(hit("DELETE FROM measurement_type WHERE measurement_type = 'free'"), "a_ctd / every measurement type is described / 1")
  expect_identical(hit("DELETE FROM taxon"), "b_net / every taxon is described / 1")
  expect_identical(hit("UPDATE sample SET longitude = 240 WHERE sample_key = 'b1'"), "b_net / every position is on the globe / 1")
  expect_identical(hit("UPDATE sample SET longitude = NULL WHERE sample_key = 'b1'"), "b_net / no position is half missing / 1")
  expect_identical(hit("UPDATE sample SET datetime = '2199-01-01' WHERE sample_key = 'b1'"), "b_net / no impossible sample date / 1")
})

test_that("a known failure passes at its count, fails one past it, and a mistyped one is an error", {
  con <- rt_con(); DBI::dbExecute(con, "UPDATE sample SET longitude = NULL WHERE dataset_key = 'a_ctd'")
  k <- function(n, test = "no position is half missing") data.frame(dataset_key = "a_ctd", test = test, n_max = n)
  expect_identical(red(test_release_datasets(con, known = k(2))), character())
  expect_identical(red(test_release_datasets(con, known = k(1))), "a_ctd / no position is half missing / 2")
  expect_error(test_release_datasets(con, known = k(2, "no such test")), "names no such test")
})

suite <- function(code, env = parent.frame()) {
  d <- withr::local_tempdir(.local_envir = env); f <- file.path(d, "test-x.R"); writeLines(code, f); .suite_r(f, d)
}
test_that("run_test_suites() counts passes, failures and skips, and names what failed", {
  r <- run_test_suites(suites = list(
    good = list(suite("test_that('one', expect_true(TRUE)); test_that('two', skip('later'))"), suite("test_that('three', expect_true(TRUE))")),
    bad  = list(suite("test_that('fine', expect_true(TRUE)); test_that('broken sum', expect_equal(1 + 1, 3))"))))
  expect_identical(r$suite, c("good", "bad")); expect_identical(r$status, c("pass", "fail"))
  expect_equal(r$n_test, c(3, 2)); expect_equal(r$n_skip, c(1, 0)); expect_match(r$detail[2], "test-x.R: broken sum")
})
test_that("a suite that ran nothing is a failure, however it came about", {
  r <- run_test_suites(timeout = 6, suites = list(
    empty = list(suite("x <- 1")), skipped = list(suite("test_that('s', skip('offline'))")), crash = list(suite("stop('no such file')")),
    missing = list(list(cmd = "no-such-program", args = "x", wd = tempdir(), read = identity)), none = list(),
    slow = list(list(cmd = file.path(R.home("bin"), "Rscript"), args = c("-e", "Sys.sleep(60)"), wd = tempdir(), read = identity))))
  expect_identical(unique(r$status), "fail")
  expect_match(r$detail, "ran no test|stopped outside any test|did not start|no test file found|stopped after 6 s")
})
test_that("pytest's and vitest's own reports are read", {
  f <- withr::local_tempfile(lines = '<testsuites><testsuite name="pytest" errors="1" failures="1" skipped="2" tests="9" time="1"><testcase classname="t" name="test_ok" time="0"/><testcase classname="t" name="test_bad" time="0"><failure message="x">y</failure></testcase></testsuite></testsuites>')
  expect_equal(.read_junit(f), list(n = 9, fail = 2, skip = 2, what = "test_bad"))
  v <- function(...) withr::local_tempfile(lines = jsonlite::toJSON(list(...), auto_unbox = TRUE), .local_envir = parent.frame())
  a <- list(list(assertionResults = list(list(status = "failed", fullName = "map draws"), list(status = "passed", fullName = "ok"))))
  expect_equal(.read_vitest(v(numTotalTests = 5, numFailedTests = 1, numPendingTests = 1, success = FALSE, testResults = a)), list(n = 5, fail = 1, skip = 1, what = "map draws"))
  expect_equal(.read_vitest(v(numTotalTests = 5, numFailedTests = 0, numPendingTests = 0, success = FALSE, testResults = list()))$fail, 1) # a file that did not load
})
