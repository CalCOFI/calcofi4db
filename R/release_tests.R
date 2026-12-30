# the tests a release has to pass that are not queries: the unit tests of the code that builds and reads it, and the
# same set of tests on every public dataset, read from the published files. test_release.qmd runs both and puts one row
# per test in the table its promote step reads, so a red one keeps the release from becoming the public version.

#' Test every dataset of a release, the same way
#'
#' Runs one fixed set of tests on each dataset in the release's `dataset` table, against the tables as published, and
#' returns a row per dataset and test. The per-dataset checks of the ingest notebooks run while the source is open and
#' can be asked about; these run on what a reader will download, so a dataset whose ingest skipped a check, or whose rows
#' changed between staging and release, is caught here.
#'
#' The tests: it has rows; every observation belongs to a sample; no value lies outside the range declared for its
#' measurement type; no value is infinite or not-a-number; every measurement type and every taxon is described; every
#' position is on the globe and has both its latitude and its longitude; no sample is dated in the future or before `date_min`. A measurement type with no declared
#' range cannot fail the range test, so its `detail` says how many there are.
#'
#' @param con DuckDB connection that can read what `tbl` returns
#' @param tbl a function of a table name returning SQL that can stand after `FROM` (a table name, or
#'   `calcofi4r::cc_read_parquet_sql()` of a release's objects). Default: the name itself
#' @param datasets dataset keys to test; default every row of `dataset`
#' @param known failures already understood, a data frame of `dataset_key`, `test` and `n_max`: the test passes while
#'   `n_bad` is no larger. A ratchet: lower `n_max` as rows are repaired, never raise it to let a release through. A row
#'   that names no dataset or test is an error
#' @param date_min the earliest plausible sample date
#' @param today the date after which a sample is in the future
#' @return a tibble: `dataset_key`, `test`, `status` (`pass` / `fail`), `n_bad`, `detail`
#' @export
#' @concept check
#' @seealso [run_test_suites()], [check_measurement_bounds()]
#' @examples
#' \dontrun{
#' cat <- calcofi4r::cc_catalog("latest")
#' test_release_datasets(con, \(t) calcofi4r::cc_read_parquet_sql(calcofi4r::cc_release_sources(cat, t)))
#' }
test_release_datasets <- function(con, tbl = identity, datasets = NULL, known = NULL, date_min = "1900-01-01", today = Sys.Date()) {
  q <- function(...) DBI::dbGetQuery(con, paste0(...))
  if (is.null(datasets)) datasets <- q("SELECT dataset_key FROM ", tbl("dataset"), " ORDER BY 1")$dataset_key
  if (!length(datasets)) stop("test_release_datasets(): the release lists no dataset", call. = FALSE)
  smp <- q("SELECT dataset_key, count(*) AS n,
      count(*) FILTER (WHERE latitude NOT BETWEEN -90 AND 90 OR longitude NOT BETWEEN -180 AND 180) AS bad_pos,
      count(*) FILTER (WHERE (latitude IS NULL) <> (longitude IS NULL)) AS half_pos,
      count(*) FILTER (WHERE datetime::DATE > DATE '", format(as.Date(today)), "' OR datetime::DATE < DATE '", format(as.Date(date_min)), "') AS bad_date
    FROM ", tbl("sample"), " GROUP BY 1")
  # one pass over the observations: a row per dataset and measurement type, against the range the registry declares
  obs <- q("WITH o AS (SELECT dataset_key, sample_key, measurement_type, value, NULL::VARCHAR AS taxon_key FROM ", tbl("obs_env"), "
                 UNION ALL SELECT dataset_key, sample_key, measurement_type, value, taxon_key FROM ", tbl("obs_bio"), "),
      s AS (SELECT DISTINCT dataset_key AS d, sample_key FROM ", tbl("sample"), "), t AS (SELECT DISTINCT taxon_key FROM ", tbl("taxon"), ")
    SELECT o.dataset_key, o.measurement_type, count(*) AS n, count(*) FILTER (WHERE s.sample_key IS NULL) AS no_sample,
      count(*) FILTER (WHERE isnan(o.value) OR isinf(o.value)) AS not_number,
      count(*) FILTER (WHERE NOT isnan(o.value) AND (o.value < m.valid_min OR o.value > m.valid_max)) AS out_of_range,
      count(*) FILTER (WHERE o.taxon_key IS NOT NULL AND t.taxon_key IS NULL) AS no_taxon,
      bool_or(m.measurement_type IS NOT NULL) AS described, bool_or(m.valid_min IS NOT NULL OR m.valid_max IS NOT NULL) AS ranged
    FROM o LEFT JOIN s ON s.sample_key = o.sample_key
      LEFT JOIN t ON t.taxon_key = o.taxon_key
      LEFT JOIN (SELECT measurement_type, TRY_CAST(valid_min AS DOUBLE) AS valid_min, TRY_CAST(valid_max AS DOUBLE) AS valid_max
                 FROM ", tbl("measurement_type"), ") m ON m.measurement_type = o.measurement_type
    GROUP BY 1, 2")
  num  <- function(x) format(x, big.mark = ",", scientific = FALSE, trim = TRUE)
  one  <- function(dk) {
    s <- smp[smp$dataset_key == dk, ]; o <- obs[obs$dataset_key == dk, ]
    n_s <- sum(s$n); n_o <- sum(o$n); tot <- function(cl) sum(as.numeric(o[[cl]]))
    row <- function(test, n_bad, detail = "") tibble::tibble(dataset_key = dk, test = test,
      status = if (n_bad == 0) "pass" else "fail", n_bad = as.numeric(n_bad), detail = detail)
    worst <- function(cl) { b <- o[o[[cl]] > 0, ]; if (!nrow(b)) return("")
      paste(sprintf("%s: %s", b$measurement_type, num(b[[cl]])), collapse = "; ") }
    bare <- sum(!o$ranged); undescribed <- o$measurement_type[!o$described]
    dplyr::bind_rows(
      row("has rows", as.integer(n_s + n_o == 0), sprintf("%s samples, %s observations", num(n_s), num(n_o))),
      row("every observation belongs to a sample", tot("no_sample"), worst("no_sample")),
      row("no value outside its declared range", tot("out_of_range"),
          paste(c(if (tot("out_of_range") > 0) worst("out_of_range"),
                  if (bare > 0) sprintf("%d of %d measurement types declare no range", bare, nrow(o))), collapse = " | ")),
      row("no value infinite or not a number", tot("not_number"), worst("not_number")),
      row("every measurement type is described", length(undescribed), paste(undescribed, collapse = ", ")),
      row("every taxon is described", tot("no_taxon"), worst("no_taxon")),
      row("every position is on the globe", sum(s$bad_pos)),
      row("no position is half missing", sum(s$half_pos)),
      row("no impossible sample date", sum(s$bad_date)))
  }
  res <- dplyr::bind_rows(lapply(datasets, one))
  for (i in seq_len(NROW(known))) {
    k <- which(res$dataset_key == known$dataset_key[i] & res$test == known$test[i])
    if (!length(k)) stop(sprintf("test_release_datasets(): `known` names no such test: %s, \"%s\"", known$dataset_key[i], known$test[i]), call. = FALSE)
    if (res$n_bad[k] > 0 && res$n_bad[k] <= known$n_max[i]) {
      res$status[k] <- "pass"; res$detail[k] <- paste(c(if (nzchar(res$detail[k])) res$detail[k], sprintf("known: %s of at most %s", num(res$n_bad[k]), num(known$n_max[i]))), collapse = " | ") }
  }
  res
}

#' Run the unit tests of the CalCOFI repositories, side by side
#'
#' Runs each suite in its own process, the R ones split into parts, and returns a row per suite. A suite that runs no test at all, times
#' out or skips everything **fails**: a filter that matched nothing looks exactly like a pass otherwise.
#'
#' The suites are tested as they are on disk, like the packages' README examples in `test_release.qmd`, so pull the
#' checkouts first. The README tests are left out here because that notebook runs them against the release under test.
#'
#' @param dir folder holding the sibling checkouts
#' @param suites a named list as [cc_test_suites()] returns
#' @param workers how many processes at once
#' @param timeout seconds before a process is stopped and counted as a failure
#' @return a tibble: `suite`, `status` (`pass` / `fail`), `n_test`, `n_fail`, `n_skip`, `ms`, `detail` (what failed)
#' @export
#' @concept check
#' @seealso [test_release_datasets()]
#' @examples
#' \dontrun{
#' run_test_suites(here::here(".."))
#' }
run_test_suites <- function(dir, suites = cc_test_suites(dir), workers = max(1L, parallel::detectCores() %/% 2L), timeout = 900) {
  jobs <- unlist(lapply(names(suites), function(s) lapply(suites[[s]], function(j) c(j, suite = s))), recursive = FALSE)
  done <- vector("list", length(jobs)); live <- list(); at <- 0L
  on.exit(for (l in live) l$p$kill_tree(), add = TRUE)
  while (at < length(jobs) || length(live)) {
    while (length(live) < workers && at < length(jobs)) {
      at <- at + 1L; j <- jobs[[at]]; log <- tempfile("suite-", fileext = ".log"); out <- tempfile("suite-")
      p <- tryCatch(processx::process$new(j$cmd, gsub("{out}", out, j$args, fixed = TRUE), wd = j$wd, stdout = log, stderr = "2>&1",
                                          env = c("current", NOT_CRAN = "true", j$env), cleanup_tree = TRUE), error = identity)
      if (inherits(p, "error")) done[[at]] <- list(suite = j$suite, n = 0, fail = 1, skip = 0, ms = 0, what = paste("did not start:", conditionMessage(p)))
      else live[[as.character(at)]] <- list(p = p, j = j, t = Sys.time(), log = log, out = out)
    }
    for (k in names(live)) {
      l <- live[[k]]; ms <- as.numeric(difftime(Sys.time(), l$t, units = "secs")) * 1000
      slow <- ms > timeout * 1000; if (l$p$is_alive() && !slow) next
      if (slow) l$p$kill_tree()
      r <- if (slow) NULL else tryCatch(l$j$read(l$out), error = function(e) NULL)
      tail <- paste(utils::tail(readLines(l$log, warn = FALSE), 8), collapse = "\n")
      if (is.null(r)) r <- list(n = 0, fail = 1, skip = 0, what = if (slow) sprintf("stopped after %s s", timeout) else paste("no result:", tail))
      else if (r$n - r$skip <= 0) { r$fail <- max(1, r$fail); r$what <- "ran no test" }
      else if (!identical(l$p$get_exit_status(), 0L) && r$fail == 0) { r$fail <- 1; r$what <- paste("exited with an error:", tail) }
      done[[as.integer(k)]] <- c(r, suite = l$j$suite, ms = ms); live[[k]] <- NULL; unlink(c(l$log, l$out))
    }
    if (length(live)) Sys.sleep(0.2)
  }
  dplyr::bind_rows(lapply(names(suites), function(s) {
    d <- Filter(function(x) identical(x$suite, s), done); add <- function(f) sum(vapply(d, function(x) as.numeric(x[[f]]), 0))
    if (!length(d)) d <- list(list(n = 0, fail = 1, skip = 0, ms = 0, what = "no test file found"))
    what <- unlist(lapply(d, `[[`, "what")); what <- what[!is.na(what) & nzchar(what)]
    tibble::tibble(suite = s, status = if (add("fail") == 0) "pass" else "fail", n_test = add("n"), n_fail = add("fail"), n_skip = add("skip"),
                   ms = max(vapply(d, function(x) as.numeric(x$ms), 0)), detail = paste(what, collapse = "; "))
  }))
}

#' The unit test suites a release depends on
#'
#' `calcofi4db`, `calcofi4r`, `calcofi4py`, the Explorer (`explore`) and the ingest helpers (`workflows`), as the commands
#' [run_test_suites()] runs. Every checkout is required: a missing one is an error, never a suite quietly left out.
#'
#' @param dir folder holding the sibling checkouts
#' @param parts how many processes the `calcofi4db` tests are split over
#' @param python the Python that has `calcofi4py` and `pytest`; default `CALCOFI_PY`, else the checkout's `.venv`
#' @return a named list, one element per suite, each a list of jobs (`cmd`, `args`, `wd`, `env`, `read`)
#' @export
#' @concept check
cc_test_suites <- function(dir, parts = 5L, python = Sys.getenv("CALCOFI_PY", "")) {
  at <- function(...) normalizePath(file.path(dir, ...), mustWork = FALSE)
  miss <- Filter(function(r) !dir.exists(at(r)), c("calcofi4db", "calcofi4r", "calcofi4py", "explore", "workflows"))
  if (length(miss)) stop("clone these beside each other in ", dir, ": ", paste(miss, collapse = ", "), call. = FALSE)
  if (!nzchar(python)) python <- file.path(at("calcofi4py"), ".venv/bin/python") # not normalizePath(): it follows the link out of the environment
  if (!file.exists(at("explore", "node_modules"))) stop("run `npm ci` in ", at("explore"), call. = FALSE)
  r_files <- function(repo, sub = "tests/testthat", pattern = "^test-.*[.]R$") list.files(at(repo, sub), pattern, full.names = TRUE)
  r4r <- r_files("calcofi4r"); r4r <- r4r[basename(r4r) != "test-readme.R"]
  pkg_r <- function(files, repo, k) lapply(.deal(files, k), .suite_r, wd = at(repo), pkg = repo)
  list(
    calcofi4db = pkg_r(r_files("calcofi4db"), "calcofi4db", parts),
    calcofi4r  = pkg_r(r4r, "calcofi4r", 3L),
    calcofi4py = list(list(cmd = python, args = c("-m", "pytest", "-q", "--ignore=tests/test_readme.py", "--junitxml={out}"), wd = at("calcofi4py"), read = .read_junit)),
    explore    = list(list(cmd = "npx", args = c("vitest", "run", "--reporter=json", "--outputFile={out}"), wd = at("explore"), read = .read_vitest)),
    workflows  = list(.suite_r(r_files("workflows"), at("workflows")), .suite_r(r_files("workflows", "scripts", "^test_.*[.]R$"), at("workflows"))))
}

# files dealt over k parts, none of them empty
.deal <- function(x, k) unname(split(x, (seq_along(x) - 1L) %% max(1L, min(k, length(x)))))

# a set of testthat files in a fresh R: the results as a table, read back by .read_testthat(). A file that dies outside a
# test_that() block is one failed test, so it cannot vanish from the count
.suite_r <- function(files, wd, pkg = NULL) {
  code <- sprintf('
    files <- %s; pkg <- %s
    if (!is.null(pkg)) { suppressMessages(pkgload::load_all(".", quiet = TRUE)) }
    one <- function(f) tryCatch({
      env <- if (is.null(pkg)) new.env(parent = globalenv()) else testthat::test_env(pkg)
      d <- as.data.frame(testthat::test_file(f, reporter = "silent", stop_on_failure = FALSE, package = pkg, load_package = "none", env = env))
      if (!nrow(d)) return(NULL)
      data.frame(file = basename(f), test = ifelse(is.na(d$test), "stopped outside any test", d$test), failed = d$failed > 0 | d$error, skipped = d$skipped)
    }, error = function(e) data.frame(file = basename(f), test = conditionMessage(e), failed = TRUE, skipped = FALSE))
    saveRDS(do.call(rbind, lapply(files, one)), commandArgs(TRUE)[1])',
    paste(deparse(files), collapse = ""), deparse(pkg))
  list(cmd = file.path(R.home("bin"), "Rscript"), args = c("-e", code, "{out}"), wd = wd, read = .read_testthat)
}
.named_few <- function(x) if (length(x)) paste(c(utils::head(x, 5), if (length(x) > 5) sprintf("and %d more", length(x) - 5)), collapse = "; ") else ""
.read_testthat <- function(f) {
  d <- readRDS(f); if (is.null(d)) return(list(n = 0, fail = 0, skip = 0, what = ""))
  list(n = nrow(d), fail = sum(d$failed), skip = sum(d$skipped), what = .named_few(sprintf("%s: %s", d$file, d$test)[d$failed]))
}
.read_junit <- function(f) {
  x <- paste(readLines(f, warn = FALSE), collapse = " "); s <- regmatches(x, regexpr("<testsuite [^>]*>", x))
  a <- function(k) as.numeric(sub(sprintf('.* %s="([0-9]+)".*', k), "\\1", s))
  bad <- regmatches(x, gregexpr('<testcase [^>]*[^/]><(failure|error)', x))[[1]]
  list(n = a("tests"), fail = a("failures") + a("errors"), skip = a("skipped"), what = .named_few(sub('.* name="([^"]*)".*', "\\1", bad)))
}
.read_vitest <- function(f) {
  j <- jsonlite::fromJSON(f, simplifyVector = FALSE)
  bad <- unlist(lapply(j$testResults, function(r) lapply(r$assertionResults, function(a) if (identical(a$status, "failed")) a$fullName)))
  # a file that does not load has no assertion to fail, only a failed suite
  list(n = j$numTotalTests, fail = max(j$numFailedTests, if (isTRUE(j$success)) 0 else 1), skip = j$numPendingTests + (j$numTodoTests %||% 0), what = .named_few(bad))
}
