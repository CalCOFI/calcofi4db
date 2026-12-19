# read_csv_files() / read_csv_metadata(): a column blank for its first rows keeps its later values.
# Regression for the bottle file (895,371 rows): pH1, pH2, DIC2, TA2 and the DIC comments were blank
# until row 797,208, readr guessed them logical from the first 1,000 rows and every value was lost
# (Betty Huang's download audit, 2026-12-16, finding 23).
late_csv <- function(n_blank = 1500, env = parent.frame()) {
  dir_csv <- withr::local_tempdir(.local_envir = env)
  d <- data.frame(
    id      = seq_len(n_blank + 3),
    ph1     = c(rep(NA, n_blank), 7.91, 7.88, NA),
    comment = c(rep(NA, n_blank), "bubble in sample", NA, "redo"))
  readr::write_csv(d, file.path(dir_csv, "bottle.csv"), na = "")
  dir_csv
}

test_that("a column blank for its first 1,500 rows is read with its values (numeric and text)", {
  dir_csv <- late_csv()
  dir_ingest <- withr::local_tempdir()
  m <- read_csv_metadata(dir_csv, dir_ingest)
  d <- m$data$data[[1]]
  expect_type(d$ph1, "double")
  expect_equal(sum(!is.na(d$ph1)), 2L)
  expect_equal(d$ph1[1501:1502], c(7.91, 7.88))
  expect_type(d$comment, "character")
  expect_equal(sum(!is.na(d$comment)), 2L)
  expect_identical(m$fields$type[m$fields$fld == "ph1"], "numeric")
})

test_that("readr's own default (1,000 rows) is what lost them: the guard is guess_max = Inf", {
  dir_csv <- late_csv()
  expect_error(read_csv_metadata(dir_csv, withr::local_tempdir(), guess_max = 1000),
               "do not parse")
})

test_that("a value that does not parse as its column's type stops the read, never becomes NA", {
  dir_csv <- withr::local_tempdir()
  writeLines(c("id,x", "1,2", "2,3", "3,4"), file.path(dir_csv, "a.csv"))
  expect_silent(read_csv_typed(file.path(dir_csv, "a.csv")))
  # a short row is a parse problem too
  writeLines(c("id,x", "1,2", "2"), file.path(dir_csv, "b.csv"))
  expect_error(read_csv_typed(file.path(dir_csv, "b.csv")), "b.csv")
})
