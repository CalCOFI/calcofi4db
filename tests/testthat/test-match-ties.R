test_that("a tied cast or bottle always resolves to the lowest id, whatever the row order", {
  check <- function(rev) {
    con <- DBI::dbConnect(duckdb::duckdb())
    withr::defer(DBI::dbDisconnect(con, shutdown = TRUE))
    o <- function(d) if (rev) d[rev(seq_len(nrow(d))), ] else d
    t0 <- as.POSIXct("2014-07-01", tz = "UTC")
    DBI::dbWriteTable(con, "x", data.frame(site_key = "090.0 090.0", datetime_start_utc = t0, depth_m = c(50, 104)))
    DBI::dbWriteTable(con, "casts", o(data.frame(cast_id = c(7L, 9L, 3L), site_key = "090.0 090.0",
      datetime_start_utc = t0 + 86400 * c(0, 0, 1))))
    DBI::dbWriteTable(con, "bottle", o(data.frame(bottle_id = c(11L, 12L, 13L, 14L), cast_id = 7L,
      depth_m = c(49.5, 50.5, 104, 104.2))))
    suppressMessages({ match_by_site_datetime(con, "x", "casts"); match_nearest_by_depth(con, "x", "bottle") })
    r <- DBI::dbGetQuery(con, "SELECT cast_id, bottle_id FROM x ORDER BY depth_m")
    expect_equal(r$cast_id, c(7L, 7L)); expect_equal(r$bottle_id, c(11L, 13L))
  }
  check(FALSE); check(TRUE)
})
