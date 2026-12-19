# release_columns.csv in merge_metadata_json(): fills what an ingest left empty, and replaces
# an ingest's description only on a row marked `replace` (a description that is wrong, not missing)

test_that("release_columns.csv fills empties, and replaces only where `replace` is TRUE", {
  ing <- withr::local_tempfile(fileext = ".json")
  jsonlite::write_json(list(
    provider = "swfsc", dataset = "ichthyo",
    tables = list(cruise = list(name_long = "Cruise")),
    columns = list(
      "cruise.cruise_uuid" = list(name_long = "Cruise Uuid", description_md = "CalCOFI species identifier"),
      "cruise.cruise_key"  = list(name_long = "Cruise Key", description_md = "Natural key YYMMKK"),
      "cruise.ship_key"    = list(name_long = "Ship Key", description_md = "The ship, as the ingest says"),
      "cruise.date_min"    = list(name_long = "Date Min", description_md = ""))),
    ing, auto_unbox = TRUE)
  rc <- withr::local_tempfile(fileext = ".csv")
  readr::write_csv(tibble::tibble(
    table = "cruise",
    column = c("cruise_uuid", "cruise_key", "ship_key", "date_min"),
    name_long = c("Cruise UUID", "", "", "Date (first event)"),
    units = "",
    description_md = c("SWFSC CruiseId.", "YYYY-MM-NODC.", "FK to ship.", "First event date."),
    replace = c(TRUE, TRUE, FALSE, NA)), rc, na = "")
  out <- withr::local_tempfile(fileext = ".json")
  merge_metadata_json(paths = ing, output_path = out, release_columns_csv = rc)
  cols <- jsonlite::read_json(out, simplifyVector = TRUE)$columns
  expect_equal(cols[["cruise.cruise_uuid"]]$description_md, "SWFSC CruiseId.")   # replaced
  expect_equal(cols[["cruise.cruise_uuid"]]$name_long, "Cruise UUID")
  expect_equal(cols[["cruise.cruise_key"]]$description_md, "YYYY-MM-NODC.")
  expect_equal(cols[["cruise.cruise_key"]]$name_long, "Cruise Key")             # empty cell keeps the ingest's
  expect_equal(cols[["cruise.ship_key"]]$description_md, "The ship, as the ingest says")  # no replace: kept
  expect_equal(cols[["cruise.date_min"]]$description_md, "First event date.")    # empty: filled
})
