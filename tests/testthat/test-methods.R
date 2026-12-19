# METHODS.md per dataset: path, skeleton, check, read ------------------------------------

test_that("dataset_methods_path() and _url() split the key at its first underscore", {
  expect_equal(dataset_methods_path("calcofi_bottle", "/m"), "/m/calcofi/bottle/METHODS.md")
  expect_equal(dataset_methods_path("cce-lter_poc-pon", "/m"), "/m/cce-lter/poc-pon/METHODS.md")
  expect_equal(dataset_methods_url("swfsc_ichthyo"),
               "https://github.com/CalCOFI/workflows/blob/main/metadata/swfsc/ichthyo/METHODS.md")
  expect_error(dataset_methods_path("nounderscore", "/m"), "not a dataset_key")
})

test_that("methods_skeleton() writes every section, in order, and invents nothing", {
  x <- methods_skeleton("p_d", list(), dataset_name = "A dataset")
  l <- strsplit(x, "\n")[[1]]
  expect_equal(l[1], "# Methods: A dataset")
  expect_equal(sub("^## ", "", grep("^## ", l, value = TRUE)), METHODS_SECTIONS)
  # with an empty record every section is the placeholder alone
  expect_equal(sum(l == METHODS_TODO), length(METHODS_SECTIONS))
  expect_true(endsWith(x, "\n")); expect_false(endsWith(x, "\n\n"))
})

test_that("methods_skeleton() fills a section only from the record, and cites the field", {
  meta <- list(description = "Short.", abstract = "The long abstract.",
               collection = "Niskin bottles", quality_control_md = "Flags 1-9.",
               maintenance = "Quarterly", contact = "a@b.org",
               creators = list(list(name = "Ann Lee", organization = "SIO"), list(name = "")),
               references = list(list(label = "A paper", url = "https://x.org/1")),
               citation_main = "Lee 2020. Data.", doi = "10.1/abc")
  x <- methods_skeleton("p_d", meta)
  l <- strsplit(x, "\n")[[1]]
  sec <- function(s) {
    i <- match(paste("##", s), l); j <- c(which(grepl("^## ", l)), length(l) + 1)
    j <- j[j > i][1]; b <- l[(i + 1):(j - 1)]; b[nzchar(b)]
  }
  expect_equal(sec("What was measured"), c("The long abstract.", "_Source: `dataset_meta.yml`, `abstract`._"))
  expect_equal(sec("How it was collected")[1], "**In one line:** Niskin bottles")
  expect_equal(sec("How it was processed"), METHODS_TODO)
  expect_equal(sec("Quality control and flags")[2], "_Source: `dataset_meta.yml`, `quality_control_md`._")
  expect_equal(sec("What this download leaves out"), METHODS_TODO)
  # a cadence is not a history of the method: the placeholder stays
  expect_equal(sec("Changes over time"), c("**Update cadence:** Quarterly",
                                           "_Source: `dataset_meta.yml`, `maintenance`._", METHODS_TODO))
  expect_equal(sec("Who to ask")[c(1, 3)], c("Contact: a@b.org", "Creators: Ann Lee (SIO)"))
  r <- sec("References")
  expect_equal(r[1], "- A paper: <https://x.org/1>")
  expect_true("DOI: <https://doi.org/10.1/abc>" %in% r)
  expect_false(grepl("Short.", x, fixed = TRUE))   # the abstract wins over the description
})

test_that("methods_skeleton() adds sourced extra paragraphs, which replace the history placeholder", {
  x <- methods_skeleton("p_d", list(maintenance = "Ongoing"),
                        extra = list("Changes over time" = "From 1993 a CTD. _Source: issue #69._"))
  l <- strsplit(x, "\n")[[1]]
  i <- match("## Changes over time", l); j <- match("## Who to ask", l)
  b <- l[(i + 1):(j - 1)]; b <- b[nzchar(b)]
  expect_equal(b[3], "From 1993 a CTD. _Source: issue #69._")
  expect_false(METHODS_TODO %in% b)
  expect_error(methods_skeleton("p_d", extra = list("Not a section" = "x")))
})

test_that("check_dataset_methods() reports missing files, missing sections and unwritten ones", {
  md <- withr::local_tempdir()
  dir.create(file.path(md, "p", "full"), recursive = TRUE)
  dir.create(file.path(md, "p", "part"), recursive = TRUE)
  writeLines(methods_skeleton("p_full", list(abstract = "Measured.")), file.path(md, "p", "full", "METHODS.md"))
  writeLines(c("# Methods", "", "## What was measured", "", "Things."), file.path(md, "p", "part", "METHODS.md"))
  ck <- check_dataset_methods(c("p_full", "p_part", "p_none"), md)
  expect_equal(ck$exists, c(TRUE, TRUE, FALSE))
  expect_equal(ck$ok, c(TRUE, FALSE, FALSE))
  expect_equal(ck$sections, c(8L, 1L, 0L))
  expect_equal(ck$unwritten[1], 7L)          # all but What was measured
  expect_match(ck$missing_sections[2], "^How it was collected; ")
  expect_equal(nrow(check_dataset_methods(character(), md)), 0)
  # a Google Docs round trip re-spells the placeholder's emphasis: still unwritten
  x <- readLines(file.path(md, "p", "full", "METHODS.md"))
  writeLines(gsub(METHODS_TODO, "*To be written by the data provider.*", x, fixed = TRUE),
             file.path(md, "p", "full", "METHODS.md"))
  expect_equal(check_dataset_methods("p_full", md)$unwritten, 7L)
})

test_that("read_dataset_methods() returns the text and stops when it is missing or empty", {
  md <- withr::local_tempdir()
  dir.create(file.path(md, "p", "d"), recursive = TRUE)
  expect_error(read_dataset_methods("p_d", md), "p_d has no METHODS.md")
  writeLines("", file.path(md, "p", "d", "METHODS.md"))
  expect_error(read_dataset_methods("p_d", md), "is empty")
  writeLines(c("# Methods", "", "Text."), file.path(md, "p", "d", "METHODS.md"))
  expect_equal(read_dataset_methods("p_d", md), "# Methods\n\nText.")
})
