# the dataset catalog record ------------------------------------------------------
#
# One generated record per dataset_key — `datasets.json`, written beside
# `catalog.json` at release (plan 2026-09-05 "CalCOFI.io as a dataset catalog",
# § D-1, Appendix A). It JOINS what the release already measures (metadata.json's
# dataset block, coverage.json's roll-ups, catalog.json's content-addressed
# objects) with the reviewable registries in workflows/metadata/ (category,
# provider, license, dataset_status, distribution, portal, the per-dataset
# descriptive sidecar and questions) and with what the live services answer NOW
# (ERDDAP's allDatasets, the netCDF manifests). Nothing here is authored on a
# page: a dataset fact has exactly one home and the record points at it.
#
# Rules (Appendix A): every URL is absolute; `null`, never `""`; a field the
# release cannot supply is null (the page degrades), never invented;
# distributions[] lists endpoints that answered at release time, or that a
# registry row declares with its status. The builder never touches the network:
# the measured inputs (ERDDAP ids, netCDF manifests, since-versions) are fetched
# by small helpers with an injectable `fetch`, so the tests run on fixtures.

#' @keywords internal
CC_DATASETS_SCHEMA_VERSION <- "1.2"

#' @keywords internal
CC_DATASET_PAGE_BASE <- "https://calcofi.io/datasets/"

#' @keywords internal
CC_STORAGE_HTTPS <- "https://storage.googleapis.com/calcofi-db"

#' @keywords internal
CC_ERDDAP_BASE <- "https://erddap.calcofi.io/erddap"

#' @keywords internal
CC_NETCDF_HTTPS <- "https://storage.googleapis.com/calcofi-files-public/netcdf"

#' @keywords internal
CC_WORKFLOWS_ISSUES <- "https://github.com/CalCOFI/workflows/issues/"

DISTRIBUTION_COLS <- c("dataset_key", "kind", "portal", "id", "url", "title", "status",
                       "superseded_by", "observed_utc", "notes")
PORTAL_COLS       <- c("portal", "name", "kind", "url", "full_archive", "versioning", "doi_issued",
                       "query_by_xyt", "query_by_taxa", "multiple_formats", "api_access",
                       "harvests_from_us", "observe_method", "notes")
HOLDINGS_COLS     <- c("key", "name", "category", "provider", "status", "link", "doi", "module",
                       "lead_name", "lead_email", "lead_affiliation", "priority_caloos", "gh_issue",
                       "notes")
DATASET_STATUS_PUBLISH_COLS <- c("publish_obis", "publish_erddap", "publish_edi", "publish_ncei",
                                 "publish_caloos")

# vocabularies ---------------------------------------------------------------------

#' The controlled vocabularies of the dataset catalog registries
#'
#' `distribution_kinds()` — what a `metadata/distribution.csv` row (and a
#' `distributions[]` entry) is: `download` (bytes you can fetch), `service` (a
#' queryable endpoint), `mirror` (the same rows served by someone else),
#' `source` (where the ingest read from), `archive` (a DOI-minting deposit), and
#' — record-only, derived — `page` (a calcofi.org page), `notebook` (the
#' ingest) and `bundle` (a zip of the dataset's tables a person can open, by format, from
#' `publish_to-zip.qmd`'s manifest; see [bundle_manifest_entry()]). `distribution_portals()` — the host families a URL is classified
#' into by [classify_portal()]. `distribution_statuses()` — `current` (answers
#' today), `superseded` (a newer record exists: see `superseded_by`), `retired`
#' (the authority no longer serves it), `external` (a portal we do not run,
#' listed as declared) and `planned`. `registration_statuses()` — what a
#' `registrations[]` row says: `published`, `planned`, `n/a`.
#' `holding_statuses()` — a dataset without a release: `planned`, `external`,
#' `archived`. `visibility_values()` — `public` | `internal` (Decision 25: an
#' internal dataset is in the record and flagged; every public surface skips it).
#'
#' @return Character vectors.
#' @export
#' @concept catalog
distribution_kinds <- function() c("download", "service", "mirror", "source", "archive", "page", "notebook", "bundle")

#' @rdname distribution_kinds
#' @export
distribution_portals <- function() c(
  "erddap", "erddap-noaa", "edi", "ncei", "obis", "ipt", "caloos", "datazoo", "ucsd-library",
  "zenodo", "ncbi", "calcofi.org", "gcs", "other")

#' @rdname distribution_kinds
#' @export
distribution_statuses <- function() c("current", "superseded", "retired", "external", "planned")

#' @rdname distribution_kinds
#' @export
registration_statuses <- function() c("published", "planned", "n/a")

#' @rdname distribution_kinds
#' @export
holding_statuses <- function() c("planned", "external", "archived")

#' @rdname distribution_kinds
#' @export
visibility_values <- function() c("public", "internal")

# the descriptive dataset_meta keys: provider-editable, sidecar-resident (plan § D-9)
#' The `dataset_meta` keys that live in the descriptive sidecar, not the notebook
#'
#' Plan § D-9 (Decision 14) splits an ingest's `calcofi.dataset_meta` in two:
#' the **structural** keys stay in the notebook YAML (`dataset_name`,
#' `dataset_name_short`, `category`, `color`, `tables`, `in_release` — what the
#' pipeline needs to run and group), and the **descriptive** keys — the ones a
#' provider edits in a Google Sheet — move to
#' `metadata/{provider}/{dataset}/dataset_meta.yml`. [read_calcofi_meta()]
#' merges the two; `scripts/build_workflows_index.R` errors when a descriptive
#' key is still found in a notebook.
#'
#' @return Character vector of key names.
#' @export
#' @concept catalog
dataset_meta_descriptive_keys <- function() c(
  "description", "abstract", "methods_md", "study_extent", "sampling_description",
  "quality_control_md", "maintenance", "creators", "associated_parties", "contact", "keywords",
  "keywords_gcmd", "funding", "acknowledgement", "citation_main", "citation_others", "license",
  "license_url", "doi", "pi_names", "link_calcofi_org", "link_data_source", "link_others",
  "coverage_temporal", "coverage_spatial", "visibility",
  # the reader's words (schema 1.2, `display`): they were typed in the site's
  # `_data/dataset_extras.yml` until 2026-11-24 and are a provider's to edit
  "description_short", "description_lede", "notes_md", "collection", "analysis", "analysis_org",
  "collection_status", "references")

#' @rdname dataset_meta_descriptive_keys
#' @export
dataset_meta_structural_keys <- function() c(
  "dataset_name", "dataset_name_short", "category", "color", "tables", "in_release",
  # display keys (schema 1.2): the plain name a browser recognises, the collection-method
  # picture (`metadata/collection_method.csv`) and the browse tile (`metadata/browse_group.csv`)
  "dataset_name_plain", "collection_method", "browse_group")

#' @rdname dataset_meta_descriptive_keys
#' @export
collection_statuses <- function() c("ongoing", "ended")

# small helpers --------------------------------------------------------------------

.has_value <- function(x) {
  # a scalar that is a value: not NULL, not NA, not ""
  if (is.null(x) || length(x) == 0) return(FALSE)
  x <- x[[1]]
  !(is.na(x) || (is.character(x) && !nzchar(trimws(x))))
}
.or_null <- function(x) if (.has_value(x)) x[[1]] else NULL
# derive_registration_id() answers NA for "this URL names nothing"; the record says NULL
.na_null <- function(x) if (length(x) && !is.na(x[1]) && nzchar(x[1])) x[1] else NULL
# The first sentence of a description — what a one-line row on a page can hold. A sentence boundary
# is a full stop followed by whitespace and a CAPITAL: cutting at every full stop turned
# "built from spp. and the taxon table" into "built from spp." (measured on the taxon table's
# description, 2026-09-05).
.first_sentence <- function(x) {
  x <- gsub("[\r\n]+", " ", .s(x))
  if (!nzchar(x)) return(NULL)
  # …or a backtick: these descriptions open sentences with a column name (`obs` resolves its …)
  m <- regexpr("[.!?][[:space:]]+[A-Z`]", x)
  if (m > 0) trimws(substr(x, 1, m)) else trimws(x)
}
.chr_or_null <- function(x) if (.has_value(x)) as.character(x[[1]]) else NULL
.num_or_null <- function(x) if (.has_value(x)) as.numeric(x[[1]]) else NULL
.int_or_null <- function(x) if (.has_value(x)) as.integer(x[[1]]) else NULL

# a character vector -> a JSON array (I() keeps a length-1 vector an array under
# auto_unbox); empty -> an empty array, never null
.arr <- function(x) {
  x <- as.character(unlist(x))
  x <- x[!is.na(x) & nzchar(trimws(x))]
  I(unname(x))
}
# split a `;`-joined registry string into a JSON array
.split_semi <- function(x) {
  if (!.has_value(x)) return(.arr(character()))
  .arr(trimws(strsplit(as.character(x[[1]]), ";", fixed = TRUE)[[1]]))
}

# parse a JSON file/URL, or pass a list through; never simplify (shapes stay stable)
.read_json <- function(x) {
  if (is.character(x)) return(jsonlite::fromJSON(x, simplifyVector = FALSE))
  x
}

# rows of a JSON array that jsonlite may have simplified to a data.frame: always a
# list of lists
.rows <- function(x) {
  if (is.null(x)) return(list())
  if (is.data.frame(x)) return(lapply(seq_len(nrow(x)), function(i) as.list(x[i, , drop = FALSE])))
  x
}
# a named block (metadata.json datasets{}) or an array with provider/dataset — keyed
.keyed_datasets <- function(ds) {
  ds <- .rows(ds)
  if (!length(ds)) return(list())
  if (!is.null(names(ds)) && all(nzchar(names(ds)))) return(ds)
  keys <- vapply(ds, function(d) paste0(.s(d[["provider"]]), "_", .s(d[["dataset"]])), "")
  stats::setNames(ds, keys)
}

# is `u` under the URL root `base` (NULL/empty: never)
.under_base <- function(u, base) {
  b <- .s(base)
  nzchar(b) && startsWith(u, paste0(sub("/+$", "", b), "/"))
}

# one HTTP probe: a one-byte ranged GET (HEAD is refused by EDI's mapbrowse; a
# ranged GET answers 200/206 everywhere we link and never pulls a parquet). Returns
# the status, NA when the server did not answer.
.http_probe <- function(url, timeout = 30) {
  if (!requireNamespace("curl", quietly = TRUE))
    stop("Package 'curl' is required for the network half of check_dataset_catalog()", call. = FALSE)
  h <- curl::new_handle(range = "0-0", followlocation = TRUE, timeout = timeout,
                        connecttimeout = 10, useragent = "calcofi4db dataset catalog check (https://calcofi.io)")
  r <- tryCatch(curl::curl_fetch_memory(url, handle = h), error = function(e) NULL)
  if (is.null(r)) NA_integer_ else as.integer(r[["status_code"]])
}

#' The STAC root a release writes
#'
#' One rule, so the catalog builder, the catalog check and `release_database.qmd`'s STAC upload
#' cannot disagree: a staging release prefix writes `stac-staging/`, every other one `stac/`.
#'
#' @param release_prefix the bucket-relative releases prefix the run writes to
#' @param bucket the GCS bucket
#' @return the https root, e.g. `https://storage.googleapis.com/calcofi-db/stac`
#' @export
#' @concept catalog
#' @examples
#' release_stac_base("ducklake-staging/releases")
release_stac_base <- function(release_prefix = "ducklake/releases", bucket = "calcofi-db") {
  stopifnot(is.character(release_prefix), length(release_prefix) == 1)
  sprintf("https://storage.googleapis.com/%s/%s", bucket,
          if (grepl("staging", release_prefix)) "stac-staging" else "stac")
}

# registries -------------------------------------------------------------------------

.read_registry_csv <- function(path, cols, what) {
  stopifnot(file.exists(path))
  d <- readr::read_csv(path, na = "", show_col_types = FALSE,
                       col_types = readr::cols(.default = readr::col_character()))
  miss <- setdiff(cols, names(d))
  if (length(miss))
    stop(what, " registry ", path, " is missing column(s): ", paste(miss, collapse = ", "),
         "\n  Expected: ", paste(cols, collapse = ", "), call. = FALSE)
  check_registry_na_strings(d, path)
  d
}

.check_vocab <- function(d, col, allowed, path) {
  bad <- setdiff(stats::na.omit(unique(d[[col]])), allowed)
  if (length(bad))
    stop("unknown `", col, "` in ", path, ": ", paste(bad, collapse = ", "),
         "\n  Allowed: ", paste(allowed, collapse = " | "), call. = FALSE)
  invisible(TRUE)
}

#' Read `metadata/distribution.csv`, the curated endpoints per dataset
#'
#' One row per external endpoint a dataset can be got or seen through that the
#' release cannot measure itself — a CoastWatch mirror, the EDI or NCEI record
#' the ingest read from, the OBIS dataset and its IPT resource, a legacy ERDDAP
#' id with its sunset — with `kind`, `portal`, `id`, `url`, `title`, `status`
#' (`current | superseded | retired | external | planned`), `superseded_by` (a
#' URL or a `dataset_key`), `observed_utc` (when the status was last confirmed;
#' [observe_distributions()] will refresh it) and `notes`. Nothing is ever
#' deleted from it: a dead endpoint becomes `retired` with the date, so a page
#' can say "was at X until …". Every vocabulary column is validated; an unknown
#' value errors.
#'
#' @param path path to `metadata/distribution.csv`
#' @return A [tibble][tibble::tibble], all columns character.
#' @export
#' @concept catalog
read_distribution_registry <- function(path) {
  d <- .read_registry_csv(path, DISTRIBUTION_COLS, "distribution")
  .check_vocab(d, "kind", setdiff(distribution_kinds(), c("page", "notebook", "bundle")), path)
  .check_vocab(d, "portal", distribution_portals(), path)
  .check_vocab(d, "status", distribution_statuses(), path)
  bad <- d[["url"]][!is.na(d[["url"]]) & !grepl("^https?://", d[["url"]])]
  if (length(bad))
    stop("distribution.csv url(s) that are not absolute URLs: ", paste(bad, collapse = ", "), call. = FALSE)
  d
}

#' Read `metadata/portal.csv`, the portal capability registry
#'
#' The table `docs/portals.qmd` used to hand-maintain (`data/portal_comparison.csv`),
#' now a registry with the two columns the catalog needs: `harvests_from_us`
#' (what the portal reads from calcofi.io — `erddap-waf`, `sitemap-jsonld`,
#' `data.json`, `ipt`, `none`) and `observe_method` (how
#' [observe_distributions()] asks it what it holds now — `edi-pasta`, `doi`,
#' `obis-api`, `ncbi-esummary`, `zenodo-api`, `erddap-das`, `caloos`, `http`).
#'
#' @param path path to `metadata/portal.csv`
#' @return A [tibble][tibble::tibble], all columns character.
#' @export
#' @concept catalog
read_portal_registry <- function(path) {
  d <- .read_registry_csv(path, PORTAL_COLS, "portal")
  dup <- unique(d[["portal"]][duplicated(d[["portal"]])])
  if (length(dup)) stop("duplicate portal id(s) in ", path, ": ", paste(dup, collapse = ", "), call. = FALSE)
  d
}

#' Read `metadata/dataset_status.csv`, the pipeline-stage tracker
#'
#' One row per (provider, dataset) with the stage, priority, GitHub issue,
#' blockers and the `publish_*` registration columns (`publish_obis`,
#' `publish_erddap`, `publish_edi`, `publish_ncei`, `publish_caloos`), whose
#' cells read `done`, `n/a`, `planned` or `#38;#39 planned` — see
#' [parse_registration()].
#'
#' @param path path to `metadata/dataset_status.csv`
#' @return A [tibble][tibble::tibble] with `dataset_key` added, all columns character.
#' @export
#' @concept catalog
read_dataset_status <- function(path) {
  d <- .read_registry_csv(path, c("provider", "dataset", "gh_issue", "priority", "stage", "blockers",
                                  "updated", DATASET_STATUS_PUBLISH_COLS), "dataset_status")
  d[["dataset_key"]] <- paste0(d[["provider"]], "_", d[["dataset"]])
  d
}

#' Parse one `publish_*` cell of `dataset_status.csv`
#'
#' `done` → `published`; `n/a` (or empty) → `n/a`; anything naming `planned`
#' → `planned`; the `#NN` tokens become workflows issue URLs.
#'
#' @param x one cell
#' @return `list(status, issues)` — `issues` a character vector of URLs.
#' @export
#' @concept catalog
parse_registration <- function(x) {
  x <- .s(x)
  issues <- regmatches(x, gregexpr("#[0-9]+", x))[[1]]
  issues <- if (length(issues)) paste0(CC_WORKFLOWS_ISSUES, sub("#", "", issues, fixed = TRUE)) else character()
  status <- if (grepl("^done", x, ignore.case = TRUE) || grepl("published", x, ignore.case = TRUE)) "published" else
    if (grepl("planned", x, ignore.case = TRUE) || length(issues)) "planned" else "n/a"
  list(status = status, issues = issues)
}

#' Read one descriptive sidecar, `metadata/{provider}/{dataset}/dataset_meta.yml`
#'
#' The provider-editable half of a dataset's metadata (plan § D-9): abstract,
#' methods, creators, contact, keywords, licence, citation, DOI, links — and,
#' for a **holding** (a dataset with no release yet, § D-11), the structural
#' keys too plus `status: planned | external | archived`, `priority`, `owner`,
#' `next_step`, `gh_issue`, `module`. `visibility` defaults to `public`.
#' Validates the vocabularies; a licence outside `license.csv` is refused here
#' when the registry is given.
#'
#' @param path the YAML file
#' @param licenses optional character vector of active licence ids
#' @return A named list; `NULL` when the file does not exist.
#' @export
#' @concept catalog
read_dataset_sidecar <- function(path, licenses = NULL) {
  if (!file.exists(path)) return(NULL)
  y <- yaml::read_yaml(path) %||% list()
  if (!is.list(y)) stop("dataset sidecar is not a mapping: ", path, call. = FALSE)
  vis <- .s(y[["visibility"]])
  if (!nzchar(vis)) y[["visibility"]] <- "public"
  else if (!vis %in% visibility_values())
    stop("unknown visibility `", vis, "` in ", path, "; allowed: ",
         paste(visibility_values(), collapse = " | "), call. = FALSE)
  st <- .s(y[["status"]])
  if (nzchar(st) && !st %in% c(holding_statuses(), "published", "ingested"))
    stop("unknown status `", st, "` in ", path, "; a holding is one of: ",
         paste(holding_statuses(), collapse = " | "), call. = FALSE)
  lic <- .s(y[["license"]])
  if (!is.null(licenses) && nzchar(lic) && !lic %in% licenses)
    stop("license `", lic, "` in ", path, " is not an active id in metadata/license.csv", call. = FALSE)
  y
}

#' Read every descriptive sidecar under a `metadata/` root
#'
#' @param metadata_dir the `workflows/metadata` directory
#' @param licenses passed to [read_dataset_sidecar()]
#' @return A named list keyed by `dataset_key` (`{provider}_{dataset}` from the
#'   directory path); each element carries `provider`, `dataset` and `path`.
#' @export
#' @concept catalog
read_dataset_sidecars <- function(metadata_dir, licenses = NULL) {
  paths <- sort(Sys.glob(file.path(metadata_dir, "*", "*", "dataset_meta.yml")))
  out <- list()
  for (p in paths) {
    y <- read_dataset_sidecar(p, licenses)
    dataset  <- basename(dirname(p)); provider <- basename(dirname(dirname(p)))
    y[["provider"]] <- y[["provider"]] %||% provider
    y[["dataset"]]  <- y[["dataset"]]  %||% dataset
    if (!identical(y[["provider"]], provider) || !identical(y[["dataset"]], dataset))
      stop("sidecar ", p, " declares provider/dataset ", y[["provider"]], "/", y[["dataset"]],
           " but sits under ", provider, "/", dataset, call. = FALSE)
    y[["path"]] <- p
    out[[paste0(provider, "_", dataset)]] <- y
  }
  out
}

#' Read the display keys each ingest notebook declares
#'
#' The three structural display keys of schema 1.2 (`dataset_name_plain`,
#' `collection_method`, `browse_group`) are authored in an ingest notebook's
#' `calcofi.dataset_meta`. They never enter the release `dataset` table, so the
#' record builder reads them from the notebooks' YAML directly.
#'
#' @param workflow_dir the directory holding `ingest_*.qmd`
#' @param pattern which notebooks
#' @return A named list keyed by `dataset_key`; each element a list of the three
#'   keys (absent ones `NULL`). Empty when the directory holds no notebook.
#' @export
#' @concept catalog
read_notebook_display <- function(workflow_dir, pattern = "^ingest_.*\\.qmd$") {
  qmds <- sort(list.files(workflow_dir, pattern = pattern, full.names = TRUE))
  out <- list()
  for (qmd in qmds) {
    cc <- tryCatch(.read_yaml_front_matter(qmd)$calcofi, error = function(e) NULL)
    if (is.null(cc) || is.null(cc$provider) || is.null(cc$dataset)) next
    m <- cc$dataset_meta %||% list()
    out[[paste0(cc$provider, "_", cc$dataset)]] <-
      m[intersect(names(m), c("dataset_name_plain", "collection_method", "browse_group"))]
  }
  out
}

#' Read every registry the dataset catalog joins
#'
#' One call for `category.csv`, `provider.csv`, `license.csv`,
#' `dataset_status.csv`, `distribution.csv`, `portal.csv`, the descriptive
#' sidecars and a reader for each dataset's `questions.csv` — validated as they
#' are read, so an unregistered value fails here rather than in a page.
#'
#' @param metadata_dir the `workflows/metadata` directory
#' @return A list: `category`, `provider`, `license`, `dataset_status`,
#'   `distribution`, `portal` (tibbles), `sidecars` (named list),
#'   `questions(dataset_key)` (a function returning the open/proposed rows on
#'   `related_table = dataset`, or NULL) and `metadata_dir`.
#' @export
#' @concept catalog
read_catalog_registries <- function(metadata_dir) {
  stopifnot(dir.exists(metadata_dir))
  f <- function(x) file.path(metadata_dir, x)
  category <- .read_registry_csv(f("category.csv"), c("category", "order", "realm", "icon", "description"), "category")
  provider <- .read_registry_csv(f("provider.csv"), c("provider", "provider_short", "provider_name", "url", "status"), "provider")
  license  <- read_license_registry(f("license.csv"))
  active   <- license$license[license$status == "active"]
  sidecars <- read_dataset_sidecars(metadata_dir, licenses = active)
  # a holding's category and provider must be registered
  for (k in names(sidecars)) {
    y <- sidecars[[k]]
    if (!.s(y[["status"]]) %in% holding_statuses()) next
    if (!.s(y[["category"]]) %in% category$category)
      stop("holding ", k, " declares category `", .s(y[["category"]]), "` not in metadata/category.csv", call. = FALSE)
    if (!.s(y[["provider"]]) %in% provider$provider)
      stop("holding ", k, " declares provider `", .s(y[["provider"]]), "` not in metadata/provider.csv", call. = FALSE)
  }
  dist <- if (file.exists(f("distribution.csv"))) read_distribution_registry(f("distribution.csv")) else
    tibble::as_tibble(stats::setNames(replicate(length(DISTRIBUTION_COLS), character(), simplify = FALSE), DISTRIBUTION_COLS))
  portal <- if (file.exists(f("portal.csv"))) read_portal_registry(f("portal.csv")) else NULL
  # the measurement vocabulary: units and the NERC P01 concept URI a variable publishes as
  measurement_type <- if (file.exists(f("measurement_type.csv"))) read_measurement_type(f("measurement_type.csv")) else NULL
  bad_portal <- setdiff(unique(dist$portal), c(distribution_portals()))
  if (length(bad_portal)) stop("distribution.csv portal(s) not allowed: ", paste(bad_portal, collapse = ", "), call. = FALSE)
  questions <- function(dataset_key) {
    pd <- regmatches(dataset_key, regexec("^([^_]+)_(.+)$", dataset_key))[[1]]
    if (length(pd) != 3) return(NULL)
    .dataset_questions(file.path(metadata_dir, pd[2], pd[3], "questions.csv"))
  }
  questions_open <- function(dataset_key) {
    pd <- regmatches(dataset_key, regexec("^([^_]+)_(.+)$", dataset_key))[[1]]
    p <- file.path(metadata_dir, pd[2], pd[3], "questions.csv")
    if (length(pd) != 3 || !file.exists(p)) return(NA_integer_)
    q <- read_questions(p)
    sum(q[["status"]] %in% c("open", "proposed"))
  }
  # display registries (schema 1.2), each optional: without one the record's block is null
  opt <- function(file, cols, what) if (file.exists(f(file))) .read_registry_csv(f(file), cols, what) else NULL
  collection_method <- opt("collection_method.csv", c("collection_method", "label"), "collection_method")
  browse_group <- opt("browse_group.csv", c("browse_group", "name", "realm", "order", "line", "description"), "browse_group")
  browse_realm <- opt("browse_realm.csv", c("realm", "title", "sub", "order"), "realm")
  notebooks <- read_notebook_display(dirname(normalizePath(metadata_dir)))
  for (k in names(notebooks)) {
    nb <- notebooks[[k]]
    if (.has_value(nb[["collection_method"]]) && !is.null(collection_method) &&
        !.s(nb[["collection_method"]]) %in% collection_method$collection_method)
      stop(k, " declares collection_method `", .s(nb[["collection_method"]]),
           "` not in metadata/collection_method.csv", call. = FALSE)
    if (.has_value(nb[["browse_group"]]) && !is.null(browse_group) &&
        !.s(nb[["browse_group"]]) %in% browse_group$browse_group)
      stop(k, " declares browse_group `", .s(nb[["browse_group"]]),
           "` not in metadata/browse_group.csv", call. = FALSE)
  }
  for (k in names(sidecars)) {
    cs <- .s(sidecars[[k]][["collection_status"]])
    if (nzchar(cs) && !cs %in% collection_statuses())
      stop(k, " declares collection_status `", cs, "`; allowed: ",
           paste(collection_statuses(), collapse = " | "), call. = FALSE)
  }
  column_notes <- function(dataset_key) {
    pd <- regmatches(dataset_key, regexec("^([^_]+)_(.+)$", dataset_key))[[1]]
    if (length(pd) != 3) return(NULL)
    p <- file.path(metadata_dir, pd[2], pd[3], "column_notes.csv")
    if (!file.exists(p)) return(NULL)
    .read_registry_csv(p, c("column", "note"), "column")
  }
  list(category = category, provider = provider, license = license,
       collection_method = collection_method, browse_group = browse_group, browse_realm = browse_realm,
       notebooks = notebooks, column_notes = column_notes,
       dataset_status = read_dataset_status(f("dataset_status.csv")),
       distribution = dist, portal = portal, measurement_type = measurement_type, sidecars = sidecars,
       questions = questions, questions_open = questions_open, metadata_dir = metadata_dir)
}

# classification -----------------------------------------------------------------------

#' Which portal family a URL belongs to
#'
#' Host-based: `edi` (edirepository.org, pasta.lternet.edu), `ncei`,
#' `erddap-noaa` (coastwatch / oceanview / upwell `pfeg.noaa.gov` ERDDAPs),
#' `erddap` (erddap.calcofi.io — the one id CalCOFI's own ERDDAP has anywhere in the
#' record since 4.6.0; `erddap-calcofi` was the registry's old name for it),
#' `datazoo` and the other oceaninformatics.ucsd.edu portals
#' (ZooDB, ZooScan), `ucsd-library`, `obis`, `ipt`, `caloos`, `zenodo`, `ncbi`,
#' `calcofi.org`, `gcs` (storage.googleapis.com / storage.calcofi.io), else
#' `other`. `NA` for an empty input.
#'
#' @param url character vector
#' @return character vector of the same length, values from [distribution_portals()].
#' @export
#' @concept catalog
classify_portal <- function(url) {
  vapply(as.character(url), function(u) {
    if (is.na(u) || !nzchar(trimws(u))) return(NA_character_)
    host <- tolower(sub("^https?://([^/]+).*$", "\\1", u))
    if (grepl("edirepository\\.org$|lternet\\.edu$", host)) return("edi")
    if (grepl("ncei\\.noaa\\.gov$|nodc\\.noaa\\.gov$", host)) return("ncei")
    if (grepl("pfeg\\.noaa\\.gov$|coastwatch\\.noaa\\.gov$", host)) return("erddap-noaa")
    if (grepl("^erddap\\.calcofi\\.io$", host)) return("erddap")
    if (grepl("oceaninformatics\\.ucsd\\.edu$", host)) return("datazoo")
    if (grepl("library\\.ucsd\\.edu$", host)) return("ucsd-library")
    if (grepl("^(api\\.|www\\.)?obis\\.org$", host)) return("obis")
    if (grepl("^ipt", host)) return("ipt")
    if (grepl("caloos\\.org$", host)) return("caloos")
    if (grepl("zenodo\\.org$", host)) return("zenodo")
    if (grepl("ncbi\\.nlm\\.nih\\.gov$", host)) return("ncbi")
    if (grepl("^(www\\.)?calcofi\\.org$", host)) return("calcofi.org")
    if (grepl("^storage\\.googleapis\\.com$|^storage\\.calcofi\\.io$", host)) return("gcs")
    "other"
  }, character(1), USE.NAMES = FALSE)
}

# ERDDAP id -> grain, from the suffix the generic publisher uses
# .erddap_grain() says WHICH grain; erddap_grain_description() (R/catalog_ids.R) says what that
# grain means, so a reader who has never met the word "grain" is not left to guess (§ D-9).
.erddap_grain <- function(id, key) {
  suffix <- if (startsWith(id, key)) substring(id, nchar(key) + 1) else id
  grains <- c("_sample" = "sampling events", "_attribute" = "length/stage frequency",
              "_full" = "full resolution (pre-thinning)")
  if (!nzchar(suffix)) return("observations")
  if (suffix %in% names(grains)) return(unname(grains[suffix]))
  sub("^_", "", suffix)
}

# measured inputs ----------------------------------------------------------------------

#' What ERDDAP serves now: `allDatasets` as a table
#'
#' @param base the ERDDAP base URL (`…/erddap`)
#' @param fetch the HTTP function (see [check_dataset_citation()]); the tests
#'   inject one that serves a saved CSV
#' @return A [tibble][tibble::tibble] `datasetID`, `title` — the `allDatasets`
#'   row itself dropped — or NULL when the server did not answer.
#' @export
#' @concept catalog
fetch_erddap_datasets <- function(base = CC_ERDDAP_BASE, fetch = NULL) {
  if (is.null(fetch)) fetch <- function(url, ...) .http_get(url, ...)
  r <- fetch(paste0(base, "/tabledap/allDatasets.csv?datasetID,title"))
  if (!.ok200(r) || !nzchar(r[["content"]])) return(NULL)
  parse_erddap_all_datasets(r[["content"]])
}

#' @rdname fetch_erddap_datasets
#' @param x the CSV text of `allDatasets.csv?datasetID,title`
#' @export
parse_erddap_all_datasets <- function(x) {
  d <- utils::read.csv(text = x, stringsAsFactors = FALSE, colClasses = "character", na.strings = character())
  d <- d[!is.na(d[["datasetID"]]) & nzchar(d[["datasetID"]]) & d[["datasetID"]] != "allDatasets", , drop = FALSE]
  # ERDDAP's CSV writes non-ASCII as `\uXXXX` (an em dash arrives as the six characters
  # `\u2014`); decode it here so a title never reaches a page escaped (WS-P1, 2026-09-05)
  tibble::tibble(datasetID = d[["datasetID"]], title = unescape_unicode(d[["title"]]))
}

#' Decode `\\uXXXX` escapes in a character vector (what ERDDAP's CSV emits for non-ASCII)
#' @param x character
#' @return character of the same length, UTF-8
#' @export
#' @concept catalog
unescape_unicode <- function(x) {
  x <- as.character(x)
  na <- is.na(x); x[na] <- ""
  m <- gregexpr("\\\\u[0-9a-fA-F]{4}", x)
  regmatches(x, m) <- lapply(regmatches(x, m), function(v)
    vapply(v, function(e) intToUtf8(strtoi(substr(e, 3, 6), 16L)), "", USE.NAMES = FALSE))
  x <- enc2utf8(x); x[na] <- NA_character_
  x
}

#' The netCDF `manifests.json` of every dataset published by `publish_to-netcdf.qmd`
#'
#' @param keys dataset keys (and any `{key}_full` variants) to look up
#' @param base the HTTPS root of `netcdf/`
#' @param fetch the HTTP function
#' @return A named list, one parsed `manifests.json` per key that answered.
#' @export
#' @concept catalog
fetch_netcdf_manifests <- function(keys, base = CC_NETCDF_HTTPS, fetch = NULL) {
  if (is.null(fetch)) fetch <- function(url, ...) .http_get(url, ...)
  out <- list()
  for (k in keys) {
    r <- fetch(sprintf("%s/%s/manifests.json", base, k))
    if (!.ok200(r) || !nzchar(r[["content"]])) next
    j <- tryCatch(jsonlite::fromJSON(r[["content"]], simplifyVector = FALSE), error = function(e) NULL)
    if (!is.null(j)) out[[k]] <- j
  }
  out
}

#' The first release each dataset appeared in
#'
#' Walks `versions.json` oldest → newest and reads each version's
#' `metadata.json` (retired versions keep their sidecars), recording the first
#' version whose `datasets` block names the key. ~30 small fetches at release
#' time; the tests inject a `fetch` over fixtures.
#'
#' @param versions the parsed `versions.json` (the list under `versions`, or the
#'   whole object)
#' @param base the HTTPS releases prefix
#' @param fetch the HTTP function
#' @param known a named character vector from a previous `datasets.json`
#'   (`dataset_key -> since_version`); those keys are not re-derived
#' @return A named character vector `dataset_key -> version`.
#' @export
#' @concept catalog
dataset_since_versions <- function(versions, base = CC_RELEASES_HTTPS, fetch = NULL, known = NULL) {
  if (is.null(fetch)) fetch <- function(url, ...) .http_get(url, ...)
  if (!is.null(versions$versions)) versions <- versions$versions
  vs <- vapply(.rows(versions), function(v) .s(v[["version"]]), "")
  vs <- sort(vs[nzchar(vs)])
  out <- if (is.null(known)) character() else known[!is.na(known)]
  for (v in vs) {
    r <- fetch(sprintf("%s/%s/metadata.json", base, v))
    if (!.ok200(r) || !nzchar(r[["content"]])) next
    j <- tryCatch(jsonlite::fromJSON(r[["content"]], simplifyVector = FALSE), error = function(e) NULL)
    keys <- names(.keyed_datasets(j[["datasets"]]))
    new <- setdiff(keys, names(out))
    if (length(new)) out[new] <- v
  }
  out
}

# the distributions of one dataset ------------------------------------------------------

.dist_row <- function(kind, url, ...) {
  x <- list(kind = kind, url = url, ...)
  # drop NULLs so a row carries only the fields it has (the schema allows any)
  x[!vapply(x, is.null, logical(1))]
}

#' Every endpoint of one dataset, measured and curated
#'
#' The `distributions[]` of a record (plan § D-1): the parquet objects that
#' belong to the dataset (its `dataset_key=` partitions and the whole tables
#' attributed to it), the CF netCDF from its `manifests.json`, the ERDDAP ids
#' that exist on erddap.calcofi.io now (by `dataset_key` prefix, with the ISO
#' 19115 record of the primary id), the ingest notebook, the calcofi.org page,
#' the source portal (`link_data_source`, classified by host) and the curated
#' rows of `metadata/distribution.csv` for the key — a legacy ERDDAP id is one
#' of those, listed with `legacy: true` and whether it is still `live`.
#'
#' @param key the `dataset_key`
#' @param ds the dataset's `metadata.json` block
#' @param objects the dataset's `objects[]` (from the builder)
#' @param erddap the table from [fetch_erddap_datasets()], or NULL
#' @param netcdf the list from [fetch_netcdf_manifests()], or NULL
#' @param curated the `distribution.csv` rows for this key (tibble, may be empty)
#' @param version the release version (selects the netCDF entry)
#' @param workflow_url the ingest notebook URL
#' @param stac_base the STAC root the release writes (`https://…/calcofi-db/stac`);
#'   NULL (a holding, or a run with no STAC) adds no row
#' @param bundles the parsed bundle manifest from [fetch_bundle_manifest()], or NULL: one
#'   `kind = "bundle"` row per format written for the dataset — the entry built from
#'   `version`, else the newest built (`publish_to-zip.qmd` runs after the release, so at
#'   release time it is the previous release's, which still holds the same rows unless the
#'   dataset changed). The CSV row carries `skipped`, the formats not offered and why.
#' @return A list of rows, each a named list (`kind`, `url`, …).
#' @export
#' @concept catalog
dataset_distributions <- function(key, ds, objects, erddap = NULL, netcdf = NULL, curated = NULL,
                                  version = NULL, workflow_url = NULL, stac_base = NULL,
                                  bundles = NULL) {
  rows <- list()
  add <- function(r) rows[[length(rows) + 1]] <<- r
  # the STAC collection (4.6.0): one per public dataset at the release's STAC root, an item per
  # release — the machine address; a browser (calcofi.io/stac/) opens it by the same path
  if (nzchar(.s(stac_base)))
    add(.dist_row("service", sprintf("%s/collections/%s/collection.json", sub("/+$", "", stac_base), key),
                  format = "stac", id = key, title = "STAC collection", status = "current"))
  # parquet objects ----
  for (o in objects)
    add(.dist_row("download", o[["url"]], format = "parquet", table = o[["table"]], scope = o[["scope"]],
                  shared = o[["shared"]], title = o[["title"]],
                  table_description = o[["table_description"]],
                  bytes = o[["bytes"]], sha256 = o[["sha256"]],
                  since = o[["since"]], status = "current"))
  # CF netCDF: the entry for this release, else the newest ----
  for (nm in names(netcdf)) {
    if (!(nm == key || startsWith(nm, paste0(key, "_")))) next
    rel <- .rows(netcdf[[nm]]$releases)
    if (!length(rel)) next
    pick <- Filter(function(e) identical(.s(e[["db_release"]]), .s(version)), rel)
    if (!length(pick)) {
      # no netCDF for this release yet (publish_to-netcdf runs after the release): the newest
      # published one, by version string — which.max() is numeric-only and gave integer(0) here
      # (staging v2026.09.05, 2026-09-05)
      vv <- vapply(rel, function(e) .s(e[["version"]]), "")
      pick <- rel[order(vv, decreasing = TRUE)][1]
    }
    e <- pick[[1]]
    if (!nzchar(.s(e[["canonical_url"]]))) next
    add(.dist_row("download", e[["canonical_url"]], format = "netcdf", id = nm,
                  title = if (nm == key) "CF netCDF" else sprintf("CF netCDF (%s)", sub(paste0("^", key, "_"), "", nm)),
                  bytes = .num_or_null(e[["bytes"]]), sha256 = .chr_or_null(e[["sha256"]]),
                  cf_scope = .chr_or_null(e[["cf_scope"]]), release = .chr_or_null(e[["db_release"]]),
                  generated_utc = .chr_or_null(e[["generated_utc"]]), status = "current"))
  }
  # download bundles: zips by format, the entry for this release, else the newest ----
  be <- if (!is.null(bundles)) .bundle_entry_for(bundles, key, version) else NULL
  if (!is.null(be)) {
    bs <- .rows(be[["bundles"]])
    skipped <- Filter(function(b) !isTRUE(b[["written"]]), bs)
    skipped <- lapply(skipped, function(b) list(format = .s(b[["format"]]), reason = .chr_or_null(b[["reason"]])))
    titles <- c(csv = "CSV tables (zip)", xlsx = "Excel workbook (zip)", parquet = "Parquet tables (zip)")
    for (b in Filter(function(b) isTRUE(b[["written"]]) && nzchar(.s(b[["url"]])), bs)) {
      f <- .s(b[["format"]])
      r <- .dist_row("bundle", b[["url"]], format = f, id = sub("\\.zip$", "", .s(b[["file"]])),
                     title = if (f %in% names(titles)) titles[[f]] else sprintf("%s (zip)", f),
                     media_type = .chr_or_null(b[["media_type"]]) %||% "application/zip",
                     # a zip written by calcofi4db >= 4.46.0 is a Frictionless Data Package; an
                     # older manifest entry says nothing, and nothing is claimed for it
                     conforms_to = .chr_or_null(b[["conforms_to"]]),
                     bytes = .num_or_null(b[["bytes"]]), sha256 = .chr_or_null(b[["sha256"]]),
                     release = .chr_or_null(be[["version"]]),
                     excel_openable = isTRUE(b[["excel_openable"]]),
                     rows = b[["rows"]], note = .chr_or_null(b[["note"]]), status = "current")
      if (f == "csv" && length(skipped)) r$skipped <- skipped
      add(r)
    }
  }
  # ERDDAP: the ids that exist now, by prefix ----
  erddap_ids <- character()
  if (!is.null(erddap) && nrow(erddap)) {
    ids <- erddap[["datasetID"]]
    # the generic publisher's ids only: {key}, {key}_sample, {key}_attribute, {key}_full — a legacy id
    # that happens to share the prefix (calcofi_dic_old, calcofi_phytoplankton_old) is registry-declared
    hit <- ids == key | ids %in% paste0(key, c("_sample", "_attribute", "_full"))
    for (i in which(hit)) {
      id <- ids[i]
      grain <- .erddap_grain(id, key)
      add(.dist_row("service", sprintf("%s/tabledap/%s.html", CC_ERDDAP_BASE, id), format = "erddap",
                    id = id, title = .chr_or_null(erddap$title[i]), grain = grain,
                    grain_description = .chr_or_null(erddap_grain_description(grain)),
                    info_url = sprintf("%s/info/%s/index.html", CC_ERDDAP_BASE, id), status = "current"))
      erddap_ids <- c(erddap_ids, id)
    }
    if (length(erddap_ids)) {
      primary <- if (key %in% erddap_ids) key else erddap_ids[1]
      add(.dist_row("service", sprintf("%s/metadata/iso19115/xml/%s_iso19115.xml", CC_ERDDAP_BASE, primary),
                    format = "iso19115", id = primary, title = "ISO 19115-3 metadata (ERDDAP)", status = "current"))
    }
  }
  # the notebook, the calcofi.org page, the source ----
  if (nzchar(.s(workflow_url)))
    add(.dist_row("notebook", workflow_url, format = "html", title = "ingest notebook", status = "current"))
  if (nzchar(.s(ds[["link_calcofi_org"]])))
    add(.dist_row("page", ds[["link_calcofi_org"]], portal = "calcofi.org", title = "calcofi.org data page", status = "external"))
  if (nzchar(.s(ds[["link_data_source"]])))
    add(.dist_row("source", ds[["link_data_source"]], portal = classify_portal(ds[["link_data_source"]]),
                  title = "source", status = "external"))
  # curated rows ----
  have_urls <- vapply(rows, function(r) .s(r[["url"]]), "")
  if (!is.null(curated) && nrow(curated)) {
    for (i in seq_len(nrow(curated))) {
      cr <- curated[i, ]
      u  <- .s(cr[["url"]])
      if (nzchar(u) && u %in% have_urls) next
      legacy <- identical(.s(cr[["portal"]]), "erddap")
      # a curated row with no `id` gets one from its own URL — the same rule the site's
      # _plugins/derive_id.rb used as a fallback, so the two cannot disagree (§ D-9)
      cid <- .chr_or_null(cr[["id"]]) %||% .chr_or_null(.na_null(derive_registration_id(u)))
      r <- .dist_row(cr[["kind"]], .chr_or_null(cr[["url"]]), portal = .chr_or_null(cr[["portal"]]), id = cid,
                     title = .chr_or_null(cr[["title"]]), status = .chr_or_null(cr[["status"]]) %||% "external",
                     superseded_by = .chr_or_null(cr[["superseded_by"]]),
                     observed_utc = .chr_or_null(cr[["observed_utc"]]), notes = .chr_or_null(cr[["notes"]]))
      if (legacy) {
        r[["legacy"]] <- TRUE
        if (!is.null(erddap)) r[["live"]] <- .s(cr[["id"]]) %in% erddap$datasetID
      }
      add(r)
    }
  }
  rows
}

# the record ----------------------------------------------------------------------------

.provider_block <- function(key, provider) {
  i <- match(key, provider$provider)
  if (is.na(i)) return(list(key = key, short = NULL, name = NULL, url = NULL, registered = FALSE))
  list(key = key, short = .chr_or_null(provider$provider_short[i]), name = .chr_or_null(provider$provider_name[i]),
       url = .chr_or_null(provider$url[i]), registered = TRUE)
}
.category_block <- function(name, category) {
  i <- match(name, category$category)
  if (is.na(i)) return(list(name = .chr_or_null(name), realm = NULL, icon = NULL, order = NULL,
                            description = NULL, registered = FALSE))
  # `description` (schema 1.1): the one line a category tile shows under its name. It was already
  # in category.csv and simply not carried; a category's description is a fact, so the site never
  # typed one and drew nothing until this shipped (UI plan § D-9).
  list(name = name, realm = .chr_or_null(category$realm[i]), icon = .chr_or_null(category$icon[i]),
       order = .int_or_null(category$order[i]),
       description = .chr_or_null(category$description[i]), registered = TRUE)
}

# coverage.json rolled up for one dataset
.coverage_block <- function(key, ds, cov, home_category, realm_hint = NULL, meta = NULL, registries = NULL,
                            max_taxa = 50L) {
  cds  <- Filter(function(d) identical(.s(d[["dataset_key"]]), key), .rows(cov[["datasets"]]))
  cd   <- if (length(cds)) cds[[1]] else list()
  yrs  <- Filter(function(y) identical(.s(y[["dataset_key"]]), key), .rows(cov[["years"]]))
  years <- if (length(yrs)) data.frame(
    year = vapply(yrs, function(y) as.integer(y[["year"]]), 1L),
    n_obs = vapply(yrs, function(y) as.numeric(y[["n_obs"]]), 1),
    n_roots = vapply(yrs, function(y) as.numeric(y[["n_roots"]]), 1)) else
      data.frame(year = integer(), n_obs = numeric(), n_roots = numeric())
  n_stations <- sum(vapply(.rows(cov[["stations"]]), function(s)
    any(vapply(.rows(s[["datasets"]]), function(d) identical(.s(d[["dataset_key"]]), key), logical(1))), logical(1)))
  vars <- Filter(function(v) identical(.s(v[["dataset_key"]]), key), .rows(cov[["variables"]]))
  var_names <- vapply(vars, function(v) .s(v[["measurement_type"]]), "")
  dmin <- suppressWarnings(min(vapply(vars, function(v) .num_or_null(v[["depth_min_m"]]) %||% NA_real_, 1), na.rm = TRUE))
  dmax <- suppressWarnings(max(vapply(vars, function(v) .num_or_null(v[["depth_max_m"]]) %||% NA_real_, 1), na.rm = TRUE))
  realm <- .chr_or_null(cd[["realm"]]) %||% realm_hint
  # contributions: a variable homed in another category — env realm only (a shared
  # count type like `abundance` never makes a bio dataset a contributor; plan § D-3)
  contributes <- list()
  if (identical(realm, "env")) {
    vc <- vapply(vars, function(v) .s(v[["category"]]), "")
    other <- nzchar(vc) & vc != .s(home_category)
    if (any(other)) {
      by <- split(var_names[other], vc[other])
      contributes <- lapply(names(by), function(cn) list(category = cn, variables = .arr(sort(by[[cn]]))))
    }
  }
  taxa <- Filter(function(t) any(vapply(.rows(t[["datasets"]]), function(d) identical(.s(d[["dataset_key"]]), key), logical(1))),
                 .rows(cov[["taxa"]]))
  # the taxa a page and its search index can NAME: the top `max_taxa` by this dataset's own n_obs
  # (n_taxa still counts them all) — WS-P1 asked for names, the record carried only the count
  tx_n <- vapply(taxa, function(t) {
    d <- Filter(function(d) identical(.s(d[["dataset_key"]]), key), .rows(t[["datasets"]]))
    if (length(d)) as.numeric(d[[1]][["n_obs"]] %||% 0) else 0 }, 1)
  ord <- order(-tx_n, vapply(taxa, function(t) .s(t[["taxon_key"]]), ""))
  ord <- utils::head(ord, max_taxa)
  taxa_out <- lapply(ord, function(i) list(
    taxon_key = .s(taxa[[i]][["taxon_key"]]),
    scientific_name = .chr_or_null(taxa[[i]][["scientific_name"]]),
    common_name = .chr_or_null(taxa[[i]][["common_name"]]),
    rank = .chr_or_null(taxa[[i]][["rank"]]),
    n_obs = tx_n[i]))
  # variables as objects: name, units (metadata.json measurement_types), the NERC P01 URI and the
  # category from the registry — what JSON-LD's variableMeasured needs (unitText, propertyID)
  mt_meta <- if (!is.null(meta)) meta[["measurement_types"]] %||% list() else list()
  mt_reg  <- if (!is.null(registries)) registries[["measurement_type"]] else NULL
  var_objs <- lapply(sort(var_names), function(nm) {
    ri <- if (!is.null(mt_reg)) match(nm, mt_reg[["measurement_type"]]) else NA
    vc <- Filter(function(v) identical(.s(v[["measurement_type"]]), nm), vars)
    list(name = nm,
         units = .chr_or_null(mt_meta[[nm]][["units"]]) %||% (if (!is.na(ri)) .chr_or_null(mt_reg[["units"]][ri]) else NULL),
         uri = if (!is.na(ri)) .chr_or_null(mt_reg[["nerc_p01"]][ri]) else NULL,
         category = if (length(vc)) .chr_or_null(vc[[1]][["category"]]) else NULL)
  })
  life_stages <- if (!is.null(cd[["life_stages"]])) .arr(unlist(cd[["life_stages"]])) else NULL
  bbox <- ds[["coverage_bbox"]]
  bbox <- if (is.null(bbox)) NULL else list(
    lat_min = .num_or_null(bbox$lat_min), lat_max = .num_or_null(bbox$lat_max),
    lon_min = .num_or_null(bbox$lon_min), lon_max = .num_or_null(bbox$lon_max))
  # months + bbox_robust (4.5.0): measured by build_coverage(), carried through here
  months <- if (!is.null(cd[["months"]])) as.integer(unlist(cd[["months"]])) else NULL
  if (!is.null(months) && length(months) != 12L) months <- NULL
  bbox_robust <- cd[["bbox_robust"]]
  bbox_robust <- if (is.null(bbox_robust) || !length(bbox_robust)) NULL else {
    b <- if (is.data.frame(bbox_robust)) as.list(bbox_robust[1, ]) else as.list(bbox_robust)
    list(lat_min = .num_or_null(b$lat_min), lat_max = .num_or_null(b$lat_max),
         lon_min = .num_or_null(b$lon_min), lon_max = .num_or_null(b$lon_max),
         n_positions = .num_or_null(b$n_positions))
  }
  list(
    realm       = realm,
    temporal    = .chr_or_null(ds[["coverage_temporal_observed"]]) %||% .chr_or_null(ds[["coverage_temporal"]]),
    year_min    = .int_or_null(cd[["year_min"]]), year_max = .int_or_null(cd[["year_max"]]),
    years       = years,
    spatial     = .chr_or_null(ds[["coverage_spatial_observed"]]) %||% .chr_or_null(ds[["coverage_spatial"]]),
    bbox        = bbox,
    bbox_robust = bbox_robust,
    months      = if (is.null(months)) NULL else I(months),
    n_obs       = .num_or_null(cd[["n_obs"]]), n_roots = .num_or_null(cd[["n_roots"]]),
    n_stations  = as.integer(n_stations),
    n_variables = length(vars), n_taxa = length(taxa),
    depth_min_m = if (is.finite(dmin)) dmin else NULL,
    depth_max_m = if (is.finite(dmax)) dmax else NULL,
    variables   = var_objs,
    taxa        = taxa_out,
    life_stages = life_stages,
    contributes_to = contributes)
}

# the objects[] of one dataset from catalog.json: its partitions + the whole tables
# attributed to it in metadata.json
.dataset_objects <- function(key, ds, meta, catalog) {
  objs <- .catalog_objects(catalog)
  tabs <- .rows(catalog[["tables"]])
  tab_of <- stats::setNames(tabs, vapply(tabs, function(t) .s(t[["name"]]), ""))
  meta_tables <- meta[["tables"]] %||% list()
  contrib <- meta[["contributions"]] %||% list()
  owned <- character()
  for (t in as.character(unlist(ds[["tables"]]))) {
    mt <- meta_tables[[t]]
    if (is.null(mt)) next
    if (identical(.s(mt[["provider"]]), .s(ds[["provider"]])) && identical(.s(mt[["dataset"]]), .s(ds[["dataset"]]))) owned <- c(owned, t)
  }
  out <- list()
  if (!nrow(objs)) return(out)
  # partitions filed under this dataset
  part <- objs[!is.na(objs$partition_value) & objs$partition_value == key, , drop = FALSE]
  part <- part[vapply(seq_len(nrow(part)), function(i) {
    o <- .rows(tab_of[[part$table[i]]]$objects)
    any(vapply(o, function(x) identical(.s(x[["partition_by"]]), "dataset_key") && identical(.s(x[["partition_value"]]), key), logical(1)))
  }, logical(1)), , drop = FALSE]
  # `table_description` (schema 1.1, § D-9): the one line metadata.json already carries about what
  # the table IS. A parquet row on a dataset page named a table and a size and nothing else, which
  # asked a reader to know the release schema by heart.
  # the first sentence: enough to say what the table is, in a row that is one line
  tdesc <- function(t) .first_sentence(meta_tables[[t]][["description_md"]])
  mk <- function(o, scope, shared) list(
    table = o[["table"]], scope = scope, shared = shared, path = o[["path"]],
    url = paste0(CC_STORAGE_HTTPS, "/", o[["path"]]),
    title = if (scope == "partition") sprintf("%s (this dataset's rows)", o[["table"]]) else sprintf("%s (whole table)", o[["table"]]),
    table_description = tdesc(o[["table"]]),
    bytes = if (is.na(o[["bytes"]])) NULL else o[["bytes"]], sha256 = if (is.na(o[["sha256"]])) NULL else o[["sha256"]],
    since = if (is.na(o[["since"]])) NULL else o[["since"]])
  for (i in seq_len(nrow(part))) out[[length(out) + 1]] <- mk(as.list(part[i, ]), "partition", FALSE)
  for (t in owned) {
    tb <- tab_of[[t]]
    if (is.null(tb) || isTRUE(tb[["partitioned"]])) next
    w <- objs[objs$table == t & is.na(objs$partition_value), , drop = FALSE]
    by <- .rows(contrib[[t]]$by_dataset)
    shared <- length(by) > 1
    for (i in seq_len(nrow(w))) out[[length(out) + 1]] <- mk(as.list(w[i, ]), "table", shared)
  }
  out
}

.registrations <- function(key, st, curated, erddap_published, release_doi, concept_doi) {
  # the curated row behind a registration, so its id and title travel with it
  cur_row <- function(portal, kinds = c("archive", "mirror", "service")) {
    if (is.null(curated) || !nrow(curated)) return(NULL)
    h <- curated[curated$portal == portal & curated$kind %in% kinds & curated$status %in% c("current", "external"), , drop = FALSE]
    if (!nrow(h)) NULL else h[1, , drop = FALSE]
  }
  cur_url <- function(portal, kinds = c("archive", "mirror", "service")) {
    h <- cur_row(portal, kinds)
    if (is.null(h)) NULL else h[["url"]][1]
  }
  # `id` and `title` (schema 1.1, § D-9): the identifier a portal knows this dataset by, and what
  # it calls it. Curated in distribution.csv where a row exists; otherwise read off the URL by the
  # rule the site used as a fallback (derive_registration_id) — which is why that rule now lives
  # here, with the same nine cases pinned on both sides.
  reg <- function(portal, col, url = NULL, note = NULL, force_status = NULL, row = NULL) {
    p <- parse_registration(if (is.null(st)) NA else st[[col]])
    status <- force_status %||% p[["status"]]
    r <- list(portal = portal, status = status, url = url,
              id = if (!is.null(row)) .chr_or_null(row[["id"]][1]) %||% .na_null(derive_registration_id(url))
                   else .na_null(derive_registration_id(url)),
              title = if (!is.null(row)) .chr_or_null(row[["title"]][1]) else NULL,
              issue = if (length(p[["issues"]])) p[["issues"]][1] else NULL,
              issues = .arr(p[["issues"]]), note = note)
    r[!vapply(r, is.null, logical(1))]
  }
  obis <- cur_row("obis"); edi <- cur_row("edi", "archive")
  ncei <- cur_row("ncei", "archive"); caloos <- cur_row("caloos", c("mirror", "service"))
  zen_url <- if (nzchar(.s(release_doi))) paste0("https://doi.org/", release_doi) else
    if (nzchar(.s(concept_doi))) paste0("https://doi.org/", concept_doi) else NULL
  list(
    reg("erddap", "publish_erddap",
        url = if (erddap_published) sprintf("%s/info/%s/index.html", CC_ERDDAP_BASE, key) else NULL,
        force_status = if (erddap_published) "published" else NULL),
    reg("obis", "publish_obis", url = if (is.null(obis)) NULL else obis[["url"]][1], row = obis,
        force_status = if (!is.null(obis)) "published" else NULL),
    reg("edi",  "publish_edi",  url = cur_url("edi", "archive"), row = edi),
    reg("ncei", "publish_ncei", url = cur_url("ncei", "archive"), row = ncei),
    reg("caloos", "publish_caloos", url = cur_url("caloos", c("mirror", "service")), row = caloos),
    list(portal = "zenodo",
         status = if (nzchar(.s(release_doi)) || nzchar(.s(concept_doi))) "published" else "planned",
         url = zen_url,
         id = .na_null(derive_registration_id(zen_url)),
         title = if (is.null(zen_url)) NULL else "CalCOFI Integrated Database (the release deposit)",
         note = "as part of the integrated database release") |> (\(r) r[!vapply(r, is.null, logical(1))])())
}

.status_block <- function(key, st, registries) {
  q <- registries$questions(key)
  qd <- if (is.null(q)) list() else lapply(seq_len(nrow(q)), function(i)
    list(label = q[["label"]][i], field = .chr_or_null(q[["related_field"]][i]), status = q[["status"]][i]))
  gh <- .s(if (is.null(st)) NA else st[["gh_issue"]])
  list(
    stage    = .chr_or_null(if (is.null(st)) NULL else st[["stage"]]),
    priority = .chr_or_null(if (is.null(st)) NULL else st[["priority"]]),
    gh_issue = if (grepl("^#[0-9]+$", gh)) paste0(CC_WORKFLOWS_ISSUES, sub("#", "", gh)) else .chr_or_null(gh),
    blockers = .chr_or_null(if (is.null(st)) NULL else st[["blockers"]]),
    # the dataset's archive-of-record policy in one sentence (dataset_status.csv
    # `publish_policy`, 4.6.3): which portal holds the citable copy and why the others are
    # planned or do not apply — what a dataset page states above its portal table
    publish_policy = .chr_or_null(if (is.null(st) || !"publish_policy" %in% names(st)) NULL else st[["publish_policy"]]),
    updated  = .chr_or_null(if (is.null(st)) NULL else st[["updated"]]),
    questions_open = { n <- registries$questions_open(key); if (is.na(n)) NULL else as.integer(n) },
    questions_dataset = qd)
}

.attribution_block <- function(ds, sc, license, source_accessed = NULL) {
  lic <- .chr_or_null(ds[["license"]]) %||% .chr_or_null(sc[["license"]])
  li  <- if (!is.null(lic)) match(lic, license$license) else NA
  creators <- lapply(.rows(sc[["creators"]]), function(cr) list(
    name = .chr_or_null(cr[["name"]]), organization = .chr_or_null(cr[["organization"]]),
    orcid = .chr_or_null(cr[["orcid"]]), email = .chr_or_null(cr[["email"]]), role = .chr_or_null(cr[["role"]])))
  list(
    citation_main   = .chr_or_null(ds[["citation_main"]]) %||% .chr_or_null(sc[["citation_main"]]),
    citation_others = .arr(ds[["citation_others"]] %||% sc[["citation_others"]]),
    doi             = .chr_or_null(ds[["doi"]]) %||% .chr_or_null(sc[["doi"]]),
    license         = lic,
    license_name    = if (!is.na(li)) .chr_or_null(license$name[li]) else NULL,
    license_url     = .chr_or_null(ds[["license_url"]]) %||% .chr_or_null(sc[["license_url"]]) %||%
                        (if (!is.na(li)) .chr_or_null(license$url[li]) else NULL),
    acknowledgement = .chr_or_null(ds[["acknowledgement"]]) %||% .chr_or_null(sc[["acknowledgement"]]),
    contact         = .chr_or_null(ds[["contact"]]) %||% .chr_or_null(sc[["contact"]]),
    pi_names        = .split_semi(ds[["pi_names"]] %||% sc[["pi_names"]]),
    creators        = creators,
    # the people beside the creators (schema 1.2): a data provider, a curator. They reached EML
    # only, so the site typed its own "data provider" for three datasets.
    associated_parties = lapply(.rows(sc[["associated_parties"]]), function(p) list(
      name = .chr_or_null(p[["name"]]), organization = .chr_or_null(p[["organization"]]),
      email = .chr_or_null(p[["email"]]), role = .chr_or_null(p[["role"]]))),
    funding         = .chr_or_null(sc[["funding"]]),
    source_accessed = .chr_or_null(source_accessed))
}

# display (schema 1.2): the words and pictures a person browsing needs, each from its one home.
# Every key is null when its home is silent; a consumer draws nothing for a null.
.display_block <- function(key, sc, registries) {
  nb <- (registries[["notebooks"]] %||% list())[[key]] %||% list()
  cm <- registries[["collection_method"]]
  mk <- .chr_or_null(nb[["collection_method"]])
  mi <- if (!is.null(mk) && !is.null(cm)) match(mk, cm$collection_method) else NA
  cn <- if (is.function(registries[["column_notes"]])) registries$column_notes(key) else NULL
  notes <- if (is.null(cn) || !nrow(cn)) NULL else
    stats::setNames(as.list(as.character(cn[["note"]])), as.character(cn[["column"]]))
  refs <- lapply(.rows(sc[["references"]]), function(r) list(
    label = .chr_or_null(r[["label"]]) %||% .chr_or_null(r[["url"]]), url = .chr_or_null(r[["url"]])))
  list(
    name_plain        = .chr_or_null(nb[["dataset_name_plain"]]),
    description_short = .chr_or_null(sc[["description_short"]]),
    description_lede  = .chr_or_null(sc[["description_lede"]]),
    notes_md          = .chr_or_null(sc[["notes_md"]]),
    collection        = .chr_or_null(sc[["collection"]]),
    analysis          = .chr_or_null(sc[["analysis"]]),
    analysis_org      = .chr_or_null(sc[["analysis_org"]]),
    collection_method = if (is.null(mk)) NULL else list(
      key = mk, label = if (!is.na(mi)) .chr_or_null(cm$label[mi]) else NULL),
    collection_status = .chr_or_null(sc[["collection_status"]]),
    browse_group      = .chr_or_null(nb[["browse_group"]]),
    # a sentence about where, for a dataset whose rows carry no station (region-pooled counts)
    spatial_note      = .chr_or_null(sc[["coverage_spatial"]]),
    references        = Filter(function(r) !is.null(r$url), refs),
    column_notes      = notes)
}

# browse (schema 1.2): the tiles of a datasets page, their order and words, from the registries
.browse_block <- function(registries) {
  g <- registries[["browse_group"]]; r <- registries[["browse_realm"]]
  if (is.null(g) || !nrow(g)) return(NULL)
  g <- g[order(as.integer(g[["order"]])), , drop = FALSE]
  list(
    realms = if (is.null(r)) list() else lapply(order(as.integer(r[["order"]])), function(i) list(
      realm = r[["realm"]][i], title = .chr_or_null(r[["title"]][i]), sub = .chr_or_null(r[["sub"]][i]),
      order = .int_or_null(r[["order"]][i]))),
    groups = lapply(seq_len(nrow(g)), function(i) list(
      key = g[["browse_group"]][i], name = .chr_or_null(g[["name"]][i]), realm = .chr_or_null(g[["realm"]][i]),
      order = .int_or_null(g[["order"]][i]),
      icon = if ("icon" %in% names(g)) .chr_or_null(g[["icon"]][i]) else NULL,
      line = .chr_or_null(g[["line"]][i]), description = .chr_or_null(g[["description"]][i]))))
}

.keywords_of <- function(sc) .arr(c(unlist(sc[["keywords_gcmd"]]), unlist(sc[["keywords"]])))

#' Build the dataset catalog record — `datasets.json`
#'
#' One record per `dataset_key` (plan § D-1, Appendix A), joined from the
#' release sidecars, the registries and the measured endpoints:
#'
#' * identity, description, attribution, links and `tables[]` from the
#'   `metadata.json` dataset block, with `provider` and `category` expanded
#'   from their registries and the descriptive sidecar's `keywords`,
#'   `creators[]`, `funding` and `visibility`;
#' * `coverage` rolled up from `coverage.json`: `years[]` (the sparkline),
#'   `n_stations`, `n_variables`, `n_taxa`, the depth span, `variables[]`,
#'   `life_stages[]` (when the coverage carries them) and `contributes_to[]`
#'   (env-realm variables homed in another category);
#' * `objects[]` from `catalog.json`: the dataset's `dataset_key=` partitions
#'   and the whole tables attributed to it, each with `bytes`, `sha256`, `since`
#'   and an absolute URL; `since_version` from `since`;
#' * `distributions[]` ([dataset_distributions()]): parquet, netCDF, the
#'   ERDDAP ids that exist now, the notebook, the calcofi.org page, the source
#'   and the curated `distribution.csv` rows;
#' * `registrations[]` from `dataset_status.csv`'s `publish_*` columns — with
#'   ERDDAP and OBIS *measured* (a served id / a curated OBIS row wins over the
#'   registry cell) and Zenodo from the release DOI;
#' * `status` from `dataset_status.csv` plus the open/proposed questions.
#'
#' `holdings[]` are the sidecars with `status: planned | external | archived`
#' (a dataset without a release, § D-11), and `reference[]` the cruise, ship,
#' grid and spatial tables, the boundary layers and the bathymetry (Decision
#' 20). Deterministic: no wall clock, sorted by key.
#'
#' @param meta the release `metadata.json` (path or parsed list)
#' @param coverage the release `coverage.json`
#' @param catalog the release `catalog.json`
#' @param registries from [read_catalog_registries()]
#' @param version the release version (default: the catalog's)
#' @param erddap the table from [fetch_erddap_datasets()] (NULL: no ERDDAP rows)
#' @param netcdf the list from [fetch_netcdf_manifests()]
#' @param bundles the parsed bundle manifest from [fetch_bundle_manifest()] (NULL: no
#'   `bundle` rows); see [dataset_distributions()]
#' @param since a named character vector `dataset_key -> first version`
#'   ([dataset_since_versions()])
#' @param source_accessed a named character vector `dataset_key -> YYYY-MM-DD`
#'   (the release `dataset` table's measured column)
#' @param spatial_layers the release `spatial_layers.json` (for `reference[]`)
#' @param bathymetry the `bathymetry/gebco_2025.json` manifest (for `reference[]`)
#' @param workflows_base the URL prefix of the rendered notebooks
#' @param release_prefix the bucket-relative releases prefix the run writes to
#' @param stac_base the STAC root this release writes (`release_database.qmd` derives it from
#'   the prefix the same way); every public dataset gets a `format: stac` distribution under it
#'   (`ducklake/releases`, or the staging prefix) — `release.url` follows it
#' @return A list ready for [write_dataset_catalog()] / `jsonlite::write_json(auto_unbox = TRUE)`.
#' @export
#' @concept catalog
#' @seealso [check_dataset_catalog()], [write_dataset_catalog()]
build_dataset_catalog <- function(meta, coverage, catalog, registries, version = NULL,
                                  erddap = NULL, netcdf = NULL, bundles = NULL, since = NULL, source_accessed = NULL,
                                  spatial_layers = NULL, bathymetry = NULL,
                                  workflows_base = "https://calcofi.io/workflows/",
                                  release_prefix = "ducklake/releases",
                                  stac_base = release_stac_base(release_prefix)) {
  meta <- .read_json(meta); coverage <- .read_json(coverage); catalog <- .read_json(catalog)
  if (!is.null(spatial_layers)) spatial_layers <- .read_json(spatial_layers)
  if (!is.null(bathymetry)) bathymetry <- .read_json(bathymetry)
  version <- version %||% .s(catalog[["version"]])
  stopifnot(nzchar(version))
  dsets <- .keyed_datasets(meta[["datasets"]])
  keys  <- sort(names(dsets))
  st_all <- registries$dataset_status
  dist   <- registries$distribution

  records <- lapply(keys, function(key) {
    ds <- dsets[[key]]
    sc <- registries$sidecars[[key]] %||% list()
    st <- if (key %in% st_all$dataset_key) as.list(st_all[match(key, st_all$dataset_key), ]) else NULL
    cur <- dist[dist$dataset_key == key, , drop = FALSE]
    cat_block <- .category_block(.s(ds[["category"]]), registries$category)
    objects <- .dataset_objects(key, ds, meta, catalog)
    wf <- .chr_or_null(ds[["workflow_url"]]) %||% paste0(workflows_base, "ingest_", key, ".html")
    dists <- dataset_distributions(key, ds, objects, erddap = erddap, netcdf = netcdf, bundles = bundles, curated = cur,
                                   stac_base = stac_base,
                                   version = version, workflow_url = wf)
    erddap_published <- any(vapply(dists, function(r) identical(r[["kind"]], "service") && identical(r[["format"]], "erddap"), logical(1)))
    list(
      dataset_key = key,
      provider    = .provider_block(.s(ds[["provider"]]), registries$provider),
      dataset     = .s(ds[["dataset"]]),
      dataset_name       = .chr_or_null(ds[["dataset_name"]]),
      dataset_name_short = .chr_or_null(ds[["dataset_name_short"]]),
      category    = cat_block,
      color       = .chr_or_null(ds[["color"]]),
      visibility  = .s(sc[["visibility"]] %||% "public"),
      description_md = .chr_or_null(ds[["description"]]) %||% .chr_or_null(sc[["abstract"]]) %||% .chr_or_null(sc[["description"]]),
      keywords    = .keywords_of(sc),
      display     = .display_block(key, sc, registries),
      attribution = .attribution_block(ds, sc, registries$license,
                                       source_accessed = if (!is.null(source_accessed)) source_accessed[key] else NULL),
      links = list(
        calcofi_org = .chr_or_null(ds[["link_calcofi_org"]]),
        data_source = .chr_or_null(ds[["link_data_source"]]),
        workflow    = wf,
        page        = paste0(CC_DATASET_PAGE_BASE, key, "/"),
        # the dataset's METHODS.md (calcofi4db >= 4.46.0), when the metadata tree holds one
        methods     = if (nzchar(.s(registries$metadata_dir)) &&
                          file.exists(dataset_methods_path(key, registries$metadata_dir)))
          dataset_methods_url(key) else NULL),
      coverage    = .coverage_block(key, ds, coverage, .s(ds[["category"]]), realm_hint = .chr_or_null(cat_block$realm),
                                    meta = meta, registries = registries),
      tables      = .arr(unlist(ds[["tables"]])),
      objects     = lapply(objects, function(o) o[c("table", "scope", "shared", "path", "url",
                                                    "table_description", "bytes", "sha256", "since")]),
      since_version = if (!is.null(since) && !is.na(since[key])) unname(since[key]) else NULL,
      distributions = dists,
      registrations = .registrations(key, st, cur, erddap_published, catalog[["doi"]], catalog[["concept_doi"]]),
      status = .status_block(key, st, registries))
  })

  holdings <- .holdings_records(registries)
  reference <- .reference_records(meta, catalog, spatial_layers, bathymetry)
  list(
    schema_version = CC_DATASETS_SCHEMA_VERSION,
    portals = .portals_block(registries),
    browse  = .browse_block(registries),
    release = list(
      version = version, release_date = .chr_or_null(catalog[["release_date"]]),
      doi = .chr_or_null(catalog[["doi"]]), concept_doi = .chr_or_null(catalog[["concept_doi"]]),
      citation = .chr_or_null(catalog[["citation"]]),
      n_tables = length(.rows(catalog[["tables"]])),
      total_rows = .num_or_null(catalog[["total_rows"]]), total_size = .num_or_null(catalog[["total_size"]]),
      url = sprintf("https://storage.googleapis.com/calcofi-db/%s/%s/", release_prefix, version),
      catalog_url = sprintf("https://storage.googleapis.com/calcofi-db/%s/%s/catalog.json", release_prefix, version),
      schema_url = sprintf("%s?v=%s", CC_DB_SCHEMA_URL, version)),
    counts = list(datasets = length(records), holdings = length(holdings), reference = length(reference)),
    datasets = records, holdings = holdings, reference = reference)
}

# portals[] (schema 1.1, § D-9): every portal the record can name, with what it IS. A dataset page
# says "EDI" or "CalOOS" and a reader who has not met them needs a sentence; the site carried a
# hand-typed map of names and one-liners, which is a second place for a fact. `portal.csv` already
# had both — `name` and `notes` — so this is a carry-through, not new knowledge.
.portals_block <- function(registries) {
  pr <- registries[["portal"]]
  if (is.null(pr) || !nrow(pr)) return(NULL)
  # one id for CalCOFI's own ERDDAP (4.6.0): `erddap`, in portal.csv, distribution.csv and the
  # registrations alike — the record used to carry it under `erddap-calcofi` too, from
  # distribution_portals(), and a consumer had to look both up
  lapply(seq_len(nrow(pr)), function(i) {
    # the first sentence of `notes`: enough to say what the portal is, in a title=
    d <- .first_sentence(pr[["notes"]][i])
    x <- list(portal = pr[["portal"]][i], name = .chr_or_null(pr[["name"]][i]),
              kind = .chr_or_null(pr[["kind"]][i]), url = .chr_or_null(pr[["url"]][i]),
              description = d)
    x[!vapply(x, is.null, logical(1))]
  })
}

# holdings: the sidecars with a holding status
.holdings_records <- function(registries) {
  sc_all <- registries$sidecars
  keys <- sort(names(sc_all)[vapply(sc_all, function(y) .s(y[["status"]]) %in% holding_statuses(), logical(1))])
  dist <- registries$distribution
  lapply(keys, function(key) {
    sc <- sc_all[[key]]
    cur <- dist[dist$dataset_key == key, , drop = FALSE]
    ds <- list(provider = sc[["provider"]], dataset = sc[["dataset"]], link_calcofi_org = sc[["link_calcofi_org"]],
               link_data_source = sc[["link_data_source"]])
    dists <- dataset_distributions(key, ds, list(), curated = cur)
    gh <- .s(sc[["gh_issue"]])
    list(
      dataset_key = key,
      provider    = .provider_block(.s(sc[["provider"]]), registries$provider),
      dataset     = .s(sc[["dataset"]]),
      dataset_name       = .chr_or_null(sc[["dataset_name"]]),
      dataset_name_short = .chr_or_null(sc[["dataset_name_short"]]),
      category    = .category_block(.s(sc[["category"]]), registries$category),
      visibility  = .s(sc[["visibility"]] %||% "public"),
      description_md = .chr_or_null(sc[["abstract"]]) %||% .chr_or_null(sc[["description"]]),
      keywords    = .keywords_of(sc),
      attribution = .attribution_block(list(), sc, registries$license),
      links = list(calcofi_org = .chr_or_null(sc[["link_calcofi_org"]]), data_source = .chr_or_null(sc[["link_data_source"]]),
                   page = paste0(CC_DATASET_PAGE_BASE, key, "/")),
      distributions = dists,
      status = list(
        stage = .s(sc[["status"]]), priority = .chr_or_null(sc[["priority"]]), owner = .chr_or_null(sc[["owner"]]),
        next_step = .chr_or_null(sc[["next_step"]]), module = .chr_or_null(sc[["module"]]),
        priority_caloos = .chr_or_null(sc[["priority_caloos"]]),
        gh_issue = if (grepl("^#?[0-9]+$", gh)) paste0(CC_WORKFLOWS_ISSUES, sub("#", "", gh)) else .chr_or_null(gh)))
  })
}

# reference[]: the tables that are not datasets, the boundary layers, the bathymetry
.reference_records <- function(meta, catalog, spatial_layers = NULL, bathymetry = NULL) {
  out <- list()
  tabs <- .rows(catalog[["tables"]])
  objs <- .catalog_objects(catalog)
  mt <- meta[["tables"]] %||% list()
  for (t in c("cruise", "ship", "grid", "spatial", "spatial_attribute")) {
    tb <- Filter(function(x) identical(.s(x[["name"]]), t), tabs)
    if (!length(tb)) next
    tb <- tb[[1]]
    o <- objs[objs$table == t, , drop = FALSE]
    out[[length(out) + 1]] <- list(
      key = t, kind = "table", name = .chr_or_null(mt[[t]]$name_long) %||% t,
      description_md = .chr_or_null(mt[[t]]$description_md), rows = .num_or_null(tb[["rows"]]),
      url = if (nrow(o)) paste0(CC_STORAGE_HTTPS, "/", o[["path"]][1]) else NULL,
      schema_url = paste0(CC_DB_SCHEMA_URL, "#", t))
  }
  if (!is.null(spatial_layers)) {
    base <- .s(spatial_layers[["pmtiles_base"]])
    for (ly in .rows(spatial_layers[["layers"]])) {
      out[[length(out) + 1]] <- list(
        key = .s(ly[["id"]]), kind = "layer", name = .chr_or_null(ly[["name"]]), group = .chr_or_null(ly[["group"]]),
        description_md = .chr_or_null(ly[["description"]]), attribution = .chr_or_null(ly[["attribution"]]),
        n_features = .int_or_null(ly[["n_features"]]), bbox = if (length(ly[["bbox"]]) == 4) I(as.numeric(unlist(ly[["bbox"]]))) else NULL,
        source = .chr_or_null(ly[["source"]]),
        url = if (nzchar(base) && nzchar(.s(ly[["source"]]))) paste0(base, ly[["source"]], ".pmtiles") else NULL,
        built = .chr_or_null(spatial_layers[["built"]]))
    }
  }
  if (!is.null(bathymetry)) {
    src <- bathymetry[["source"]] %||% list()
    prefix <- sub("^gs://", "https://storage.googleapis.com/", .s(bathymetry[["gcs_prefix"]]))
    files <- character()
    for (nm in names(bathymetry)) {
      b <- bathymetry[[nm]]
      if (is.list(b) && nzchar(.s(b[["path"]])) && grepl("\\.(pmtiles|tif)$", .s(b[["path"]])))
        files <- c(files, paste0(prefix, basename(.s(b[["path"]]))))
    }
    out[[length(out) + 1]] <- list(
      key = "gebco_2025", kind = "raster", name = "GEBCO 2025 bathymetry",
      description_md = .chr_or_null(src[["grid"]]), attribution = .chr_or_null(src[["citation"]]),
      license = .chr_or_null(src[["licence"]]), url = .chr_or_null(src[["url"]]),
      objects = .arr(files), built = .chr_or_null(bathymetry[["built"]]))
  }
  out
}

# holdings.csv: an index generated from the sidecars, never typed --------------------

#' The `holdings.csv` index, generated from the holding sidecars
#'
#' One row per sidecar with `status: planned | external | archived` (plan
#' § D-11): `key, name, category, provider, status, link, doi, module, lead_name,
#' lead_email, lead_affiliation, priority_caloos, gh_issue, notes`. The lead
#' columns come from the first `creators[]` entry; `link` is
#' `link_data_source`. [write_holdings_csv()] writes it with `na = ""`.
#'
#' @param registries from [read_catalog_registries()] (only `sidecars` is read)
#' @return A [tibble][tibble::tibble].
#' @export
#' @concept catalog
holdings_from_sidecars <- function(registries) {
  sc_all <- registries$sidecars
  keys <- sort(names(sc_all)[vapply(sc_all, function(y) .s(y[["status"]]) %in% holding_statuses(), logical(1))])
  rows <- lapply(keys, function(key) {
    y <- sc_all[[key]]
    lead <- .rows(y[["creators"]])
    lead <- if (length(lead)) lead[[1]] else list()
    tibble::tibble(
      key = key, name = .s(y[["dataset_name"]]), category = .s(y[["category"]]), provider = .s(y[["provider"]]),
      status = .s(y[["status"]]), link = .s(y[["link_data_source"]]), doi = .s(y[["doi"]]), module = .s(y[["module"]]),
      lead_name = .s(lead[["name"]]), lead_email = .s(lead[["email"]]), lead_affiliation = .s(lead[["organization"]]),
      priority_caloos = .s(y[["priority_caloos"]]), gh_issue = .s(y[["gh_issue"]]), notes = .s(y[["next_step"]]))
  })
  out <- if (length(rows)) do.call(rbind, rows) else
    tibble::as_tibble(stats::setNames(replicate(length(HOLDINGS_COLS), character(), simplify = FALSE), HOLDINGS_COLS))
  out[out == ""] <- NA_character_
  out
}

#' @rdname holdings_from_sidecars
#' @param path where to write `holdings.csv`
#' @export
write_holdings_csv <- function(registries, path) {
  d <- holdings_from_sidecars(registries)
  lines <- c("# GENERATED by calcofi4db::write_holdings_csv() from metadata/{provider}/{dataset}/dataset_meta.yml (status: planned | external | archived) — edit the sidecar, not this file",
             readr::format_csv(d, na = ""))
  writeLines(sub("\n$", "", paste(lines, collapse = "\n")), path)
  invisible(path)
}

# write --------------------------------------------------------------------------------

#' Write `datasets.json` and one `datasets/{key}.json` per dataset
#'
#' @param record from [build_dataset_catalog()]
#' @param dir the release directory
#' @return The paths written, invisibly (`datasets.json` first).
#' @export
#' @concept catalog
write_dataset_catalog <- function(record, dir) {
  dir.create(file.path(dir, "datasets"), recursive = TRUE, showWarnings = FALSE)
  main <- file.path(dir, "datasets.json")
  jsonlite::write_json(record, main, auto_unbox = TRUE, pretty = TRUE, digits = NA, null = "null", na = "null")
  paths <- main
  for (r in c(record[["datasets"]], record[["holdings"]])) {
    p <- file.path(dir, "datasets", paste0(r[["dataset_key"]], ".json"))
    jsonlite::write_json(list(schema_version = record[["schema_version"]], release = record[["release"]], dataset = r),
                         p, auto_unbox = TRUE, pretty = TRUE, digits = NA, null = "null", na = "null")
    paths <- c(paths, p)
  }
  invisible(paths)
}

# check --------------------------------------------------------------------------------

#' The findings `check_dataset_catalog()` can report, with their level
#'
#' `error` findings fail the release unless exempt (only `no_citation` can be:
#' an open/proposed `questions.csv` row on `related_table = dataset` naming
#' `citation_main`, or no field, covers it — the citation contract's rule);
#' `warn` findings never block.
#'
#' @return A named character vector, finding -> level.
#' @export
#' @concept catalog
catalog_findings <- function() c(
  ok                    = "ok",
  missing_name          = "error",   # dataset_name is null
  unregistered_category = "error",   # category not in metadata/category.csv
  unregistered_provider = "error",   # provider not in metadata/provider.csv
  missing_description   = "error",   # description_md is null
  missing_bbox          = "error",   # coverage.bbox null or incomplete
  no_download           = "error",   # no `download` distribution
  no_citation           = "error",   # citation_main null (exemptible)
  url_dead              = "error",   # 404 / 410 / 451
  url_pending           = "pending", # 404 under the release's own STAC root, uploaded later (4.17.1)
  url_unreachable       = "warn",    # 5xx, timeout, DNS
  invalid_visibility    = "error",   # not public | internal
  unregistered_license  = "error",   # license id not in metadata/license.csv
  # 4.5.0 (schema 1.1) ----
  registration_without_id = "warn",  # a `published` registration with no identifier
  grain_without_description = "error", # an ERDDAP grain the builder could not describe
  bbox_implausible      = "warn")    # coverage.bbox and bbox_robust disagree by > 5 deg

#' Check every record of the dataset catalog
#'
#' One row per (dataset, finding); a clean dataset has a single `ok` row. The
#' structural half always runs ([catalog_findings()]); the network half
#' (`network = TRUE`, i.e. not `CALCOFI_SKIP_LINK_CHECK`) probes every
#' distribution URL once with a one-byte ranged GET — 404/410/451 is `url_dead`
#' (error), 5xx / no answer is `url_unreachable` (warn); `retired` and
#' `superseded` rows are not probed (they are expected to be gone). Holdings
#' are checked for name, category, provider and their links.
#'
#' **A URL this release has not written yet is `url_pending`, not `url_dead`.** The record lists
#' each public dataset's STAC collection under the release's own STAC root, and
#' `release_database.qmd` uploads that tree AFTER this check. A dataset in its first release has no
#' collection there yet, so the check failed every new dataset (first seen with
#' `calcofi_ctd-derived`, 2026-09-24, the first new dataset since STAC landed on 2026-09-05), while
#' the existing ones passed only on the previous run's objects. With `pending_base`, a
#' 404/410/451 under it is `url_pending` (level `pending`, never blocking here), and
#' [recheck_pending_urls()] re-probes exactly those rows once the tree is uploaded, turning any
#' that still fails into `url_dead`.
#'
#' @param record from [build_dataset_catalog()] (or a `datasets.json` path)
#' @param registries from [read_catalog_registries()]; NULL trusts the record's
#'   own `registered` flags
#' @param network probe the URLs (default TRUE)
#' @param probe the probe function `function(url) status`; the tests inject one
#' @param timeout seconds per request
#' @param pending_base a URL root this release writes after the check (its STAC root,
#'   [release_stac_base()]); a dead URL under it is `url_pending`. NULL: none.
#' @return A [tibble][tibble::tibble]: `dataset_key`, `finding`, `level`,
#'   `detail`, `url`, `exempt`, `question`.
#' @export
#' @concept catalog
#' @seealso [assert_dataset_catalog()], [recheck_pending_urls()]
check_dataset_catalog <- function(record, registries = NULL, network = TRUE, probe = NULL, timeout = 30,
                                  pending_base = NULL) {
  record <- .read_json(record)
  if (is.null(probe)) probe <- function(url) .http_probe(url, timeout = timeout)
  levels <- catalog_findings()
  rows <- list()
  row <- function(key, finding, detail, url = NA_character_, exempt = FALSE, question = NA_character_)
    tibble::tibble(dataset_key = key, finding = finding, level = unname(levels[finding]),
                   detail = detail, url = url, exempt = exempt, question = question)
  cats  <- if (!is.null(registries)) registries$category$category else NULL
  provs <- if (!is.null(registries)) registries$provider$provider else NULL
  lics  <- if (!is.null(registries)) registries$license$license[registries$license$status == "active"] else NULL
  probed <- list()
  probe_once <- function(u) {
    if (is.null(probed[[u]])) probed[[u]] <<- probe(u)
    probed[[u]]
  }
  check_urls <- function(key, dists) {
    out <- list()
    for (d in .rows(dists)) {
      u <- .s(d[["url"]])
      if (!nzchar(u) || .s(d[["status"]]) %in% c("retired", "superseded")) next
      if (!grepl("^https?://", u)) { out[[length(out) + 1]] <- row(key, "url_dead", "not an absolute URL", u); next }
      # prose in a link field ("A & B", "A (processed data); code at B") is a link that can never answer
      if (grepl("[[:space:]]", u)) { out[[length(out) + 1]] <- row(key, "url_dead", "not one URL (whitespace in the link field)", u); next }
      if (!isTRUE(network)) next
      st <- probe_once(u)
      if (!is.na(st) && st %in% c(404L, 410L, 451L) && .under_base(u, pending_base))
        out[[length(out) + 1]] <- row(key, "url_pending",
          sprintf("HTTP %d (%s %s): under this release's own %s, re-probed after its upload", st, d[["kind"]],
                  .s(d[["format"]]) %||% .s(d[["portal"]]), pending_base), u)
      else if (!is.na(st) && st %in% c(404L, 410L, 451L))
        out[[length(out) + 1]] <- row(key, "url_dead", sprintf("HTTP %d (%s %s)", st, d[["kind"]], .s(d[["format"]]) %||% .s(d[["portal"]])), u)
      else if (is.na(st) || st >= 400L)
        out[[length(out) + 1]] <- row(key, "url_unreachable",
          sprintf("%s (%s)", if (is.na(st)) "no answer (timeout/DNS)" else paste("HTTP", st), d[["kind"]]), u)
    }
    out
  }
  registered <- function(block, allowed, field) {
    if (!is.null(allowed)) .s(block[[field]]) %in% allowed else isTRUE(block[["registered"]])
  }
  for (r in .rows(record[["datasets"]])) {
    key <- .s(r[["dataset_key"]]); found <- list()
    if (!nzchar(.s(r[["dataset_name"]]))) found[[length(found) + 1]] <- row(key, "missing_name", "dataset_name is null")
    if (!registered(r[["category"]], cats, "name"))
      found[[length(found) + 1]] <- row(key, "unregistered_category", sprintf("category `%s` is not in metadata/category.csv", .s(r[["category"]]$name)))
    if (!registered(r[["provider"]], provs, "key"))
      found[[length(found) + 1]] <- row(key, "unregistered_provider", sprintf("provider `%s` is not in metadata/provider.csv", .s(r[["provider"]]$key)))
    if (!nzchar(.s(r[["description_md"]]))) found[[length(found) + 1]] <- row(key, "missing_description", "description_md is null")
    bb <- r[["coverage"]]$bbox
    if (is.null(bb) || !all(vapply(c("lat_min", "lat_max", "lon_min", "lon_max"), function(k) .has_value(bb[[k]]), logical(1))))
      found[[length(found) + 1]] <- row(key, "missing_bbox", "coverage.bbox is null or incomplete")
    if (!any(vapply(.rows(r[["distributions"]]), function(d) identical(.s(d[["kind"]]), "download"), logical(1))))
      found[[length(found) + 1]] <- row(key, "no_download", "no `download` distribution (parquet or netCDF)")
    if (!nzchar(.s(r[["attribution"]]$citation_main))) {
      qd <- .rows(r[["status"]]$questions_dataset)
      hit <- vapply(qd, function(q) !nzchar(.s(q[["field"]])) || identical(.s(q[["field"]]), "citation_main"), logical(1))
      found[[length(found) + 1]] <- row(key, "no_citation", "attribution.citation_main is null",
        exempt = any(hit), question = if (any(hit)) paste(vapply(qd[hit], function(q) .s(q[["label"]]), ""), collapse = "; ") else NA_character_)
    }
    if (!.s(r[["visibility"]]) %in% visibility_values())
      found[[length(found) + 1]] <- row(key, "invalid_visibility", sprintf("visibility `%s`", .s(r[["visibility"]])))
    lic <- .s(r[["attribution"]]$license)
    if (nzchar(lic) && !is.null(lics) && !lic %in% lics)
      found[[length(found) + 1]] <- row(key, "unregistered_license", sprintf("license `%s` is not an active id in metadata/license.csv", lic))
    # ── schema 1.1 ─────────────────────────────────────────────────────────
    # A registration a page LISTS but cannot name: "OBIS · published" with no identifier is a row a
    # reader cannot act on. A warning, not an error — some portals genuinely have no id until the
    # deposit lands.
    for (g in .rows(r[["registrations"]])) {
      if (!identical(.s(g[["status"]]), "published")) next
      if (nzchar(.s(g[["id"]]))) next
      found[[length(found) + 1]] <- row(key, "registration_without_id",
        sprintf("registration `%s` is published with no identifier", .s(g[["portal"]])), .s(g[["url"]]))
    }
    # An ERDDAP grain with no sentence is a page that says "length/stage frequency" and leaves the
    # reader to guess. BLOCKING: the builder should never emit one — a new grain means a new entry
    # in erddap_grain_description(), and the release is where that is noticed.
    for (d in .rows(r[["distributions"]])) {
      if (!identical(.s(d[["format"]]), "erddap") || identical(.s(d[["status"]]), "superseded")) next
      if (nzchar(.s(d[["grain_description"]]))) next
      found[[length(found) + 1]] <- row(key, "grain_without_description",
        sprintf("ERDDAP `%s` has grain `%s` with no description — add it to erddap_grain_description()",
                .s(d[["id"]]), .s(d[["grain"]])), .s(d[["url"]]))
    }
    # The asserted bbox against the measured one. This is the ichthyoplankton's finding and it is
    # meant to fire: its record bbox reads 0-54 deg N x 180-77 deg W from bad upstream coordinates,
    # while the 2.5-97.5 percentile of its own sampling positions sits in the California Current.
    # A warning: the bbox is the provider's to fix, and the record carries both numbers so a
    # consumer can choose.
    rb <- r[["coverage"]]$bbox_robust
    if (!is.null(bb) && !is.null(rb)) {
      num <- function(x) { v <- .num_or_null(x); if (is.null(v)) NA_real_ else v }
      d4 <- vapply(c("lat_min", "lat_max", "lon_min", "lon_max"),
                   function(k) abs(num(bb[[k]]) - num(rb[[k]])), 1)
      if (any(!is.na(d4) & d4 > 5))
        found[[length(found) + 1]] <- row(key, "bbox_implausible",
          sprintf("coverage.bbox and bbox_robust differ by %.1f deg (%s) — the asserted extent is far outside the sampled one",
                  max(d4, na.rm = TRUE), paste(names(d4)[!is.na(d4) & d4 > 5], collapse = ", ")))
    }
    found <- c(found, check_urls(key, r[["distributions"]]))
    if (!length(found)) found[[1]] <- row(key, "ok", if (isTRUE(network)) "structural checks pass; every listed URL answers" else
      "structural checks pass; URLs not probed (network = FALSE)")
    rows <- c(rows, found)
  }
  for (h in .rows(record[["holdings"]])) {
    key <- .s(h[["dataset_key"]]); found <- list()
    if (!nzchar(.s(h[["dataset_name"]]))) found[[length(found) + 1]] <- row(key, "missing_name", "holding has no dataset_name")
    if (!registered(h[["category"]], cats, "name"))
      found[[length(found) + 1]] <- row(key, "unregistered_category", sprintf("category `%s` is not in metadata/category.csv", .s(h[["category"]]$name)))
    if (!registered(h[["provider"]], provs, "key"))
      found[[length(found) + 1]] <- row(key, "unregistered_provider", sprintf("provider `%s` is not in metadata/provider.csv", .s(h[["provider"]]$key)))
    found <- c(found, check_urls(key, h[["distributions"]]))
    if (!length(found)) found[[1]] <- row(key, "ok", "holding: name, category, provider and links check out")
    rows <- c(rows, found)
  }
  if (!length(rows)) return(row(character(), character(), character())[0, ])
  do.call(rbind, rows)
}

#' Stop on any non-exempt error finding from [check_dataset_catalog()]
#'
#' @param d the table from [check_dataset_catalog()]
#' @param quiet suppress the messages for warn-level and exempt rows
#' @return `d`, invisibly, when nothing blocks.
#' @export
#' @concept catalog
assert_dataset_catalog <- function(d, quiet = FALSE) {
  fmt <- function(x) paste0("  ", x[["dataset_key"]], "  ", x[["finding"]], ": ", x[["detail"]],
                            ifelse(is.na(x[["url"]]), "", paste0("  ", x[["url"]])), collapse = "\n")
  warn <- d[d[["level"]] == "warn", , drop = FALSE]
  if (nrow(warn) && !quiet)
    message("dataset catalog check: ", nrow(warn), " warning(s) — an endpoint did not answer cleanly; ",
            "retry before treating it as gone:\n", fmt(warn))
  pend <- d[d[["level"]] %in% "pending", , drop = FALSE]
  if (nrow(pend) && !quiet)
    message("dataset catalog check: ", nrow(pend), " URL(s) pending this release's own upload; ",
            "recheck_pending_urls() must pass after it:\n", fmt(pend))
  ex <- d[d[["level"]] == "error" & d[["exempt"]], , drop = FALSE]
  if (nrow(ex) && !quiet)
    message("dataset catalog check: ", nrow(ex), " finding(s) exempt while a question is open/proposed: ",
            paste(sprintf("%s (%s, %s)", ex$dataset_key, ex$finding, ex$question), collapse = "; "))
  bad <- d[d[["level"]] == "error" & !d[["exempt"]], , drop = FALSE]
  if (nrow(bad))
    stop("dataset catalog check: ", nrow(bad), " blocking finding(s):\n", fmt(bad),
         "\n  Fix the registry / sidecar / notebook field, status the dead endpoint in metadata/distribution.csv,",
         " or file an open/proposed questions.csv row with related_table = dataset naming the field.", call. = FALSE)
  invisible(d)
}

#' Re-probe the URLs [check_dataset_catalog()] left pending, after their upload
#'
#' Takes the check's table, probes exactly its `url_pending` rows again and returns them
#' re-classified: an answer is `ok`, a 404/410/451 is now `url_dead` (error), anything else
#' `url_unreachable` (warn). Pass the result to [assert_dataset_catalog()], which stops on a dead
#' one — so a new dataset's STAC collection that the upload did NOT write fails the release
#' before anything is promoted, exactly as a dead URL did before 4.17.1.
#'
#' @param d the table from [check_dataset_catalog()]
#' @param probe the probe function `function(url) status`; the tests inject one
#' @param timeout seconds per request
#' @return the `url_pending` rows of `d`, re-classified (0 rows when none were pending).
#' @export
#' @concept catalog
#' @seealso [check_dataset_catalog()], [assert_dataset_catalog()]
recheck_pending_urls <- function(d, probe = NULL, timeout = 30) {
  stopifnot(is.data.frame(d), all(c("finding", "level", "url", "detail") %in% names(d)))
  if (is.null(probe)) probe <- function(url) .http_probe(url, timeout = timeout)
  levels <- catalog_findings()
  p <- d[d[["finding"]] %in% "url_pending", , drop = FALSE]
  for (i in seq_len(nrow(p))) {
    st <- probe(p$url[i])
    p$finding[i] <- if (!is.na(st) && st < 400L) "ok"
                    else if (!is.na(st) && st %in% c(404L, 410L, 451L)) "url_dead"
                    else "url_unreachable"
    p$detail[i] <- switch(p$finding[i],
      ok              = sprintf("HTTP %d after this release's upload", st),
      url_dead        = sprintf("HTTP %d after this release's upload: the upload did not write it", st),
      url_unreachable = sprintf("%s after this release's upload", if (is.na(st)) "no answer (timeout/DNS)" else paste("HTTP", st)))
    p$level[i] <- unname(levels[p$finding[i]])
  }
  p
}

#' Validate a `datasets.json` against the package's JSON schema
#'
#' The schema is `inst/schema/datasets.schema.json` (draft-07). Uses
#' \pkg{jsonvalidate} when installed; otherwise a structural check of the
#' required top-level and per-record keys, which is what the tests can always
#' run.
#'
#' @param x a `datasets.json` path, its text, or the record list
#' @param schema path to the schema file
#' @param verbose return the validator's error table on failure
#' @return `TRUE`, or stops with the first errors.
#' @export
#' @concept catalog
validate_dataset_catalog <- function(x, schema = system.file("schema", "datasets.schema.json", package = "calcofi4db"),
                                     verbose = TRUE) {
  stopifnot(file.exists(schema))
  txt <- if (is.character(x) && length(x) == 1 && file.exists(x)) paste(readLines(x, warn = FALSE, encoding = "UTF-8"), collapse = "\n") else
    if (is.character(x)) paste(x, collapse = "\n") else
      jsonlite::toJSON(x, auto_unbox = TRUE, digits = NA, null = "null", na = "null")
  if (requireNamespace("jsonvalidate", quietly = TRUE)) {
    v <- jsonvalidate::json_validator(schema, engine = "ajv")
    ok <- v(txt, verbose = verbose)
    if (!isTRUE(ok)) {
      err <- attr(ok, "errors")
      msg <- if (is.data.frame(err) && nrow(err)) paste(utils::head(paste(err$instancePath, err$message), 10), collapse = "\n  ") else "schema violation"
      stop("datasets.json does not validate against ", basename(schema), ":\n  ", msg, call. = FALSE)
    }
    return(TRUE)
  }
  j <- jsonlite::fromJSON(txt, simplifyVector = FALSE)
  need_top <- c("schema_version", "release", "datasets", "holdings", "reference")
  miss <- setdiff(need_top, names(j))
  if (length(miss)) stop("datasets.json is missing: ", paste(miss, collapse = ", "), call. = FALSE)
  need_rec <- c("dataset_key", "provider", "dataset", "category", "visibility", "attribution", "links",
                "coverage", "tables", "objects", "distributions", "registrations", "status")
  for (r in j[["datasets"]]) {
    miss <- setdiff(need_rec, names(r))
    if (length(miss)) stop("record ", .s(r[["dataset_key"]]), " is missing: ", paste(miss, collapse = ", "), call. = FALSE)
  }
  TRUE
}
