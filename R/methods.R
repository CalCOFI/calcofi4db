# methods.R — one METHODS.md per dataset ------------------------------------------------
#
# Decision of the 2026-12-17 call: every dataset carries a short methods section "so people know
# when they download it what they're getting". It lives in git beside the dataset's other
# provider-editable files, `metadata/{provider}/{dataset}/METHODS.md`, goes into every download
# zip (write_bundle(methods = )) and is linked from the dataset's record in datasets.json
# (`links.methods`). These functions are its rules:
#
#   METHODS_SECTIONS, METHODS_TODO      the fixed skeleton and the line an unwritten section holds
#   dataset_methods_path()             where a dataset's file is
#   methods_skeleton()                  a first METHODS.md, filled only from what the record states
#   check_dataset_methods()             one row per dataset: present, every section, how many unwritten
#   read_dataset_methods()              the text a bundle carries (stops when missing)

#' The sections of a dataset's METHODS.md, and the line an unwritten one holds
#'
#' Eight `##` sections, in this order, every one present in every file: what was measured, how
#' it was collected, how it was processed, quality control and flags, what the download leaves
#' out, changes over time, who to ask, references. A section nobody has written yet holds
#' `METHODS_TODO`, the literal line `_To be written by the data provider._`: a method is never
#' invented to fill one.
#'
#' @format Character vectors.
#' @export
#' @concept methods
METHODS_SECTIONS <- c(
  "What was measured", "How it was collected", "How it was processed",
  "Quality control and flags", "What this download leaves out", "Changes over time",
  "Who to ask", "References")

#' @rdname METHODS_SECTIONS
#' @export
METHODS_TODO <- "_To be written by the data provider._"

# where the files are read by a person: the workflows repository on GitHub
#' @keywords internal
CC_METHODS_BASE_URL <- "https://github.com/CalCOFI/workflows/blob/main/metadata"

# split dataset_key at its first underscore: provider slugs carry none (`cce-lter_zoodb`)
.split_dataset_key <- function(dataset_key) {
  pd <- regmatches(dataset_key, regexec("^([^_]+)_(.+)$", dataset_key))[[1]]
  if (length(pd) != 3) stop("not a dataset_key (provider_dataset): ", dataset_key, call. = FALSE)
  pd[2:3]
}

#' Where a dataset's METHODS.md is
#'
#' @param dataset_key e.g. `calcofi_bottle`
#' @param metadata_dir the workflows `metadata/` directory
#' @return The path `{metadata_dir}/{provider}/{dataset}/METHODS.md` (whether or not it exists).
#' @export
#' @concept methods
dataset_methods_path <- function(dataset_key, metadata_dir) {
  pd <- .split_dataset_key(dataset_key)
  file.path(metadata_dir, pd[1], pd[2], "METHODS.md")
}

#' The public address of a dataset's METHODS.md
#'
#' @inheritParams dataset_methods_path
#' @param base_url the root the `metadata/` tree is served from
#' @return A URL.
#' @export
#' @concept methods
dataset_methods_url <- function(dataset_key, base_url = CC_METHODS_BASE_URL) {
  pd <- .split_dataset_key(dataset_key)
  sprintf("%s/%s/%s/METHODS.md", sub("/+$", "", base_url), pd[1], pd[2])
}

# a yaml value as one trimmed paragraph-preserving string ("" when absent)
.meta_text <- function(x) {
  x <- as.character(unlist(x))
  x <- trimws(x[!is.na(x) & nzchar(trimws(x))])
  paste(x, collapse = "\n\n")
}

#' A first METHODS.md for a dataset, filled only from what its record already states
#'
#' Writes the eight [METHODS_SECTIONS] in order. A section is filled only from fields the
#' dataset's descriptive sidecar (`dataset_meta.yml`) already holds, each paragraph followed by
#' where it came from; every section with nothing on record holds [METHODS_TODO]. *Changes over
#' time* keeps the placeholder even when an update cadence is on record (a cadence is not a
#' history of the method) unless `extra` supplies that history. Extra paragraphs (`extra`, a named list by section) are added
#' after the record's, for facts a provider stated elsewhere; each must name its source.
#'
#' Field → section: `abstract` (else `description`) and `notes_md` → *What was measured*;
#' `collection`, `sampling_description`, `study_extent` → *How it was collected*; `methods_md`,
#' `analysis`, `analysis_org` → *How it was processed*; `quality_control_md` → *Quality control
#' and flags*; `maintenance` → *Changes over time*; `contact`, `creators` → *Who to ask*;
#' `references`, `citation_main`, `doi` → *References*.
#'
#' @param dataset_key the dataset's key
#' @param meta the dataset's `dataset_meta.yml` as a list
#' @param dataset_name the display name for the title (default: the key)
#' @param extra a named list: section name -> character vector of paragraphs, each already
#'   ending with its source
#' @param sidecar the sidecar's path as cited in the text
#' @return Character, the Markdown text (ends with a newline).
#' @export
#' @concept methods
methods_skeleton <- function(dataset_key, meta = list(), dataset_name = NULL, extra = list(),
                             sidecar = "dataset_meta.yml") {
  stopifnot(is.list(meta), is.list(extra), all(names(extra) %in% METHODS_SECTIONS))
  src <- function(fields) sprintf("_Source: `%s`, %s._", sidecar,
                                  paste(sprintf("`%s`", fields), collapse = ", "))
  para <- function(field, label = NULL) {
    t <- .meta_text(meta[[field]])
    if (!nzchar(t)) return(NULL)
    c(if (is.null(label)) t else sprintf("**%s:** %s", label, t), "", src(field), "")
  }
  people <- vapply(.rows(meta[["creators"]]), function(cr) {
    nm <- .s(cr[["name"]]); org <- .s(cr[["organization"]])
    if (!nzchar(nm)) return("")
    if (nzchar(org)) sprintf("%s (%s)", nm, org) else nm
  }, "")
  people <- people[nzchar(people)]
  refs <- vapply(.rows(meta[["references"]]), function(r) {
    lb <- .s(r[["label"]]); u <- .s(r[["url"]])
    if (!nzchar(lb) && !nzchar(u)) "" else if (nzchar(u)) sprintf("- %s: <%s>", lb %|e|% u, u) else sprintf("- %s", lb)
  }, "")
  refs <- refs[nzchar(refs)]
  doi <- .s(meta[["doi"]])

  body <- list(
    "What was measured" = c(
      if (nzchar(.meta_text(meta[["abstract"]]))) para("abstract") else para("description"),
      para("notes_md", "Before you use it")),
    "How it was collected" = c(para("collection", "In one line"), para("sampling_description"),
                               para("study_extent", "Extent")),
    "How it was processed" = c(para("methods_md"), para("analysis", "Analysis"),
                               para("analysis_org", "Analysed by")),
    "Quality control and flags" = para("quality_control_md"),
    "What this download leaves out" = NULL,
    # a cadence is not a history of the method: the placeholder stays unless one is supplied
    "Changes over time" = c(para("maintenance", "Update cadence"),
                            if (!length(unlist(extra[["Changes over time"]]))) c(METHODS_TODO, "")),
    "Who to ask" = c(
      if (nzchar(.s(meta[["contact"]]))) c(sprintf("Contact: %s", .s(meta[["contact"]])), "", src("contact"), ""),
      if (length(people)) c(sprintf("Creators: %s", paste(people, collapse = "; ")), "", src("creators"), "")),
    "References" = c(
      if (length(refs)) c(refs, "", src("references"), ""),
      if (nzchar(.s(meta[["citation_main"]])))
        c(sprintf("How the provider asks this dataset to be cited: %s", .s(meta[["citation_main"]])), "",
          src("citation_main"), ""),
      if (nzchar(doi)) c(sprintf("DOI: <https://doi.org/%s>", doi), "", src("doi"), "")))

  out <- c(sprintf("# Methods: %s", .s(dataset_name) %|e|% dataset_key), "",
           sprintf(paste("How the data in `%s` were collected and processed, so you know what you are",
                         "getting. Each section says where its text came from; a section that says",
                         "%s has not been written yet."), dataset_key, METHODS_TODO), "")
  for (s in METHODS_SECTIONS) {
    ex <- as.character(unlist(extra[[s]]))
    b  <- c(body[[s]], if (length(ex)) as.vector(rbind(ex, "")))
    if (!length(b) || identical(trimws(paste(b, collapse = "")), "")) b <- c(METHODS_TODO, "")
    out <- c(out, sprintf("## %s", s), "", b)
  }
  paste0(sub("\n+$", "", paste(out, collapse = "\n")), "\n")
}

#' Does every dataset have its METHODS.md, with every section
#'
#' @param dataset_keys the datasets to check
#' @param metadata_dir the workflows `metadata/` directory
#' @return A data frame, one row per dataset: `dataset_key`, `path`, `exists`, `sections`
#'   (how many of [METHODS_SECTIONS] it holds as `##` headings), `missing_sections` (their
#'   names, `; `-joined), `unwritten` (how many sections hold only [METHODS_TODO]) and `ok`
#'   (present with every section). A publisher stops on any row that is not `ok`.
#' @export
#' @concept methods
check_dataset_methods <- function(dataset_keys, metadata_dir) {
  rows <- lapply(dataset_keys, function(k) {
    p <- dataset_methods_path(k, metadata_dir)
    if (!file.exists(p))
      return(data.frame(dataset_key = k, path = p, exists = FALSE, sections = 0L,
                        missing_sections = paste(METHODS_SECTIONS, collapse = "; "),
                        unwritten = NA_integer_, ok = FALSE, stringsAsFactors = FALSE))
    x <- readLines(p, warn = FALSE, encoding = "UTF-8")
    h <- which(grepl("^## ", x))
    heads <- trimws(sub("^## ", "", x[h]))
    have <- METHODS_SECTIONS %in% heads
    # a section is unwritten when its body, blank lines aside, is the placeholder alone, in either
    # emphasis spelling (a Google Docs round trip writes `*…*` for `_…_`)
    todo <- sub("^_(.*)_$", "\\1", METHODS_TODO)
    ends <- c(h[-1] - 1L, length(x))
    unwritten <- sum(vapply(seq_along(h), function(i) {
      b <- trimws(x[seq_len(ends[i] - h[i]) + h[i]])
      b <- b[nzchar(b)]
      length(b) == 1 && b %in% c(paste0("_", todo, "_"), paste0("*", todo, "*"))
    }, TRUE))
    data.frame(dataset_key = k, path = p, exists = TRUE, sections = sum(have),
               missing_sections = paste(METHODS_SECTIONS[!have], collapse = "; "),
               unwritten = unwritten, ok = all(have), stringsAsFactors = FALSE)
  })
  if (!length(rows))
    return(data.frame(dataset_key = character(), path = character(), exists = logical(),
                      sections = integer(), missing_sections = character(), unwritten = integer(),
                      ok = logical(), stringsAsFactors = FALSE))
  do.call(rbind, rows)
}

#' A dataset's METHODS.md, as a bundle carries it
#'
#' @inheritParams dataset_methods_path
#' @return Character, the file's text. Stops when the file is missing or empty: a download
#'   without its methods is not published.
#' @export
#' @concept methods
read_dataset_methods <- function(dataset_key, metadata_dir) {
  p <- dataset_methods_path(dataset_key, metadata_dir)
  if (!file.exists(p))
    stop(dataset_key, " has no METHODS.md (", p, "): every published dataset needs one ",
         "(scripts/build_methods_placeholders.R writes the skeleton)", call. = FALSE)
  x <- paste(readLines(p, warn = FALSE, encoding = "UTF-8"), collapse = "\n")
  if (!nzchar(trimws(x))) stop(dataset_key, "'s METHODS.md is empty (", p, ")", call. = FALSE)
  x
}
