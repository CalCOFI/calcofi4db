# bundle_datapackage.R — every download bundle is a Frictionless Data Package (v2) ----------
#
# `write_bundle()` writes `datapackage.json` beside the tables of every zip, so R
# (`frictionless::read_package()`) and Python (`frictionless.Package()`) read the tables with
# their types, units and descriptions in one call. The descriptor is built from the same
# inputs as the bundle's other documents (`bundle_columns()`, `bundle_license()`,
# `bundle_citation()`), so `columns.csv` and `datapackage.json` cannot disagree. Keys are
# declared only where they hold on the bundle's own rows: a bundle is a cut of the release.
#
# Spec: https://datapackage.org/standard/ (Data Package, Data Resource, Table Schema, Table
# Dialect, v2.0).

#' The Data Package profile every bundle's `datapackage.json` conforms to
#'
#' Frictionless Data Package v2.0: written as the descriptor's `$schema` and as the
#' `conforms_to` of each bundle in the zip manifest.
#'
#' @format A character string (a URL).
#' @export
#' @concept bundle
CC_DATAPACKAGE_PROFILE <- "https://datapackage.org/profiles/2.0/datapackage.json"

# the strptime pattern of a TIMESTAMP as DuckDB's CSV writer emits it for a whole second
# (`2021-07-14 08:30:00`); a column holding any sub-second value is written with a fixed
# six-digit fraction instead (a variable-length fraction matches no strptime pattern), and a
# TIMESTAMP WITH TIME ZONE in UTC with a literal Z (the writer would use the session's zone)
.CSV_DATETIME      <- "%Y-%m-%d %H:%M:%S"
.CSV_DATETIME_FRAC <- "%Y-%m-%d %H:%M:%S.%f"
.CSV_DATETIME_TZ   <- "%Y-%m-%dT%H:%M:%SZ"
.CSV_DATETIME_TZ_FRAC <- "%Y-%m-%dT%H:%M:%S.%fZ"

.BUNDLE_MEDIATYPES <- c(
  csv     = "text/csv",
  parquet = "application/vnd.apache.parquet",
  xlsx    = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")

.is_tz_type   <- function(t) grepl("^(TIMESTAMP WITH TIME ZONE|TIMESTAMPTZ)$", t)
.is_ts_type   <- function(t) grepl("^TIMESTAMP(_S|_MS|_NS)?$", t) || .is_tz_type(t)

#' The Table Schema field type of a DuckDB column type
#'
#' One rule per type, chosen so the value round-trips through the file a bundle writes and
#' the frictionless readers (R and Python) give back the same type:
#'
#' * `TINYINT` … `HUGEINT` and the unsigned integers → `integer` (in Parquet, `number` for a
#'   column holding a NULL: frictionless-py 5.21 reads it through pandas as float with NaN
#'   and does not see that NaN as missing);
#' * `DOUBLE`, `FLOAT`, `REAL`, `DECIMAL(p,s)` → `number` (`nan` / `inf`, which the CSV
#'   writer emits, are number values in Table Schema);
#' * `BOOLEAN` → `boolean`, in a CSV with `trueValues` `["true"]` and `falseValues`
#'   `["false"]`, the strings DuckDB writes;
#' * `DATE` → `date`; `TIME` → `time`;
#' * `TIMESTAMP` → `datetime`, in a CSV with the strptime `format` the writer emits:
#'   `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f` for a column holding a sub-second value
#'   (`fraction = TRUE`); `TIMESTAMP WITH TIME ZONE` → `datetime` written in UTC,
#'   `%Y-%m-%dT%H:%M:%SZ` (or `.%fZ`);
#' * `UUID` → `string` with `format: uuid` in a CSV or workbook; `any` in Parquet, whose
#'   UUID logical type pyarrow returns as a `uuid.UUID` object;
#' * `LIST` / `ARRAY` → `array` and `STRUCT` / `MAP` → `object` in Parquet, where the value
#'   keeps its structure; `string` in a CSV or workbook, whose cell holds DuckDB's text form
#'   (`[1, 2]`, `{'a': 1}`), which is not JSON;
#' * `VARCHAR` and anything else → `string`.
#'
#' A Parquet or workbook cell carries its own type, so no `format` is given there.
#'
#' @param type a DuckDB column type, as `DESCRIBE` (and `columns.csv`) gives it
#' @param format the bundle format, one of [bundle_formats()]
#' @param fraction for a timestamp in a CSV: does the column hold a sub-second value
#' @param has_null for an integer in Parquet: does the column hold a NULL
#' @return A list: `type`, and where needed `format`, `trueValues`, `falseValues`.
#' @export
#' @concept bundle
#' @seealso [bundle_datapackage()]
bundle_field_type <- function(type, format = "csv", fraction = FALSE, has_null = FALSE) {
  stopifnot(length(type) == 1, format %in% bundle_formats())
  t <- toupper(trimws(type))
  csv <- identical(format, "csv")
  pq  <- identical(format, "parquet")
  if (grepl("^(U?TINYINT|U?SMALLINT|U?INTEGER|U?BIGINT|U?HUGEINT|INT[0-9]*|LONG|SHORT)$", t))
    # frictionless-py reads Parquet through pandas, where an integer column holding a NULL
    # becomes float with NaN, and its NULL test (`value is np.nan`) misses that NaN: such a
    # column is declared `number`, which every one of its values also is
    return(list(type = if (pq && has_null) "number" else "integer"))
  if (grepl("^(DOUBLE|FLOAT[0-9]*|REAL|DECIMAL|NUMERIC)(\\(.*\\))?$", t))
    return(list(type = "number"))
  if (t %in% c("BOOLEAN", "BOOL", "LOGICAL"))
    return(if (csv) list(type = "boolean", trueValues = list("true"), falseValues = list("false")) else
      list(type = "boolean"))
  if (t == "DATE") return(list(type = "date"))
  if (t == "TIME") return(list(type = "time"))
  if (.is_tz_type(t))
    return(if (csv) list(type = "datetime", format = if (fraction) .CSV_DATETIME_TZ_FRAC else .CSV_DATETIME_TZ) else
      list(type = "datetime"))
  if (.is_ts_type(t))
    return(if (csv) list(type = "datetime", format = if (fraction) .CSV_DATETIME_FRAC else .CSV_DATETIME) else
      list(type = "datetime"))
  # Parquet keeps a UUID's logical type, which pyarrow hands over as a uuid.UUID object, not a
  # string: `any` there, a string in uuid format in a text cell
  if (t == "UUID") return(if (pq) list(type = "any") else list(type = "string", format = "uuid"))
  if (pq) {
    if (grepl("\\[[0-9]*\\]$", t) || grepl("^(LIST|ARRAY)", t)) return(list(type = "array"))
    if (grepl("^(STRUCT|MAP|JSON)", t)) return(list(type = "object"))
  }
  list(type = "string")
}

# per column of a bundle table: its type, whether a timestamp holds a sub-second value, whether
# an integer holds a NULL (see bundle_field_type()), and
# the expression the CSV writer selects it with (the column itself, unless the writer's own
# text would match no strptime pattern) — the writer and the descriptor share this one answer
.bundle_csv_columns <- function(con, tb, prefix = "bundle_") {
  tbl <- .q(paste0(prefix, tb))
  d <- DBI::dbGetQuery(con, sprintf("DESCRIBE %s", tbl))
  d$column_type <- toupper(d$column_type)
  d$fraction <- FALSE; d$has_null <- FALSE
  ts <- which(vapply(d$column_type, .is_ts_type, TRUE))
  ints <- which(vapply(d$column_type, function(t) identical(bundle_field_type(t)$type, "integer"), TRUE))
  q <- c(if (length(ts)) sprintf("COALESCE(bool_or(epoch_us(%s) %% 1000000 <> 0), FALSE) AS %s",
                                 .q(d$column_name[ts]), .q(paste0("f", ts))),
         if (length(ints)) sprintf("COUNT(*) > COUNT(%s) AS %s", .q(d$column_name[ints]), .q(paste0("n", ints))))
  if (length(q)) {
    f <- DBI::dbGetQuery(con, sprintf("SELECT %s FROM %s", paste(q, collapse = ", "), tbl))
    if (length(ts))   d$fraction[ts]   <- as.logical(unlist(f[paste0("f", ts)], use.names = FALSE))
    if (length(ints)) d$has_null[ints] <- as.logical(unlist(f[paste0("n", ints)], use.names = FALSE))
  }
  d$expr <- .q(d$column_name)
  for (i in ts) {
    tz <- .is_tz_type(d$column_type[i])
    if (!tz && !d$fraction[i]) next   # the writer's own text already matches .CSV_DATETIME
    fmt <- if (tz) (if (d$fraction[i]) .CSV_DATETIME_TZ_FRAC else .CSV_DATETIME_TZ) else .CSV_DATETIME_FRAC
    src <- if (tz) sprintf("timezone('UTC', %s)", .q(d$column_name[i])) else .q(d$column_name[i])
    d$expr[i] <- sprintf("strftime(%s, %s) AS %s", src, .lit(fmt), .q(d$column_name[i]))
  }
  d[, c("column_name", "column_type", "fraction", "has_null", "expr")]
}

#' Check a release's declared keys on a bundle's own tables
#'
#' A bundle is a cut of the release, so a key the release declares is written into
#' `datapackage.json` only when it holds on the bundle's rows: a primary key only when its
#' columns are present, never NULL and unique; a foreign key only when both tables and
#' columns are in the bundle and every non-NULL value finds its referenced row (zero
#' orphans). Everything else is reported with why it was left out.
#'
#' @param con the connection [bundle_build_tables()] wrote into
#' @param tables the bundle's table names
#' @param relationships the release's `relationships.json` (a list with `primary_keys`, a
#'   named list table -> column(s), and `foreign_keys`, a list of `table`, `column`,
#'   `ref_table`, `ref_column`), or NULL for none
#' @param prefix the prefix [bundle_build_tables()] used
#' @return A data frame, one row per declared key that touches the bundle: `kind`
#'   (`primaryKey` | `foreignKey`), `table`, `fields`, `ref_table`, `ref_fields`
#'   (comma-separated), `n_bad` (duplicate keys, NULL keys or orphan values found),
#'   `written` (logical) and `reason`.
#' @export
#' @concept bundle
#' @seealso [bundle_datapackage()]
bundle_key_checks <- function(con, tables, relationships = NULL, prefix = "bundle_") {
  out <- list()
  add <- function(...) out[[length(out) + 1]] <<- data.frame(..., stringsAsFactors = FALSE)
  if (is.null(relationships)) relationships <- list()
  cols_of <- function(tb) DBI::dbGetQuery(con, sprintf("DESCRIBE %s", .q(paste0(prefix, tb))))$column_name
  cols <- stats::setNames(lapply(tables, cols_of), tables)
  pks <- relationships[["primary_keys"]] %||% list()
  for (tb in intersect(names(pks), tables)) {
    f <- as.character(unlist(pks[[tb]]))
    fl <- paste(f, collapse = ",")
    miss <- setdiff(f, cols[[tb]])
    if (length(miss)) {
      add(kind = "primaryKey", table = tb, fields = fl, ref_table = NA_character_, ref_fields = NA_character_,
          n_bad = NA_real_, written = FALSE, reason = sprintf("column %s not in the bundle", paste(miss, collapse = ", ")))
      next
    }
    tq <- .q(paste0(prefix, tb)); fq <- paste(.q(f), collapse = ", ")
    n_null <- as.numeric(DBI::dbGetQuery(con, sprintf("SELECT COUNT(*) AS n FROM %s WHERE %s", tq,
                                                      paste(sprintf("%s IS NULL", .q(f)), collapse = " OR ")))$n)
    n_dup <- as.numeric(DBI::dbGetQuery(con, sprintf(
      "SELECT COUNT(*) AS n FROM (SELECT %s FROM %s GROUP BY %s HAVING COUNT(*) > 1)", fq, tq, fq))$n)
    ok <- n_null == 0 && n_dup == 0
    add(kind = "primaryKey", table = tb, fields = fl, ref_table = NA_character_, ref_fields = NA_character_,
        n_bad = n_null + n_dup, written = ok,
        reason = if (ok) "unique and never NULL in this bundle" else paste(c(
          if (n_dup) sprintf("%s key value(s) repeated in this bundle", format(n_dup, big.mark = ",")),
          if (n_null) sprintf("%s row(s) with a NULL key", format(n_null, big.mark = ","))), collapse = "; "))
  }
  fks <- .rows(relationships[["foreign_keys"]])
  seen <- character()
  for (fk in fks) {
    tb <- .s(fk[["table"]]); col <- .s(fk[["column"]]); rt <- .s(fk[["ref_table"]]); rc <- .s(fk[["ref_column"]])
    if (!tb %in% tables) next          # an edge from a table the bundle lacks is not about it
    id <- paste(tb, col, rt, rc)
    if (id %in% seen) next
    seen <- c(seen, id)
    why <- if (!col %in% cols[[tb]]) sprintf("column %s.%s not in the bundle", tb, col) else
      if (!rt %in% tables) sprintf("referenced table %s not in the bundle", rt) else
      if (!rc %in% cols[[rt]]) sprintf("referenced column %s.%s not in the bundle", rt, rc) else ""
    if (nzchar(why)) {
      add(kind = "foreignKey", table = tb, fields = col, ref_table = rt, ref_fields = rc,
          n_bad = NA_real_, written = FALSE, reason = why)
      next
    }
    n_orph <- as.numeric(DBI::dbGetQuery(con, sprintf(
      "SELECT COUNT(*) AS n FROM %1$s a WHERE a.%2$s IS NOT NULL AND NOT EXISTS (
         SELECT 1 FROM %3$s b WHERE b.%4$s = a.%2$s)",
      .q(paste0(prefix, tb)), .q(col), .q(paste0(prefix, rt)), .q(rc)))$n)
    add(kind = "foreignKey", table = tb, fields = col, ref_table = rt, ref_fields = rc,
        n_bad = n_orph, written = n_orph == 0,
        reason = if (n_orph == 0) "every non-NULL value found in this bundle" else
          sprintf("%s row(s) whose value is not in %s.%s in this bundle", format(n_orph, big.mark = ","), rt, rc))
  }
  if (!length(out))
    return(data.frame(kind = character(), table = character(), fields = character(), ref_table = character(),
                      ref_fields = character(), n_bad = numeric(), written = logical(), reason = character(),
                      stringsAsFactors = FALSE))
  res <- do.call(rbind, out)
  rownames(res) <- NULL
  res
}

# drop NULL elements of a list, recursively; keep empty lists (they are JSON arrays)
.compact <- function(x) {
  if (!is.list(x)) return(x)
  lapply(x[!vapply(x, is.null, TRUE)], .compact)
}

.bundle_licenses <- function(record, license) {
  a <- .bundle_attr(record)
  id <- .s(a[["license"]]); name <- .s(a[["license_name"]]); url <- .s(a[["license_url"]])
  switch(license$kind,
    standard = list(list(name = id, path = .CC_LICENSE_URLS[[id]] %||% (url %|e|% NULL), title = name %|e|% id)),
    `public-domain` = list(list(path = url %|e|% "https://www.usa.gov/government-works",
                                title = "Public domain: a work of the US Government (17 U.S.C. 105)")),
    custom = if (nzchar(url)) list(list(path = url, title = "Terms of use set by the provider")) else NULL,
    NULL)
}

.bundle_contributors <- function(record) {
  a <- .bundle_attr(record)
  person <- function(p, roles) {
    orcid <- .s(p[["orcid"]])
    list(title = .s(p[["name"]]),
         path = if (nzchar(orcid)) (if (grepl("^https?://", orcid)) orcid else paste0("https://orcid.org/", orcid)) else NULL,
         email = .s(p[["email"]]) %|e|% NULL,
         organization = .s(p[["organization"]]) %|e|% NULL,
         roles = as.list(roles))
  }
  cr <- Filter(function(p) nzchar(.s(p[["name"]])), .rows(a[["creators"]]))
  out <- lapply(cr, person, roles = "creator")
  if (!length(out)) {
    pis <- trimws(unlist(strsplit(as.character(unlist(a[["pi_names"]])), ";")))
    out <- lapply(unique(pis[nzchar(pis)]), function(n) list(title = n, roles = list("creator")))
  }
  ap <- Filter(function(p) nzchar(.s(p[["name"]])), .rows(a[["associated_parties"]]))
  out <- c(out, lapply(ap, function(p) person(p, .s(p[["role"]]) %|e|% "contributor")))
  prov <- record[["provider"]] %||% list()
  if (nzchar(.s(prov[["name"]])))
    out <- c(out, list(list(title = .s(prov[["name"]]), path = .s(prov[["url"]]) %|e|% NULL,
                            roles = list("dataCurator"))))
  # the contact is an email address or a URL (the sidecar pull validates it as one of the two):
  # an address is the contributor's `email`, a URL its `path`, never one written as the other
  ct <- .bundle_contact(record)
  if (!is.null(ct)) {
    is_url <- grepl("^https?://", ct)
    out <- c(out, list(list(title = ct, path = if (is_url) ct else NULL, email = if (is_url) NULL else ct,
                            roles = list("contact"))))
  }
  out
}

#' The `datapackage.json` of a dataset's bundle
#'
#' A Frictionless Data Package v2 descriptor ([CC_DATAPACKAGE_PROFILE]) built from the same
#' inputs as the bundle's other documents, so the tables open with their types, units and
#' descriptions in one call (`frictionless::read_package()` in R, `frictionless.Package()`
#' in Python):
#'
#' * the package: `$schema`, `name` (the zip's stem, lower case), `id` (the dataset's DOI
#'   URL, else its calcofi.io page), `title`, `description`, `homepage`, `version` (the
#'   release), `created` (the release's fixed instant, the one every zip member carries, so
#'   the zip stays byte-reproducible), `licenses` (from [bundle_license()]; none written when
#'   no licence is established), `contributors` (creators, associated parties, the
#'   provider as `dataCurator`, the contact), `sources` (the release, and the provider's
#'   own publication where the record links one), `keywords`, and `citation` (a custom
#'   property: the dataset's and the release's citation text, from [bundle_citation()]);
#' * one resource per table: `name`, `path`, `type: table`, `format`, `mediatype`,
#'   `encoding` (CSV), `bytes`, `hash` (`sha256:…`) and a Table Schema whose fields come
#'   from [bundle_columns()] — `type` by [bundle_field_type()], `description`, and the units
#'   as the custom field property `unit` (left out when there are none; a long table's
#'   `measurement_value`, whose units vary by row, says so in its description). A CSV
#'   resource has `missingValues: [""]` (the writer's `NULLSTR ''`); an Excel workbook is
#'   one resource per sheet, all at the workbook's path, with `dialect.sheetName`;
#' * `primaryKey` / `foreignKeys` from the release's declared relationships, only those
#'   [bundle_key_checks()] verified on the bundle's own rows.
#'
#' @param con the connection [bundle_build_tables()] wrote into
#' @param record one dataset record from `datasets.json`
#' @param release a list: `version`, `release_date`, `citation`, `doi`, `concept_doi`
#' @param format one of [bundle_formats()]
#' @param tables the data frame from [bundle_build_tables()]
#' @param columns the data frame from [bundle_columns()]
#' @param license the list from [bundle_license()]
#' @param citation the list from [bundle_citation()]
#' @param files a data frame of the data files written: `table`, `path` (relative to the
#'   package folder), `bytes`, `sha256` (a workbook: one row per sheet, the same file)
#' @param relationships the release's `relationships.json` as a list, or NULL
#' @param key_checks the data frame from [bundle_key_checks()]; computed when NULL
#' @param meta_tables `metadata.json`'s `tables` block, for table descriptions
#' @param prefix the prefix [bundle_build_tables()] used
#' @param documents NULL, or a data frame of the bundle's text documents (`name`, `path`,
#'   `description`, `bytes`, `sha256`): each becomes a resource after the tables, `format: md`,
#'   with no `type` (not a table). [write_bundle()] lists `README.md` (`readme`) and
#'   `METHODS.md` (`methods`).
#' @return The descriptor, a named list in a fixed key order, with attribute `key_checks`
#'   (the [bundle_key_checks()] table: which keys were written, which were dropped and why).
#' @export
#' @concept bundle
#' @seealso [write_bundle()], [bundle_field_type()], [bundle_key_checks()]
bundle_datapackage <- function(con, record, release, format, tables, columns, license, citation,
                               files, relationships = NULL, key_checks = NULL,
                               meta_tables = list(), prefix = "bundle_", documents = NULL) {
  stopifnot(format %in% bundle_formats(), is.data.frame(tables), is.data.frame(columns),
            is.data.frame(files), all(c("table", "path", "bytes", "sha256") %in% names(files)))
  key  <- .s(record[["dataset_key"]]); v <- .s(release[["version"]])
  a    <- .bundle_attr(record)
  doi  <- .s(a[["doi"]])
  page <- paste0(CC_DATASET_PAGE_BASE, key, "/")
  rdoi <- .s(release[["doi"]])
  stamp <- .bundle_stamp(release[["release_date"]])
  if (is.null(key_checks)) key_checks <- bundle_key_checks(con, tables$table, relationships, prefix)
  kw <- as.character(unlist(record[["keywords"]])); kw <- kw[nzchar(kw)]
  src_url <- .s(record[["links"]][["data_source"]])

  resources <- lapply(tables$table, function(tb) {
    cl <- columns[columns$table == tb, , drop = FALSE]
    cc <- .bundle_csv_columns(con, tb, prefix)
    frac  <- stats::setNames(cc$fraction, cc$column_name)
    nulls <- stats::setNames(cc$has_null, cc$column_name)
    varies <- cl$column == "measurement_value" & cl$units == "see the units column"
    fields <- lapply(seq_len(nrow(cl)), function(i) {
      ft <- bundle_field_type(cl$type[i], format, fraction = isTRUE(frac[[cl$column[i]]]),
                              has_null = isTRUE(nulls[[cl$column[i]]]))
      desc <- .s(cl$description[i])
      if (varies[i]) desc <- trimws(paste(desc, "Units vary by row: see the `units` column."))
      unit <- if (varies[i]) "" else .s(cl$units[i])
      c(list(name = cl$column[i], type = ft$type, format = ft$format,
             description = desc %|e|% NULL, unit = unit %|e|% NULL),
        ft[setdiff(names(ft), c("type", "format"))])
    })
    pk <- key_checks[key_checks$kind == "primaryKey" & key_checks$written & key_checks$table == tb, , drop = FALSE]
    fk <- key_checks[key_checks$kind == "foreignKey" & key_checks$written & key_checks$table == tb, , drop = FALSE]
    schema <- list(
      fields = fields,
      missingValues = if (format == "csv") list("") else NULL,
      primaryKey = if (nrow(pk)) as.list(strsplit(pk$fields[1], ",", fixed = TRUE)[[1]]) else NULL,
      foreignKeys = if (nrow(fk)) lapply(seq_len(nrow(fk)), function(i) list(
        fields = list(fk$fields[i]),
        # a key into its own table names no resource (Table Schema v2)
        reference = c(if (fk$ref_table[i] != tb) list(resource = fk$ref_table[i]),
                      list(fields = list(fk$ref_fields[i]))))) else NULL)
    fl <- files[files$table == tb, , drop = FALSE]
    stopifnot("every bundle table has a written file" = nrow(fl) == 1)
    list(
      name = tb, path = fl$path, type = "table",
      description = .bundle_table_label(tb, meta_tables) %|e|% NULL,
      format = format, mediatype = .BUNDLE_MEDIATYPES[[format]],
      encoding = if (format == "csv") "utf-8" else NULL,
      # frictionless-py (5.21) streams a text file and checks these, but reads a Parquet file or
      # a workbook through pyarrow / openpyxl without counting bytes, and reports every declared
      # size as a mismatch ("actual is None"): declared for the CSV only (each zip's own sha256
      # is in the manifest)
      bytes = if (format == "csv") as.numeric(fl$bytes) else NULL,
      hash = if (format == "csv") paste0("sha256:", fl$sha256) else NULL,
      # Table Dialect v2's sheetName, and frictionless-py's own excel control (it reads no
      # sheetName and would otherwise open the README sheet): one sheet named twice
      dialect = if (format == "xlsx") list(sheetName = tb, excel = list(sheet = tb)) else NULL,
      schema = schema)
  })

  # README.md / METHODS.md as plain resources (no `type`: frictionless-py reads them as text and
  # checks their bytes and hash), after the tables so a reader that takes resources[[1]] gets data
  if (!is.null(documents) && nrow(documents)) {
    stopifnot(all(c("name", "path", "description", "bytes", "sha256") %in% names(documents)))
    resources <- c(resources, lapply(seq_len(nrow(documents)), function(i) list(
      name = documents$name[i], path = documents$path[i], description = documents$description[i],
      format = "md", mediatype = "text/markdown", encoding = "utf-8",
      bytes = as.numeric(documents$bytes[i]), hash = paste0("sha256:", documents$sha256[i]))))
  }

  dp <- list(
    `$schema`    = CC_DATAPACKAGE_PROFILE,
    name         = tolower(bundle_file_name(key, v, format, "")),
    id           = if (nzchar(doi)) paste0("https://doi.org/", doi) else page,
    title        = .s(record[["dataset_name"]]) %|e|% key,
    description  = trimws(.s(record[["description_md"]])) %|e|% NULL,
    homepage     = page,
    version      = v,
    created      = format(stamp, "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
    licenses     = .bundle_licenses(record, license),
    contributors = .bundle_contributors(record),
    sources      = c(list(list(title = sprintf("CalCOFI Integrated Database, release %s", v),
                               path = if (nzchar(rdoi)) paste0("https://doi.org/", rdoi) else
                                 sprintf("%s?v=%s", CC_DB_SCHEMA_URL, v),
                               version = v)),
                     if (nzchar(src_url)) list(list(title = sprintf("%s, as published by its provider",
                                                                     .s(record[["dataset_name"]]) %|e|% key),
                                                    path = src_url))),
    keywords     = if (length(kw)) as.list(kw) else NULL,
    citation     = list(dataset = citation$dataset_text %|e|% NULL, release = citation$release_text,
                        file = "CITATION.md"),
    resources    = resources)
  dp <- .compact(dp)
  attr(dp, "key_checks") <- key_checks
  dp
}

# the descriptor as written: fixed key order (the list's), two-space indent, a trailing newline
.datapackage_json <- function(dp) {
  attr(dp, "key_checks") <- NULL
  paste0(jsonlite::toJSON(dp, auto_unbox = TRUE, pretty = TRUE, null = "null", digits = NA), "\n")
}
