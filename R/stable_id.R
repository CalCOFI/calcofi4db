# stable_id.R — surrogate ids that mean the same row in every release ----------------------
#
# Until 4.42.0 assemble_core() renumbered obs_id (and obs_attribute_id, sample_measurement_id)
# with ROW_NUMBER() over the union of every dataset's shard, ordered by a sort that is not a
# total order. Two consequences, both measured on the promoted releases:
#
#  * any change to one dataset shifted the ids of every dataset after it: between v2026.11.12
#    and v2026.11.14, 14 of the 16 `obs` partitions whose content_hash changed differed ONLY in
#    obs_id, so unchanged data were re-uploaded and every published package of them rebuilt;
#  * ties in the sort let ids trade places between rows of one dataset from build to build, which
#    the release's column-wise signature cannot see (the id column holds the same set of values),
#    so freeze_plan() reused an older object: in v2026.11.14 the calcofi_bottle `obs` partition
#    (since v2026.11.04) and its `obs_env` partitions (since v2026.11.05 / v2026.11.14) give
#    different obs_ids to 8,813,087 of the same 11,135,334 rows.
#
# The id is now a pure function of the row's natural key: the md5 of the table name, the key
# columns (CC_STABLE_ID_KEYS) and an ordinal among rows that share that key (replicates), cut to
# 53 bits so it is exact in JavaScript and JSON. The same observation gets the same id whatever
# the row order, thread count, or other rows in the release.

#' Bits of a stable id
#'
#' 53: the largest integer JavaScript (DuckDB-WASM in the Explorer, db-query) and JSON
#' consumers hold exactly. At 36 million `obs` rows about 0.07 collisions are expected per
#' build, at 285 million `obs_ctd_full` rows about 4.5; [assign_stable_ids()] resolves each
#' deterministically and the release asserts uniqueness.
#' @export
#' @concept keys
CC_STABLE_ID_BITS <- 53L

#' The natural key that identifies a row of each id-bearing core table
#'
#' What an observation IS, independent of its value: for `obs` (and the supplemental
#' `obs_*_full` tables, which share its columns) the dataset, the sampling event, what was
#' measured, the taxon and life stage, and the depth span; for `obs_attribute` the same plus
#' the bin; for `sample_measurement` the event and the type. A value, quality flag, position or
#' date is not identity: correcting one keeps the id. Rows that share a key (replicates — DIC
#' has 514 such groups, phytoplankton 12,210) are told apart by an ordinal over their other
#' columns.
#'
#' @return Named list: table -> key column names.
#' @export
#' @concept keys
stable_id_keys <- function() list(
  obs                = c("dataset_key", "sample_key", "measurement_type", "taxon_key", "life_stage",
                         "depth_min_m", "depth_max_m"),
  obs_attribute      = c("dataset_key", "sample_key", "taxon_key", "life_stage", "measurement_type",
                         "bin_value", "bin_label"),
  sample_measurement = c("dataset_key", "sample_key", "measurement_type"))

#' The natural key of a table, if it carries a stable id
#' @param table table name; `obs_ctd_full`, `obs_mets_full` and any `obs_*_full` use `obs`'s key
#' @return Character vector, or NULL.
#' @export
#' @concept keys
stable_id_key_for <- function(table) {
  k <- stable_id_keys()
  if (table %in% names(k)) return(k[[table]])
  if (grepl("^obs_.+_full$", table)) return(k[["obs"]])
  NULL
}

# one column as text for the key: doubles in a fixed C format (DuckDB's own double-to-text is
# free to change between versions), NULL as a token no value takes
.stable_id_col_sql <- function(col, type, alias = NULL) {
  q <- paste0(if (!is.null(alias)) paste0(alias, ".") else "", '"', col, '"')
  v <- if (grepl("^(DOUBLE|FLOAT|REAL|DECIMAL)", toupper(type))) sprintf("printf('%%.17g', %s)", q) else
    sprintf("CAST(%s AS VARCHAR)", q)
  sprintf("COALESCE(%s, chr(0) || 'NULL')", v)
}

.stable_id_hash_sql <- function(expr, bits) sprintf("(md5_number_lower(%s) >> %d)::BIGINT", expr, 64L - bits)

#' Give every row of a table its stable surrogate id
#'
#' Replaces `id_col` by `md5(md5(table | key columns) # ordinal)` cut to `bits` bits. The ordinal
#' is 1 for a key no other row shares; rows sharing a key are numbered in the order of all
#' their other columns, so identical input in any order gets identical ids. A collision
#' (two different keys, one id) is resolved by re-hashing every row but the first (by key) with
#' a salt, until ids are unique — a pure function of the colliding rows.
#'
#' @param con a DuckDB connection holding `table`
#' @param table the table to rewrite (in place)
#' @param id_col the id column (created if absent, BIGINT)
#' @param key_cols the natural key ([stable_id_key_for()]); a key column the table lacks is
#'   an error
#' @param namespace text hashed in front of the key so different tables' ids are independent
#' @param bits id width ([CC_STABLE_ID_BITS])
#' @param ignore columns that must not order replicates (a helper row number)
#' @return (invisibly) a list: `n` rows, `n_dup_keys` key groups with more than one row,
#'   `n_collisions` ids that had to be re-salted.
#' @export
#' @concept keys
#' @importFrom DBI dbExecute dbGetQuery
assign_stable_ids <- function(con, table, id_col, key_cols = stable_id_key_for(table),
                              namespace = table, bits = CC_STABLE_ID_BITS, ignore = character()) {
  stopifnot(length(key_cols) > 0, bits >= 4, bits <= 63)
  d <- DBI::dbGetQuery(con, sprintf('DESCRIBE "%s"', table))
  miss <- setdiff(key_cols, d$column_name)
  if (length(miss)) stop("assign_stable_ids(): `", table, "` lacks key column(s) ",
                         paste(miss, collapse = ", "), call. = FALSE)
  others <- setdiff(d$column_name, c(id_col, key_cols, ignore))
  ty <- function(c) d$column_type[match(c, d$column_name)]
  key_sql <- paste0("'", gsub("'", "''", namespace), "' || chr(31) || ",
                    paste(mapply(.stable_id_col_sql, key_cols, ty(key_cols)), collapse = " || chr(31) || "))
  ord_by <- if (length(others))
    paste(mapply(function(c, t) paste(.stable_id_col_sql(c, t, "t"), "NULLS LAST"), others, ty(others)),
          collapse = ", ") else "1"
  temp <- isTRUE(DBI::dbGetQuery(con, sprintf(
    "SELECT any_value(temporary) AS t FROM duckdb_tables() WHERE table_name = '%s'", table))$t)
  # Streaming, so it fits beside a release's other tables: a row whose key no other row shares
  # (nearly all) gets its id computed inline from its own key; only the rows that need more —
  # replicates (an ordinal) and re-salted collisions — sit in a small override table joined on
  # rowid. The table is rewritten once, at the end. (A join of every row to a side table of
  # ids needed over 100 GB of memory and temp space on obs_ctd_full's 285 M rows.)
  H  <- function(h, o, salt = "") .stable_id_hash_sql(
    sprintf("CAST(%s AS VARCHAR) || '#' || CAST(%s AS VARCHAR)%s", h, o, salt), bits)
  hk <- sprintf("md5_number(%s)", key_sql)
  DBI::dbExecute(con, sprintf('CREATE OR REPLACE TEMP TABLE _sid_dup AS SELECT %s AS _h FROM "%s" GROUP BY 1 HAVING count(*) > 1',
                              hk, table))
  n_dup <- DBI::dbGetQuery(con, "SELECT count(*) AS n FROM _sid_dup")$n
  # the override table: replicates first, numbered by their other columns
  DBI::dbExecute(con, sprintf(
    'CREATE OR REPLACE TEMP TABLE _sid_x AS
     SELECT _r, _h, _o, %s AS _id FROM (
       SELECT t.rowid AS _r, %s AS _h, ROW_NUMBER() OVER (PARTITION BY %s ORDER BY %s) AS _o
       FROM "%s" t WHERE %s IN (SELECT _h FROM _sid_dup))',
    H("_h", "_o"), hk, hk, ord_by, table, hk))
  # every row's id once, narrow (row id, key digest, ordinal, id), so collisions are found and
  # resolved without hashing the table again
  DBI::dbExecute(con, sprintf(
    'CREATE OR REPLACE TEMP TABLE _sid_n AS
     SELECT t.rowid AS _r, %1$s AS _h, COALESCE(x._o, 1) AS _o, COALESCE(x._id, %2$s) AS _id
     FROM "%3$s" t LEFT JOIN _sid_x x ON t.rowid = x._r',
    hk, H(hk, 1), table))
  # collisions: keep the first (by key digest, ordinal) row of each id, re-salt the others, repeat
  n_coll <- 0
  for (salt in 1:20) {
    DBI::dbExecute(con, sprintf(
      "CREATE OR REPLACE TEMP TABLE _sid_c AS
       SELECT _r, _h, _o, %s AS _id FROM (
         SELECT *, ROW_NUMBER() OVER (PARTITION BY _id ORDER BY _h, _o) AS rk FROM _sid_n
         WHERE _id IN (SELECT _id FROM _sid_n GROUP BY _id HAVING count(*) > 1)) WHERE rk > 1",
      H("_h", "_o", sprintf(" || '~%d'", salt))))
    n <- DBI::dbGetQuery(con, "SELECT count(*) AS n FROM _sid_c")$n
    if (n == 0) break
    n_coll <- n_coll + n
    DBI::dbExecute(con, "UPDATE _sid_n SET _id = c._id FROM _sid_c c WHERE _sid_n._r = c._r")
    DBI::dbExecute(con, "DELETE FROM _sid_x WHERE _r IN (SELECT _r FROM _sid_c)")
    DBI::dbExecute(con, "INSERT INTO _sid_x SELECT _r, _h, _o, _id FROM _sid_c")
  }
  left <- DBI::dbGetQuery(con, "SELECT count(*) AS n FROM (SELECT _id FROM _sid_n GROUP BY 1 HAVING count(*) > 1)")$n
  if (left > 0) stop("assign_stable_ids(): ", left, " ids still collide in `", table, "`", call. = FALSE)
  DBI::dbExecute(con, "DROP TABLE _sid_n")
  # the one rewrite: the table keeps its column order, the id where it was (or first when new)
  idx <- sprintf("COALESCE(x._id, %s)", H(hk, 1))
  cols <- d$column_name
  sel <- if (id_col %in% cols) paste(ifelse(cols == id_col, paste0(idx, " AS \"", id_col, "\""),
                                            paste0('t."', cols, '"')), collapse = ", ") else
    paste0(idx, " AS \"", id_col, "\", ", paste0('t."', cols, '"', collapse = ", "))
  DBI::dbExecute(con, sprintf('CREATE OR REPLACE %s TABLE "%s" AS SELECT %s FROM "%s" t LEFT JOIN _sid_x x ON t.rowid = x._r',
                              if (temp) "TEMP" else "", table, sel, table))
  for (t in c("_sid_x", "_sid_c", "_sid_dup", "_sid_n")) DBI::dbExecute(con, sprintf("DROP TABLE IF EXISTS %s", t))
  n_all <- DBI::dbGetQuery(con, sprintf('SELECT count(*) AS n FROM "%s"', table))$n
  invisible(list(n = n_all, n_dup_keys = n_dup, n_collisions = n_coll))
}

#' Old id -> stable id, for the release where ids change
#'
#' The stable id is a function of a row's own columns, so the previous release's rows alone
#' give the crosswalk: each of its rows is assigned the id the new rule gives it.
#'
#' @param con a DuckDB connection
#' @param from_sql a `FROM` expression for the previous release's table (e.g. the catalog
#'   `obs` view over its objects)
#' @param table the table the ids belong to (`obs`, `obs_attribute`, `sample_measurement`)
#' @param id_col its id column
#' @param out the crosswalk table to write
#' @return (invisibly) the row count of `out`: `dataset_key`, `{id_col}_old`, `{id_col}`.
#' @export
#' @concept keys
stable_id_crosswalk <- function(con, from_sql, table = "obs", id_col = "obs_id",
                                out = paste0(table, "_id_crosswalk")) {
  cols <- setdiff(DBI::dbGetQuery(con, sprintf("DESCRIBE SELECT * FROM %s", from_sql))$column_name, id_col)
  qc <- paste0('"', cols, '"', collapse = ", ")
  # each previous row, numbered once, keeps its old id beside it; the new rule is applied to the
  # row without its old id, and the helper number never orders a replicate
  DBI::dbExecute(con, sprintf('CREATE OR REPLACE TABLE _sid_prev AS
    SELECT ROW_NUMBER() OVER () AS _rn, "%s" AS _old, %s FROM %s', id_col, qc, from_sql))
  DBI::dbExecute(con, sprintf('CREATE OR REPLACE TABLE _sid_new AS SELECT _rn, %s, NULL::BIGINT AS "%s" FROM _sid_prev',
                              qc, id_col))
  assign_stable_ids(con, "_sid_new", id_col, stable_id_key_for(table), namespace = table, ignore = "_rn")
  DBI::dbExecute(con, sprintf(
    'CREATE OR REPLACE TABLE "%s" AS SELECT p.dataset_key, p._old AS "%s_old", n."%s"
     FROM _sid_prev p JOIN _sid_new n USING (_rn) ORDER BY ALL', out, id_col, id_col))
  for (t in c("_sid_prev", "_sid_new")) DBI::dbExecute(con, sprintf("DROP TABLE IF EXISTS %s", t))
  invisible(DBI::dbGetQuery(con, sprintf('SELECT count(*) AS n FROM "%s"', out))$n)
}
