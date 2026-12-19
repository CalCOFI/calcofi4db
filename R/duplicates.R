# duplicate samples: pair an extra sample with the primary it duplicates, then average the
# pair's values where they agree -------------------------------------------------------------
#
# Written for the CalCOFI bottle database's RecInd 6 ("extra bottle, usually at a duplicate
# depth"). Rasmus Swalethorp (2026-12-09/10): "average duplicate (code 6) and primary bottles as
# long as the duplicate does not differ substantially from the primary"; a duplicate is one that
# closes "1 meter above or below the primary" (wave action); "if it's within the 90th percentile
# we keep the duplicate and average". The two helpers hold no dataset's codes: the notebook says
# which samples are primaries and which quality codes are bad.

#' Pair each duplicate sample with the primary it duplicates
#'
#' Within a group (a cast), every sample that is not a primary is paired with the **nearest
#' primary within `max_dz` metres** of depth. Ties go to the primary at the same depth first (it
#' is the nearest), then to the **shallower** primary, then to the smaller `sample_key`, so the
#' pairing never depends on row order. A duplicate with no primary within `max_dz` is kept in the
#' output with `primary_key` NULL (a *lone* duplicate), so a caller can count what is left out.
#'
#' @param con DuckDB connection.
#' @param samples_sql SQL yielding `sample_key`, `group_key`, `depth_m` and `is_primary`
#'   (BOOLEAN) by name; one row per sample.
#' @param max_dz the largest depth difference, in metres, between a duplicate and its primary
#'   (inclusive).
#' @param tbl output table, replaced: `dup_key`, `group_key`, `dup_depth_m`, `primary_key`,
#'   `primary_depth_m`, `dz` (primary depth minus duplicate depth; NULL when lone).
#' @return Invisibly, a one-row data frame: `n_dup`, `n_paired`, `n_lone`.
#' @examples
#' \dontrun{
#' pair_duplicate_samples(con, "
#'   SELECT bottle_id::VARCHAR AS sample_key, cast_id::VARCHAR AS group_key, depth_m,
#'          rec_ind IS DISTINCT FROM 6 AS is_primary
#'   FROM bottle WHERE rec_ind IS NULL OR rec_ind IN (3, 5, 6)")
#' }
#' @export
#' @concept transform
#' @importFrom DBI dbExecute dbGetQuery
#' @importFrom glue glue
pair_duplicate_samples <- function(con, samples_sql, max_dz = 1, tbl = "dup_pair") {
  stopifnot(is.character(samples_sql), length(samples_sql) == 1, nzchar(samples_sql),
            is.numeric(max_dz), length(max_dz) == 1, !is.na(max_dz), max_dz >= 0,
            is.character(tbl), length(tbl) == 1)
  DBI::dbExecute(con, glue::glue("
    CREATE OR REPLACE TABLE {tbl} AS
    WITH s AS (
      SELECT CAST(sample_key AS VARCHAR) AS sample_key, CAST(group_key AS VARCHAR) AS group_key,
             CAST(depth_m AS DOUBLE) AS depth_m, CAST(is_primary AS BOOLEAN) AS is_primary
      FROM ({samples_sql}) src),
    d AS (SELECT * FROM s WHERE NOT is_primary),
    p AS (SELECT * FROM s WHERE is_primary),
    cand AS (
      SELECT d.sample_key AS dup_key, d.group_key, d.depth_m AS dup_depth_m,
             p.sample_key AS primary_key, p.depth_m AS primary_depth_m,
             p.depth_m - d.depth_m AS dz,
             row_number() OVER (PARTITION BY d.sample_key
                                ORDER BY abs(p.depth_m - d.depth_m), p.depth_m, p.sample_key) AS rk
      FROM d JOIN p ON p.group_key = d.group_key
                   AND abs(p.depth_m - d.depth_m) <= {max_dz} + 1e-9)
    SELECT d.sample_key AS dup_key, d.group_key, d.depth_m AS dup_depth_m,
           c.primary_key, c.primary_depth_m, c.dz
    FROM d LEFT JOIN (SELECT * FROM cand WHERE rk = 1) c ON c.dup_key = d.sample_key
    ORDER BY d.group_key, d.depth_m, d.sample_key"))
  invisible(DBI::dbGetQuery(con, glue::glue("
    SELECT count(*)::INTEGER AS n_dup, count(primary_key)::INTEGER AS n_paired,
           (count(*) - count(primary_key))::INTEGER AS n_lone
    FROM {tbl}")))
}

#' Average each duplicate with its primary where the two agree
#'
#' Reads the pairs from [pair_duplicate_samples()] and the long values of both members, then per
#' pair and measurement type decides one `status`:
#'
#' - `flagged`: a member's quality flag is one `qual_ok_sql` rejects. **A flag outranks
#'   everything**: the pair is not averaged, the primary's value stands as it was (with its flag),
#'   and the pair is not counted towards the limit.
#' - `averaged`: both have a value, neither is flagged and `|duplicate - primary|` (rounded to
#'   `round_digits`) is at or within the type's limit.
#' - `beyond_limit`: both have a value, neither is flagged, the difference exceeds the limit:
#'   the primary alone.
#' - `primary_missing` / `duplicate_missing`: only one member has a value of the type; nothing
#'   is filled or averaged.
#' - `excluded_type`: a type in `types_exclude` (a coordinate such as a reported depth).
#' - `too_few_pairs`: both have an unflagged value, but the type has fewer than `min_pairs`
#'   such pairs, so no percentile can say what "substantially" means: the primary alone. (With
#'   one pair, the 90th percentile is that pair's own difference, so every pair would pass.)
#'
#' The **limit** of a type is the `prob` quantile (DuckDB `quantile_cont`, R's type 7) of the
#' rounded absolute differences over every pair of that type where both have an unflagged value,
#' computed from the data handed in. The published value of a primary with at least one
#' `averaged` pair is the mean of its own value and those duplicates' values.
#'
#' @param con DuckDB connection.
#' @param values_sql SQL yielding `dataset_key`, `sample_key`, `measurement_type`,
#'   `measurement_value`, `measurement_qual` by name, for the primaries and the duplicates.
#' @param qual_ok_sql the quality predicate over alias `v` (columns `dataset_key`,
#'   `measurement_qual`), e.g. `calcofi4r::cc_qual_ok_sql("v")`; passed in so this package never
#'   carries a second copy of it.
#' @param pair_tbl the pairs table written by [pair_duplicate_samples()].
#' @param prob the quantile of the pair differences that sets each type's limit.
#' @param types_exclude measurement types never averaged.
#' @param min_pairs the fewest unflagged pairs with both values a type needs for a limit.
#' @param round_digits decimal places the absolute difference is rounded to before the quantile
#'   and the comparison, so a difference the source records as 0.04 is not split by binary noise.
#' @param prefix prefix of the three output tables, replaced: `{prefix}value_pair` (one row per
#'   paired duplicate x type with a value on either side: the two values, `abs_diff`, `diff_limit`,
#'   `status`), `{prefix}limit` (per type: `n_pairs`, `diff_limit`, `max_diff`, and the count of each
#'   status) and `{prefix}mean` (per primary x type averaged: `primary_value`, `mean_value`,
#'   `n_averaged`, the bottles in the mean, the primary included).
#' @return Invisibly, the `{prefix}limit` table as a data frame.
#' @export
#' @concept transform
#' @importFrom DBI dbExecute dbGetQuery
#' @importFrom glue glue
average_duplicate_values <- function(con, values_sql, qual_ok_sql, pair_tbl = "dup_pair",
                                     prob = 0.9, types_exclude = character(0),
                                     min_pairs = 10L, round_digits = 6L, prefix = "dup_") {
  stopifnot(is.character(values_sql), length(values_sql) == 1, nzchar(values_sql),
            is.character(qual_ok_sql), length(qual_ok_sql) == 1, nzchar(qual_ok_sql),
            is.numeric(prob), length(prob) == 1, prob > 0, prob <= 1,
            is.character(types_exclude), !anyNA(types_exclude),
            is.numeric(min_pairs), length(min_pairs) == 1, min_pairs >= 1,
            is.numeric(round_digits), length(round_digits) == 1, round_digits >= 0,
            is.character(prefix), length(prefix) == 1)
  round_digits <- as.integer(round_digits)
  excl <- if (length(types_exclude))
    paste0("'", gsub("'", "''", types_exclude), "'", collapse = ", ") else "NULL"
  t_pair  <- paste0(prefix, "value_pair")
  t_limit <- paste0(prefix, "limit")
  t_mean  <- paste0(prefix, "mean")

  # the values of both members, one per sample x type (a second would make the mean ambiguous)
  DBI::dbExecute(con, glue::glue("
    CREATE OR REPLACE TEMP TABLE {prefix}v AS
    SELECT CAST(v.sample_key AS VARCHAR) AS sample_key, CAST(v.measurement_type AS VARCHAR) AS measurement_type,
           CAST(v.measurement_value AS DOUBLE) AS value,
           CAST(v.measurement_qual AS VARCHAR) AS qual, COALESCE({qual_ok_sql}, TRUE) AS ok
    FROM ({values_sql}) v
    WHERE v.measurement_value IS NOT NULL AND isfinite(v.measurement_value)
      AND v.sample_key IN (SELECT dup_key FROM {pair_tbl} WHERE primary_key IS NOT NULL
                           UNION SELECT primary_key FROM {pair_tbl} WHERE primary_key IS NOT NULL)"))
  n_dupv <- DBI::dbGetQuery(con, glue::glue("
    SELECT count(*) AS n FROM (SELECT sample_key, measurement_type FROM {prefix}v
                               GROUP BY 1, 2 HAVING count(*) > 1)"))$n
  if (n_dupv > 0) stop(n_dupv, " sample x measurement_type pair(s) carry more than one value; ",
                       "average_duplicate_values() needs one value per sample and type")

  # one row per paired duplicate x type with a value on either side
  DBI::dbExecute(con, glue::glue("
    CREATE OR REPLACE TABLE {t_pair} AS
    WITH pr AS (SELECT dup_key, primary_key FROM {pair_tbl} WHERE primary_key IS NOT NULL),
    k AS (
      SELECT pr.dup_key, pr.primary_key, v.measurement_type
        FROM pr JOIN {prefix}v v ON v.sample_key = pr.dup_key
      UNION
      SELECT pr.dup_key, pr.primary_key, v.measurement_type
        FROM pr JOIN {prefix}v v ON v.sample_key = pr.primary_key)
    SELECT k.dup_key, k.primary_key, k.measurement_type,
           vp.value AS primary_value, vp.qual AS primary_qual, vp.ok AS primary_ok,
           vd.value AS dup_value,     vd.qual AS dup_qual,     vd.ok AS dup_ok,
           round(abs(vd.value - vp.value), {round_digits}) AS abs_diff
    FROM k
    LEFT JOIN {prefix}v vp ON vp.sample_key = k.primary_key AND vp.measurement_type = k.measurement_type
    LEFT JOIN {prefix}v vd ON vd.sample_key = k.dup_key     AND vd.measurement_type = k.measurement_type"))

  # the limit per type, from the unflagged pairs that both have a value
  DBI::dbExecute(con, glue::glue("
    CREATE OR REPLACE TABLE {t_pair} AS
    WITH lim AS (
      SELECT measurement_type, quantile_cont(abs_diff, {prob}) AS lim
      FROM {t_pair}
      WHERE abs_diff IS NOT NULL AND primary_ok AND dup_ok
        AND measurement_type NOT IN ({excl})
      GROUP BY 1 HAVING count(*) >= {as.integer(min_pairs)})
    SELECT p.*, round(lim.lim, {round_digits}) AS diff_limit,
           CASE
             WHEN p.measurement_type IN ({excl})                     THEN 'excluded_type'
             WHEN NOT COALESCE(p.primary_ok, TRUE) OR NOT COALESCE(p.dup_ok, TRUE) THEN 'flagged'
             WHEN p.primary_value IS NULL                            THEN 'primary_missing'
             WHEN p.dup_value IS NULL                                THEN 'duplicate_missing'
             WHEN lim.lim IS NULL                                    THEN 'too_few_pairs'
             WHEN p.abs_diff <= round(lim.lim, {round_digits})       THEN 'averaged'
             ELSE 'beyond_limit' END AS status
    FROM {t_pair} p LEFT JOIN lim USING (measurement_type)
    ORDER BY p.measurement_type, p.primary_key, p.dup_key"))

  DBI::dbExecute(con, glue::glue("
    CREATE OR REPLACE TABLE {t_limit} AS
    SELECT measurement_type,
           count(*) FILTER (WHERE abs_diff IS NOT NULL AND status IN ('averaged', 'beyond_limit', 'too_few_pairs'))::INTEGER AS n_pairs,
           max(diff_limit) AS diff_limit,
           max(abs_diff) FILTER (WHERE status IN ('averaged', 'beyond_limit')) AS max_diff,
           count(*) FILTER (WHERE status = 'averaged')::INTEGER          AS n_averaged,
           count(*) FILTER (WHERE status = 'beyond_limit')::INTEGER      AS n_beyond_limit,
           count(*) FILTER (WHERE status = 'flagged')::INTEGER           AS n_flagged,
           count(*) FILTER (WHERE status = 'primary_missing')::INTEGER   AS n_primary_missing,
           count(*) FILTER (WHERE status = 'duplicate_missing')::INTEGER AS n_duplicate_missing,
           count(*) FILTER (WHERE status = 'excluded_type')::INTEGER     AS n_excluded_type,
           count(*) FILTER (WHERE status = 'too_few_pairs')::INTEGER     AS n_too_few_pairs
    FROM {t_pair} GROUP BY 1 ORDER BY 1"))

  # the mean per primary x type: its own value and every duplicate averaged with it
  DBI::dbExecute(con, glue::glue("
    CREATE OR REPLACE TABLE {t_mean} AS
    SELECT primary_key AS sample_key, measurement_type,
           any_value(primary_value) AS primary_value,
           (any_value(primary_value) + sum(dup_value)) / (count(*) + 1) AS mean_value,
           (count(*) + 1)::INTEGER AS n_averaged
    FROM {t_pair} WHERE status = 'averaged'
    GROUP BY 1, 2 ORDER BY 1, 2"))
  DBI::dbExecute(con, glue::glue("DROP TABLE IF EXISTS {prefix}v"))
  invisible(DBI::dbGetQuery(con, glue::glue("SELECT * FROM {t_limit} ORDER BY measurement_type")))
}
