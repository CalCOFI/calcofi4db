# T1 determinism: the same rows always produce the same bytes (single file and
# partitioned, with GEOMETRY and NULLs in the sort key), a shuffled input too, and
# a non-unique sort key is refused. T2 identity: content_hash ignores row order and
# provenance columns and reacts to a single changed value, per partition.
# Catalog/plan: objects, `since`, upload-vs-copy decisions, canonical paths.

rl_con <- function(env = parent.frame()) {
  con <- get_duckdb_con(":memory:")
  withr::defer(DBI::dbDisconnect(con, shutdown = TRUE), envir = env)
  load_duckdb_extension(con, "spatial")
  con
}

rl_fixture <- function(con, seed = 1) {
  set.seed(seed)
  n <- 5000
  d <- data.frame(
    obs_id = seq_len(n), dataset_key = sample(c("a_x", "b_y", "c_z"), n, TRUE),
    grid_key = sample(c("st10-ln80", "st20-ln80", NA), n, TRUE),
    depth_min_m = sample(c(0, 10, 50, NA), n, TRUE),
    measurement_type = sample(c("temperature", "salinity"), n, TRUE),
    datetime = as.POSIXct("2020-01-01", tz = "UTC") + sample(0:86400, n, TRUE),
    measurement_value = round(runif(n), 6),
    `_ingested_at` = as.POSIXct("2026-08-25", tz = "UTC"), check.names = FALSE)
  d <- d[sample(n), ]                           # shuffled insertion order
  DBI::dbWriteTable(con, "obs", d, overwrite = TRUE)
  DBI::dbWriteTable(con, "pts", data.frame(sample_key = sprintf("k%04d", sample(n)),
                                           lon = runif(n, -125, -117), lat = runif(n, 30, 38)),
                    overwrite = TRUE)
  DBI::dbExecute(con, "CREATE OR REPLACE TABLE sample AS
    SELECT sample_key, lon AS longitude, lat AS latitude, ST_Point(lon, lat) AS geom FROM pts")
  invisible(d)
}

ob <- release_sort_keys()$obs

test_that("export_release_parquet() is byte-stable, single file and partitioned, and across insertion order", {
  con <- rl_con(); rl_fixture(con, 1)
  d <- withr::local_tempdir()
  f1 <- export_release_parquet(con, "obs", file.path(d, "a.parquet"), ob$order_by)
  f2 <- export_release_parquet(con, "obs", file.path(d, "b.parquet"), ob$order_by)
  sha <- function(f) digest::digest(f, algo = "sha256", file = TRUE)
  expect_identical(sha(file.path(d, "a.parquet")), sha(file.path(d, "b.parquet")))
  expect_equal(f1$rel_path, "a.parquet")
  # provenance stripped
  cols <- DBI::dbGetQuery(con, glue::glue("DESCRIBE SELECT * FROM read_parquet('{file.path(d, 'a.parquet')}')"))$column_name
  expect_false("_ingested_at" %in% cols)
  # same rows inserted in a different order -> same bytes
  con2 <- rl_con(); rl_fixture(con2, 1)
  DBI::dbExecute(con2, "CREATE OR REPLACE TABLE obs AS SELECT * FROM obs ORDER BY random()")
  export_release_parquet(con2, "obs", file.path(d, "c.parquet"), ob$order_by)
  expect_identical(sha(file.path(d, "a.parquet")), sha(file.path(d, "c.parquet")))
  # partitioned: one file per partition, byte-stable tree
  p1 <- export_release_parquet(con, "obs", file.path(d, "p1"), ob$order_by, partition_by = "dataset_key")
  p2 <- export_release_parquet(con2, "obs", file.path(d, "p2"), ob$order_by, partition_by = "dataset_key")
  expect_equal(nrow(p1), 3)
  expect_setequal(p1$rel_path, c("p1/dataset_key=a_x/data_0.parquet", "p1/dataset_key=b_y/data_0.parquet",
                                 "p1/dataset_key=c_z/data_0.parquet"))
  tree <- function(files) vapply(sort(files), sha, "")
  expect_identical(unname(tree(file.path(d, p1$rel_path))), unname(tree(file.path(d, p2$rel_path))))
  # geometry column, byte-stable too
  export_release_parquet(con, "sample", file.path(d, "s1.parquet"), "sample_key")
  export_release_parquet(con2, "sample", file.path(d, "s2.parquet"), "sample_key")
  expect_identical(sha(file.path(d, "s1.parquet")), sha(file.path(d, "s2.parquet")))
  # a non-unique key is refused; a missing column is refused
  expect_error(export_release_parquet(con, "obs", file.path(d, "x.parquet"), "dataset_key"),
               "not a unique key")
  expect_error(export_release_parquet(con, "obs", file.path(d, "x.parquet"), "nope"), "no column")
  # threads restored
  expect_false(identical(DBI::dbGetQuery(con, "SELECT current_setting('threads') t")$t, "1"))
})

test_that("release_objects(): content_hash ignores order and provenance, per-partition hashes are local", {
  con <- rl_con(); rl_fixture(con, 2)
  d <- withr::local_tempdir()
  files <- export_release_parquet(con, "obs", file.path(d, "obs"), ob$order_by, partition_by = "dataset_key")
  o1 <- release_objects(con, "obs", d, files, "v2026.09.01", partition_by = "dataset_key")
  expect_equal(nrow(o1), 3)
  expect_setequal(o1$partition_value, c("a_x", "b_y", "c_z"))
  expect_true(all(nchar(o1$sha256) == 64), all(nchar(o1$content_hash) == 32))
  # reorder rows + bump provenance: same hashes
  DBI::dbExecute(con, "CREATE OR REPLACE TABLE obs AS SELECT * EXCLUDE (_ingested_at), TIMESTAMP '2030-01-01' AS _ingested_at FROM obs ORDER BY random()")
  files2 <- export_release_parquet(con, "obs", file.path(d, "obs2"), ob$order_by, partition_by = "dataset_key")
  o2 <- release_objects(con, "obs", d, files2, "v2026.09.02", partition_by = "dataset_key")
  expect_equal(o2$content_hash[order(o2$partition_value)], o1$content_hash[order(o1$partition_value)])
  expect_equal(o2$sha256[order(o2$partition_value)], o1$sha256[order(o1$partition_value)])
  # change one value in one partition: only that partition's hash moves
  DBI::dbExecute(con, "UPDATE obs SET measurement_value = measurement_value + 1 WHERE obs_id = (SELECT min(obs_id) FROM obs WHERE dataset_key = 'b_y')")
  files3 <- export_release_parquet(con, "obs", file.path(d, "obs3"), ob$order_by, partition_by = "dataset_key")
  o3 <- release_objects(con, "obs", d, files3, "v2026.09.03", partition_by = "dataset_key")
  ch <- function(o, pv) o$content_hash[o$partition_value == pv]
  expect_equal(ch(o3, "a_x"), ch(o1, "a_x")); expect_equal(ch(o3, "c_z"), ch(o1, "c_z"))
  expect_false(ch(o3, "b_y") == ch(o1, "b_y"))
  # single-file table
  fs <- export_release_parquet(con, "sample", file.path(d, "sample.parquet"), "sample_key")
  os <- release_objects(con, "sample", d, fs, "v2026.09.01")
  expect_equal(nrow(os), 1); expect_true(is.na(os$partition_by))
})

test_that("release_objects(): a NULL partition value gets its own hash (obs_bottle_full, v2026.12.07)", {
  # 352 bottles of 1962-1983 have no cruise_key; partitioned by cruise_key their rows
  # sit under __HIVE_DEFAULT_PARTITION__, and the lookup by path value failed
  con <- rl_con(); rl_fixture(con, 3)
  DBI::dbExecute(con, "UPDATE obs SET dataset_key = NULL WHERE dataset_key = 'c_z'")
  d <- withr::local_tempdir()
  files <- export_release_parquet(con, "obs", file.path(d, "obs"), ob$order_by, partition_by = "dataset_key")
  o <- release_objects(con, "obs", d, files, "v2026.12.07", partition_by = "dataset_key")
  expect_equal(nrow(o), 3)
  expect_setequal(o$partition_value, c("a_x", "b_y", "__HIVE_DEFAULT_PARTITION__"))
  expect_false(anyNA(o$content_hash))
  expect_equal(length(unique(o$content_hash)), 3)
  # the hash is the NULL rows' own: change one of them and only it moves
  DBI::dbExecute(con, "UPDATE obs SET measurement_value = measurement_value + 1
    WHERE obs_id = (SELECT min(obs_id) FROM obs WHERE dataset_key IS NULL)")
  files2 <- export_release_parquet(con, "obs", file.path(d, "obs2"), ob$order_by, partition_by = "dataset_key")
  o2 <- release_objects(con, "obs", d, files2, "v2026.12.08", partition_by = "dataset_key")
  ch <- function(o, pv) o$content_hash[o$partition_value == pv]
  expect_equal(ch(o2, "a_x"), ch(o, "a_x"))
  expect_false(ch(o2, "__HIVE_DEFAULT_PARTITION__") == ch(o, "__HIVE_DEFAULT_PARTITION__"))
  # a canonical path for it reads back as NULL through hive partitioning
  expect_match(canonical_path("obs", ch(o, "__HIVE_DEFAULT_PARTITION__"), "dataset_key",
                              "__HIVE_DEFAULT_PARTITION__"), "dataset_key=__HIVE_DEFAULT_PARTITION__/")
  # a value in the files that the table lacks is named, not a subscript error
  sigs <- calcofi4db:::.partition_content_hashes(con, "obs", "dataset_key")
  expect_true(is.na(calcofi4db:::.partition_sig(sigs, "nope")))
})

test_that("freeze_plan() + build_release_catalog(): since is inherited, unchanged objects are copied/exist", {
  con <- rl_con(); rl_fixture(con, 3)
  d <- withr::local_tempdir()
  files <- export_release_parquet(con, "obs", file.path(d, "obs"), ob$order_by, partition_by = "dataset_key")
  fs    <- export_release_parquet(con, "sample", file.path(d, "sample.parquet"), "sample_key")
  tables_df <- data.frame(name = c("obs", "sample"), rows = c(5000, 5000),
                          partitioned = c(TRUE, FALSE), supplemental = FALSE)
  # release 1: nothing before it -> everything uploads, since = v1
  o1 <- rbind(release_objects(con, "obs", d, files, "v1", "dataset_key"),
              release_objects(con, "sample", d, fs, "v1"))
  p1 <- freeze_plan(o1, NULL, "v1", "compat")
  expect_true(all(p1$action == "upload"))
  expect_equal(p1$path[p1$table == "sample"], "ducklake/releases/v1/parquet/sample.parquet")
  cat1 <- build_release_catalog("v1", tables_df, p1, "compat", "2026-09-01")
  # round-trip through JSON as consumers see it
  j <- jsonlite::fromJSON(jsonlite::toJSON(cat1, auto_unbox = TRUE), simplifyVector = TRUE)
  expect_equal(j$tables$name, c("obs", "sample"))
  expect_equal(nrow(j$tables$objects[[1]]), 3)
  expect_true(all(j$tables$objects[[1]]$since == "v1"))
  expect_equal(j$total_size, sum(p1$bytes))
  # release 2: one partition changed -> that one uploads, the rest COPY from v1 with since = v1
  DBI::dbExecute(con, "UPDATE obs SET measurement_value = 0 WHERE dataset_key = 'c_z'")
  files2 <- export_release_parquet(con, "obs", file.path(d, "obs_2"), ob$order_by, partition_by = "dataset_key")
  o2 <- rbind(release_objects(con, "obs", d, files2, "v2", "dataset_key", prev_catalog = j),
              release_objects(con, "sample", d, fs, "v2", prev_catalog = j))
  p2 <- freeze_plan(o2, j, "v2", "compat")
  expect_equal(p2$action[p2$partition_value %in% "c_z"], "upload")
  expect_equal(p2$since[p2$partition_value %in% "c_z"], "v2")
  expect_true(all(p2$action[!p2$partition_value %in% "c_z"] == "copy"))
  expect_true(all(p2$since[!p2$partition_value %in% "c_z"] == "v1"))
  expect_equal(p2$source[p2$table == "sample"], "ducklake/releases/v1/parquet/sample.parquet")
  expect_equal(p2$path[p2$table == "sample"], "ducklake/releases/v2/parquet/sample.parquet")
  # a copied object is the PREVIOUS release's bytes: the plan and the catalog describe that object,
  # not the local re-export (row-identical, not byte-identical) — regression for v2026.09.04's 173
  # size/sha256 mismatches. Simulate a byte-different re-export of an unchanged partition.
  o2b <- o2; i_ax <- which(o2b$partition_value %in% "a_x")
  o2b$sha256[i_ax] <- strrep("f", 64); o2b$bytes[i_ax] <- o2b$bytes[i_ax] + 7
  p2b <- freeze_plan(o2b, j, "v2", "compat")
  prev_ax <- j$tables$objects[[1]][j$tables$objects[[1]]$partition_value == "a_x", ]
  expect_equal(p2b$action[i_ax], "copy")
  expect_equal(p2b$sha256[i_ax], prev_ax$sha256)
  expect_equal(p2b$bytes[i_ax],  prev_ax$bytes)
  expect_equal(p2b$sha256_local[i_ax], strrep("f", 64))
  cat2b <- build_release_catalog("v2", tables_df, p2b, "compat", "2026-09-02")
  obj_ax <- Filter(function(o) identical(o$partition_value, "a_x"), cat2b$tables[[1]]$objects)[[1]]
  expect_equal(obj_ax$sha256, prev_ax$sha256)
  expect_equal(obj_ax$bytes,  prev_ax$bytes)
  # the uploaded (changed) partition keeps its own local values
  i_cz <- which(p2b$partition_value %in% "c_z")
  expect_equal(p2b$sha256[i_cz], p2b$sha256_local[i_cz])
  # canonical layout: paths are content-addressed, compat_path kept, catalog says so
  p3 <- freeze_plan(o2, j, "v2", "canonical")
  expect_match(p3$path[p3$table == "sample"], "^ducklake/tables/sample/[0-9a-f]{24}/sample\\.parquet$")
  expect_match(p3$path[p3$partition_value %in% "a_x"], "^ducklake/tables/obs/dataset_key=a_x/[0-9a-f]{24}/data_0\\.parquet$")
  expect_true(all(p3$action == "upload"))   # previous release was compat-layout: nothing canonical exists yet
  cat3 <- build_release_catalog("v2", tables_df, p3, "canonical")
  expect_equal(cat3$layout, "canonical")
  expect_equal(cat3$tables[[2]]$compat_path, "ducklake/releases/v2/parquet/sample.parquet")
  # a partitioned table's compat_path is its hive DIRECTORY, and each object
  # records its own legacy path (partition file) — regression: it was derived
  # from the first object, yielding the partition's own directory
  expect_equal(cat3$tables[[1]]$compat_path, "ducklake/releases/v2/parquet/obs/")
  expect_equal(cat3$tables[[1]]$objects[[1]]$compat_path,
               glue::glue("ducklake/releases/v2/parquet/obs/dataset_key={cat3$tables[[1]]$objects[[1]]$partition_value}/data_0.parquet"))
  expect_equal(cat3$tables[[2]]$objects[[1]]$compat_path, "ducklake/releases/v2/parquet/sample.parquet")
  expect_null(cat1$tables[[2]]$objects[[1]]$compat_path)   # compat layout: path IS the legacy path
  # release 3 on canonical after release 2 on canonical: unchanged objects `exist`
  j3 <- jsonlite::fromJSON(jsonlite::toJSON(cat3, auto_unbox = TRUE), simplifyVector = TRUE)
  o4 <- rbind(release_objects(con, "obs", d, files2, "v3", "dataset_key", prev_catalog = j3),
              release_objects(con, "sample", d, fs, "v3", prev_catalog = j3))
  p4 <- freeze_plan(o4, j3, "v3", "canonical")
  expect_true(all(p4$action == "exists"))
  expect_true(all(p4$since %in% c("v1", "v2")))
  expect_equal(canonical_path("t", strrep("a", 40)), "ducklake/tables/t/aaaaaaaaaaaaaaaaaaaaaaaa/t.parquet")
  # dry-run upload prints, touches nothing
  expect_message(upload_release_objects(p4, d, "calcofi-db", dry_run = TRUE), "release objects")
})

test_that("build_release_catalog() carries the obs view and deprecates obs only when the pair ships (D-S1)", {
  con <- rl_con(); rl_fixture(con, 4)
  d <- withr::local_tempdir()
  # stand-ins: the pair as two tiny single-file tables, obs as the partitioned table of the fixture
  DBI::dbExecute(con, "CREATE TABLE obs_bio AS SELECT obs_id, measurement_value AS value FROM obs LIMIT 10")
  DBI::dbExecute(con, "CREATE TABLE obs_env AS SELECT obs_id, measurement_value AS value FROM obs LIMIT 10 OFFSET 10")
  files <- export_release_parquet(con, "obs", file.path(d, "obs"), ob$order_by, partition_by = "dataset_key")
  fb <- export_release_parquet(con, "obs_bio", file.path(d, "obs_bio.parquet"), "obs_id")
  fe <- export_release_parquet(con, "obs_env", file.path(d, "obs_env.parquet"), "obs_id")
  objs <- rbind(release_objects(con, "obs", d, files, "v1", "dataset_key"),
                release_objects(con, "obs_bio", d, fb, "v1"),
                release_objects(con, "obs_env", d, fe, "v1"))
  tables_df <- data.frame(name = c("obs", "obs_bio", "obs_env"), rows = c(5000, 10, 10),
                          partitioned = c(TRUE, FALSE, FALSE), supplemental = FALSE)
  p <- freeze_plan(objs, NULL, "v1", "canonical")
  cat_ <- build_release_catalog("v1", tables_df, p, "canonical", "2026-09-03")
  # the view rides in the catalog with its {{tokens}}; obs is deprecated, still with its objects
  expect_equal(names(cat_$views), "obs")
  expect_equal(cat_$views$obs, obs_view_sql())
  expect_equal(release_view_tables(cat_$views$obs), c("obs_bio", "obs_env"))
  o <- cat_$tables[[1]]
  expect_equal(o$name, "obs"); expect_true(o$deprecated)
  expect_equal(as.character(o$replaced_by), c("obs_bio", "obs_env")); expect_equal(o$removed_in, "next")
  expect_equal(length(o$objects), 3)
  expect_null(cat_$tables[[2]]$deprecated)
  # round-trip: replaced_by is a JSON array, views a map, and both survive simplifyVector
  j <- jsonlite::toJSON(cat_, auto_unbox = TRUE)
  expect_match(as.character(j), '"replaced_by":\\["obs_bio","obs_env"\\]')
  expect_match(as.character(j), '"views":\\{"obs":"SELECT obs_id')
  s <- jsonlite::fromJSON(j, simplifyVector = TRUE)
  expect_equal(s$views$obs, obs_view_sql()); expect_equal(s$tables$deprecated, c(TRUE, NA, NA))
  expect_equal(s$tables$replaced_by[[1]], c("obs_bio", "obs_env"))
  # .catalog_objects() (the reuse ledger) is untouched by the new keys
  expect_equal(nrow(.catalog_objects(s)), 5)
  # a registry entry pinning the removal version
  cat2 <- build_release_catalog("v1", tables_df, p, "canonical", "2026-09-03",
                                views = release_views(removed_in = "v2026.10.01"))
  expect_equal(cat2$tables[[1]]$removed_in, "v2026.10.01")
  # without the pair there is no view and obs is not deprecated; without views, no key at all
  cat3 <- build_release_catalog("v1", tables_df[1, ], p[p$table == "obs", ], "canonical", "2026-09-03")
  expect_null(cat3$views); expect_null(cat3$tables[[1]]$deprecated)
  expect_false("views" %in% names(build_release_catalog("v1", tables_df, p, "canonical", "2026-09-03", views = list())))
  # a view whose replaced table is absent (the release after the deprecation window) still ships the view
  cat4 <- build_release_catalog("v1", tables_df[-1, ], p[p$table != "obs", ], "canonical", "2026-09-03")
  expect_equal(names(cat4$views), "obs"); expect_equal(vapply(cat4$tables, `[[`, "", "name"), c("obs_bio", "obs_env"))
})

test_that("thin_plan() keeps consolidated + newest two, retires the rest to the next kept version", {
  vs <- c("v2026.03.14", "v2026.04.08", "v2026.05.14", "v2026.05.15", "v2026.06.07",
          "v2026.06.26", "v2026.08.11", "v2026.08.14", "v2026.08.25")
  versions <- lapply(vs, function(v) list(version = v))
  versions[[1]]$retired <- list(to = "v2026.04.08")
  p <- thin_plan(versions, latest = "v2026.08.25",
                 consolidated = c("v2026.04.08", "v2026.05.14", "v2026.06.26", "v2026.08.14", "v2026.08.25"))
  expect_equal(p$version[!p$keep], c("v2026.08.11", "v2026.06.07", "v2026.05.15"))
  expect_equal(p$to[!p$keep], c("v2026.08.14", "v2026.06.26", "v2026.06.26"))
  expect_equal(p$reason[p$version == "v2026.03.14"], "already retired")
  expect_true(all(is.na(p$to[p$keep])))
  # promoted + predecessor are kept even when not consolidated
  p2 <- thin_plan(versions, latest = "v2026.08.25", consolidated = character())
  expect_equal(p2$version[p2$keep & p2$reason != "already retired"], c("v2026.08.25", "v2026.08.14"))
  # a version newer than the promoted one (built, not yet promoted) is never thinned
  p3 <- thin_plan(versions, latest = "v2026.08.14", consolidated = character())
  expect_equal(p3$reason[p3$version == "v2026.08.25"], "newer than promoted (unpromoted candidate)")
  expect_equal(p3$version[p3$keep & p3$reason == "promoted or predecessor"], c("v2026.08.14", "v2026.08.11"))
})

test_that("fish (swfsc_ichthyo's own table) is a keyed, sortable released table", {
  # without a PK the deterministic export refuses to write it (release_sort_keys)
  r <- core_relationships(c("fish", "sample", "taxon"))
  expect_identical(r$primary_keys$fish, c("sample_key", "species_id"))
  fk <- Filter(function(e) e$table == "fish", r$foreign_keys)
  expect_setequal(vapply(fk, `[[`, "", "ref_table"), c("sample", "taxon"))
  expect_identical(release_sort_keys()$fish,
                   list(partition_by = NULL, order_by = c("sample_key", "species_id")))
  # an edge is kept only when both ends ship
  expect_length(Filter(function(e) e$table == "fish", core_relationships("fish")$foreign_keys), 0)
})

test_that("ichthyo_net (swfsc_ichthyo's net side + tow number table) is a keyed, sortable released table", {
  # one row per net, keyed by the net's sample_key, with an FK to sample only
  # (net_uuid / tow_uuid are the provider's ids, not FKs)
  r <- core_relationships(c("ichthyo_net", "sample", "taxon"))
  expect_identical(r$primary_keys$ichthyo_net, "sample_key")
  fk <- Filter(function(e) e$table == "ichthyo_net", r$foreign_keys)
  expect_length(fk, 1L)
  expect_identical(fk[[1]]$column, "sample_key")
  expect_identical(fk[[1]]$ref_table, "sample")
  expect_identical(fk[[1]]$ref_column, "sample_key")
  # without a PK the deterministic export refuses to write it (release_sort_keys)
  expect_identical(release_sort_keys()$ichthyo_net,
                   list(partition_by = NULL, order_by = "sample_key"))
  # an edge is kept only when both ends ship
  expect_length(Filter(function(e) e$table == "ichthyo_net",
                       core_relationships("ichthyo_net")$foreign_keys), 0)
})

test_that("calcofi_2022-edna's edna_library (finding 31) is a keyed, sortable released table", {
  # one row per sequencing library, with a single FK, to sample (the water filter)
  r <- core_relationships(c("edna_library", "sample"))
  expect_identical(r$primary_keys$edna_library, "library_id")
  fk <- Filter(function(e) e$table == "edna_library", r$foreign_keys)
  expect_length(fk, 1L)
  expect_identical(fk[[1]]$column, "sample_key")
  expect_identical(fk[[1]]$ref_table, "sample")
  expect_identical(release_sort_keys()$edna_library,
                   list(partition_by = NULL, order_by = "library_id"))
})

test_that("obs_bottle_full is keyed and partitioned like the other supplemental tables", {
  sk <- release_sort_keys()
  expect_identical(sk$obs_bottle_full$partition_by, "cruise_key")
  expect_identical(sk$obs_bottle_full$order_by, sk$obs_ctd_full$order_by)
  expect_identical(core_relationships("obs_bottle_full")$primary_keys$obs_bottle_full, "obs_id")
  expect_identical(eval(formals(check_id_blocks)$tables)[["obs_bottle_full"]], "obs_id")
})
