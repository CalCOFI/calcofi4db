# Publish the files every release shares

The STAC catalog, `versions.json` and `RELEASES.md` are read whatever
`latest.txt` says, so they must not describe a release that has not
passed its tests. `test_release.qmd` calls this right after
[`promote_release()`](https://calcofi.io/calcofi4db/reference/promote_release.md);
a staging run, with its own copies, calls it from
`release_database.qmd`. The STAC prefix is regenerated whole, so objects
the build no longer has are removed from it.

## Usage

``` r
publish_release_shared(
  dir_stac,
  versions_json,
  releases_md,
  bucket = "calcofi-db",
  prefix = "ducklake/releases",
  stac_prefix = "stac"
)
```

## Arguments

- dir_stac:

  the built STAC tree (must hold `catalog.json`)

- versions_json, releases_md:

  local paths of the two files

- bucket, prefix:

  bucket and releases prefix

- stac_prefix:

  `stac`, or `stac-staging` for a staging run; a staging release prefix
  with the public `stac` is refused

## Value

invisibly, the `gs://` URLs written
