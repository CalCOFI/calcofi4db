# Copy many objects to GCS, several at a time, and check that each arrived

One `gcloud storage cp` per pair, `workers` of them at once: a release's
~1,100 copies took about an hour one after another. The destinations are
then listed; one that is missing, or whose size is not `bytes`, is
copied once more, and the function stops, naming them, if any is still
wrong.

## Usage

``` r
gcs_copy_many(
  from,
  to,
  bytes = NULL,
  workers = 8L,
  dry_run = FALSE,
  copy = .gcs_copy_pool,
  sizes = .gcs_sizes
)
```

## Arguments

- from:

  source paths (local or `gs://`).

- to:

  `gs://` destinations, one per source.

- bytes:

  expected size of each destination, or NULL to check presence only.

- workers:

  copies running at once.

- dry_run:

  print what would be copied, touch nothing.

- copy, sizes:

  the copy and the listing, replaceable in tests:
  `copy(from, to, workers)`, and `sizes(to)` returning each
  destination's size or NA.

## Value

Invisibly, the number of objects copied.
