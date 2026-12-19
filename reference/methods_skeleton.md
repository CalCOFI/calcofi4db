# A first METHODS.md for a dataset, filled only from what its record already states

Writes the eight
[METHODS_SECTIONS](https://calcofi.io/calcofi4db/reference/METHODS_SECTIONS.md)
in order. A section is filled only from fields the dataset's descriptive
sidecar (`dataset_meta.yml`) already holds, each paragraph followed by
where it came from; every section with nothing on record holds
[METHODS_TODO](https://calcofi.io/calcofi4db/reference/METHODS_SECTIONS.md).
*Changes over time* keeps the placeholder even when an update cadence is
on record (a cadence is not a history of the method) unless `extra`
supplies that history. Extra paragraphs (`extra`, a named list by
section) are added after the record's, for facts a provider stated
elsewhere; each must name its source.

## Usage

``` r
methods_skeleton(
  dataset_key,
  meta = list(),
  dataset_name = NULL,
  extra = list(),
  sidecar = "dataset_meta.yml"
)
```

## Arguments

- dataset_key:

  the dataset's key

- meta:

  the dataset's `dataset_meta.yml` as a list

- dataset_name:

  the display name for the title (default: the key)

- extra:

  a named list: section name -\> character vector of paragraphs, each
  already ending with its source

- sidecar:

  the sidecar's path as cited in the text

## Value

Character, the Markdown text (ends with a newline).

## Details

Field → section: `abstract` (else `description`) and `notes_md` → *What
was measured*; `collection`, `sampling_description`, `study_extent` →
*How it was collected*; `methods_md`, `analysis`, `analysis_org` → *How
it was processed*; `quality_control_md` → *Quality control and flags*;
`maintenance` → *Changes over time*; `contact`, `creators` → *Who to
ask*; `references`, `citation_main`, `doi` → *References*.
