# Read CSV Files and Extract Metadata

Reads all CSV files in a directory, extracts metadata about tables and
fields, and writes this metadata to files for further processing.

## Usage

``` r
read_csv_metadata(dir_csv, dir_ingest, create_dirs = TRUE, guess_max = Inf)
```

## Arguments

- dir_csv:

  Directory containing CSV files

- dir_ingest:

  Directory to store metadata files

- create_dirs:

  Whether to create directories if they don't exist

- guess_max:

  rows readr reads to guess each column's type. The default, `Inf`,
  guesses from the whole file: with readr's own default (1,000 rows) a
  column blank until late in the file is read as logical and every value
  after the guess is lost. The CalCOFI bottle file (895,371 rows) lost
  pH1, pH2, DIC2, TA2 and the DIC comments, blank until row 797,208,
  this way until calcofi4db 4.45.0. A value that still does not parse as
  the guessed type stops the read, naming the file, column and row,
  rather than turning into NA.

## Value

A list with two data frames: tables and fields metadata

## Examples

``` r
if (FALSE) { # \dontrun{
csv_metadata <- read_csv_metadata(
  dir_csv = "/path/to/data/provider/dataset",
  dir_ingest = "/path/to/ingest/provider/dataset")
} # }
```
