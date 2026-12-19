# The Table Schema field type of a DuckDB column type

One rule per type, chosen so the value round-trips through the file a
bundle writes and the frictionless readers (R and Python) give back the
same type:

## Usage

``` r
bundle_field_type(type, format = "csv", fraction = FALSE, has_null = FALSE)
```

## Arguments

- type:

  a DuckDB column type, as `DESCRIBE` (and `columns.csv`) gives it

- format:

  the bundle format, one of
  [`bundle_formats()`](https://calcofi.io/calcofi4db/reference/bundle_formats.md)

- fraction:

  for a timestamp in a CSV: does the column hold a sub-second value

- has_null:

  for an integer in Parquet: does the column hold a NULL

## Value

A list: `type`, and where needed `format`, `trueValues`, `falseValues`.

## Details

- `TINYINT` … `HUGEINT` and the unsigned integers → `integer` (in
  Parquet, `number` for a column holding a NULL: frictionless-py 5.21
  reads it through pandas as float with NaN and does not see that NaN as
  missing);

- `DOUBLE`, `FLOAT`, `REAL`, `DECIMAL(p,s)` → `number` (`nan` / `inf`,
  which the CSV writer emits, are number values in Table Schema);

- `BOOLEAN` → `boolean`, in a CSV with `trueValues` `["true"]` and
  `falseValues` `["false"]`, the strings DuckDB writes;

- `DATE` → `date`; `TIME` → `time`;

- `TIMESTAMP` → `datetime`, in a CSV with the strptime `format` the
  writer emits: `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f` for a
  column holding a sub-second value (`fraction = TRUE`);
  `TIMESTAMP WITH TIME ZONE` → `datetime` written in UTC,
  `%Y-%m-%dT%H:%M:%SZ` (or `.%fZ`);

- `UUID` → `string` with `format: uuid` in a CSV or workbook; `any` in
  Parquet, whose UUID logical type pyarrow returns as a `uuid.UUID`
  object;

- `LIST` / `ARRAY` → `array` and `STRUCT` / `MAP` → `object` in Parquet,
  where the value keeps its structure; `string` in a CSV or workbook,
  whose cell holds DuckDB's text form (`[1, 2]`, `{'a': 1}`), which is
  not JSON;

- `VARCHAR` and anything else → `string`.

A Parquet or workbook cell carries its own type, so no `format` is given
there.

## See also

[`bundle_datapackage()`](https://calcofi.io/calcofi4db/reference/bundle_datapackage.md)
