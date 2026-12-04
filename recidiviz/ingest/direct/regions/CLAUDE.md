# Raw Data YAML Configs

Each state's `raw_data/` folder holds one YAML config per raw file the state
sends. The configs decide how files import, how dates parse, and which columns
test fixtures randomize. Tests catch some mistakes, such as
an external ID column that isn't marked `is_pii`. The rules below cover what
reviewers keep catching by hand.

For the file format, see `recidiviz/ingest/CLAUDE.md` and
`recidiviz/ingest/direct/raw_data/yaml_schema/schema.json`.

## Mark every sensitive column `is_pii: True`

When in doubt, mark it. Mark these:

- names, birthdates, addresses, phone and fax numbers, emails, SSNs and FBI
  numbers
- every ID column, including staff and user IDs, and IDs the same state marks
  as PII in another file
- free-text fields such as notes and comments, because they can name people

Ingest test fixture generation only randomizes columns marked `is_pii`, so a
missed flag can leave real values in committed fixtures.

## Give date columns a type and a parser

- A date or datetime column needs `field_type: datetime` and a
  `datetime_sql_parsers` entry whose format matches how the state's export
  writes values, including fractional seconds (`%E3S` vs `%E6S`).
- When a state changes its date format, add a parser and keep the old one.
  Historical files still use the old format and must reimport.
- List placeholder values such as `1900-01-01` or `(null)` under `null_values`.
  Only list values that appear in the data; a `SAFE.PARSE_DATETIME` parser
  already turns unparseable strings into NULL.
- When a column gains a parser, remove it from
  `recidiviz/ingest/direct/raw_data/datetime_sql_parser_exemptions.py`.

## Declare primary keys

List the columns that identify a row in `primary_key_cols`, or set
`no_valid_primary_keys: True` when no column does, rather than picking a column
that only looks unique, such as an email.

## Record column changes in `update_history`; don't delete columns

- When the state adds a column, add it with an `update_history` entry of
  `update_type: ADDITION`.
- When the state stops sending a column, keep the column and add an
  `update_type: DELETION` entry. Deleting the column from the config makes
  reimports of older files fail header validation.
- For a rename, use `update_type: RENAME` with `previous_value`.

Each `update_datetime` needs a timezone, such as `2026-01-30T00:00:00Z`.

## Document columns and code values

- Write a real description for every column. A "TODO" description counts as
  undocumented, and copy-pasted descriptions mislead.
- For code columns, list the codes under `known_values`, each with its meaning,
  instead of in the description, so a new code shows up as an unknown value.
  When the state adds a code, add it to `known_values` and to the ingest
  mapping that reads the column.
- Set `is_code_file: True` on lookup tables.
- Set `field_type: person_external_id` and `external_id_type` on columns that
  hold a person's ID.
- Quote values such as `"Yes"`, `"No"`, `"On"` and `"Off"`; unquoted, YAML
  reads them as booleans.

## Override file format defaults only when the file differs

A file that differs from the state's defaults in `us_xx_default.yaml` (for
example `us_nd_default.yaml`), such as
in separator, quoting, encoding, headers or `update_cadence`, needs those
settings on its own config.
