---
name: add-raw-data-configs
description: Write raw data config YAML files for new state raw data files (tables) in recidiviz/ingest/direct/regions/us_xx/raw_data/, test them, and open the PR. Use when the user asks to add, create, write, or make raw data configs, raw file configs, or raw data YAMLs for a state's files or tables, when a state sends new files that need configs, or when files in an ingest bucket are skipped because no config matches their file tag.
---

# Skill: Add Raw Data Configs

A raw data config is a YAML file that tells raw data import how to read one
file tag that a state sends us. Import blocks on a file whose config does not
match the data, so a config must match the real file exactly.

Read `recidiviz/ingest/direct/raw_data/yaml_schema/schema.json` before you
write a config. It lists every allowed field and the required fields.

**Data privacy.** Never read US_ME or US_CA data. Never copy row values into
the repo or the PR, and never commit a data file. **Never copy a raw data file
to this machine**, not even to the scratchpad or through a pipe: do not use
`gcloud storage cp`, `gcloud storage cat`, or a download. BigQuery reads the
file where it is in GCS, and only a summary comes back: counts, each column's
values or most common values, and value shapes. The profile script refuses
US_ME and US_CA buckets.

## Step 1: Learn the state's patterns

1. Read `recidiviz/ingest/direct/regions/us_xx/raw_data/us_xx_default.yaml`.
   Every file in the state inherits its settings.
2. Read one or two existing configs from the same state. Copy their
   conventions for descriptions, PII, datetime parsers, and `known_values`.

## Step 2: Profile the data in BigQuery

1. Look for the files in the state's ingest bucket, staging first:

   ```bash
   gcloud storage ls gs://recidiviz-staging-direct-ingest-state-us-xx/ | grep -i <table_name>
   ```

   The production bucket is `gs://recidiviz-123-direct-ingest-state-us-xx/`.
2. If the files are not in either bucket, ask the user where they are.
3. Profile each file with `profile_raw_data_file_in_bigquery`. BigQuery reads
   the file through a temporary external table, so no copy of the data goes to
   this machine or stays in BigQuery. The script prints the header, then one
   line for each column with its non-null and distinct counts. A column with at
   most 20 distinct values prints all of them, with counts. Another column
   prints its 5 most common values and its 5 most common value shapes
   (`99/99/9999`). Use the full value lists for `known_values`, and use the
   values and shapes for date parsers:

   ```bash
   uv run python -m recidiviz.tools.ingest.development.profile_raw_data_file_in_bigquery \
       --gcs-path gs://recidiviz-staging-direct-ingest-state-us-xx/<file> \
       --separator '|' \
       --encoding UTF-8 \
       --ignore-quotes False \
       --primary-key-columns <COL_A> <COL_B> \
       --write-table-definition <scratchpad>/<file_tag>_table_definition.json
   ```

   - Take `--separator`, `--encoding`, `--ignore-quotes`, and
     `--custom-line-terminator` from the state default. Type an escape
     sequence such as `\n` in single quotes (`'†\n'`); the script reads it as
     the character it means. When the state's files have no header row
     (`default_infer_columns_from_config: True`), add `--has-header-row False`.
   - You do not know the column names until the first run. Run the script
     without `--primary-key-columns` first, read the header, and then run it
     again with the primary key.
   - The first few lines of a file can show that a setting in the state
     default does not match the file, for example a file that uses commas
     where the default separator is `|`. The script prints only the header,
     so check that the header splits into sensible column names. If it does
     not, tell the user, and ask which separator the state will send.
4. **If the script exits with code 3, it found no line terminator** in the
   first 64 KiB of the file, and it printed nothing from the file. The
   terminator setting most likely does not match the file. Tell the user, and
   ask which terminator the state uses.
5. **If the script exits with code 2, BigQuery could not read the file.** The
   script prints the header (when it can find one) and the reason, such as a
   custom line terminator, an encoding that BigQuery does not read, or a row
   with the wrong number of fields. Then:
   - Tell the user that the file could not be loaded into BigQuery, and give
     the reason.
   - Do not try another way to read the data. Do not download the file.
   - If the script printed a header, you can still write a config from the
     header alone (Step 3). Tell the user that you did, and that the
     descriptions, `known_values`, date parsers, primary key, and
     relationships are not checked against the data.

   TODO(OBT-58477): Profile files that BigQuery cannot read directly, such
   as files with a custom line terminator, without copying data out of GCP.
6. For checks that need SQL, such as a join to a code table or a cardinality
   check for `table_relationships`, query the file through the table
   definition that the script wrote. The definition holds only the file's
   path, schema, and CSV settings:

   ```bash
   bq query --project_id=recidiviz-staging --nouse_legacy_sql \
       --external_table_definition=raw::<scratchpad>/<file_tag>_table_definition.json \
       'SELECT COUNT(*) FROM raw'
   ```

   - Select aggregates, such as counts and distinct values. Do not select
     whole rows: a config does not need them.
   - Each query reads the whole file again. That is cheap for most files.
   - BigQuery does not accept a correlated subquery against an external
     table. Use joins.
   - To compare with tables we already import, join to
     `us_xx_raw_data_up_to_date_views.<file_tag>_latest` in the same project.

## Step 3: Write the configs

Put each config at
`recidiviz/ingest/direct/regions/us_xx/raw_data/us_xx_<file_tag>.yaml`. The
first line must be the schema pragma:

```yaml
# yaml-language-server: $schema=./../../../raw_data/yaml_schema/schema.json
```

- Leave out settings that the state default already sets.
- Give each column a different description. A test fails on duplicates.
- When you infer a meaning from the data, say so in the description.
- When BigQuery could not read the file, write the config from the header
  alone, and say in the PR description that the config is not checked
  against the data.
- Set `is_pii: True` on person IDs, names, birth dates, and free text.
- Date parsers must match `^SAFE.PARSE_DATETIME(.*{col_name}.*)$`.
- Add `known_values` only when you can decode the values, and list every
  value that occurs. Import blocks on a value that is not in the list.
- A `TODO` needs a ticket, as in `TODO(OBT-12345)`, or lint fails. Look for
  an existing ticket first. If you cannot find one, offer to file one with
  the `create-pulse-data-issues` skill. Do not file it until the user
  says yes.

### Add `table_relationships`

Add a `table_relationships` entry for each column that refers to another
table that has a config. Look for these signs:

- A column name that ends in `ID` and that is the primary key of another
  table, such as `OFFSENTENCESID` refers to `offsentences`.
- A column that refers to a code table, such as a `...TYPEID` column.
- A description that you wrote as "Refers to `<table>.<column>`".

Add them even when the state's other configs have none. The relationships
tell people how to join the tables.

```yaml
table_relationships:
  - foreign_table: offsentences
    cardinality: MANY_TO_ONE
    join_logic:
      - offsentences.OFFSENTENCESID = sentrelations.OFFSENTENCESID
```

- Put a relationship between two tables in one config only. The loader
  adds the reverse relationship to the other table, and a test fails when
  both configs define it. Put it in the config of the table that holds the
  foreign key, which is usually the new table.
- `cardinality` goes from this table to `foreign_table`. Use
  `MANY_TO_ONE` when many rows of this table can match one row of the
  foreign table. Check it with a query on the table definition from Step 2,
  for example the number of rows for each key in the foreign table. If the
  cardinality is not confirmed, leave it out. The default is many-to-many.
- When one table refers to another table through two columns, add one
  entry for each column, such as a child ID column and a parent ID
  column.
- The foreign table must have a config. Do not add a relationship to a
  table that does not have a config yet. Tell the user about it instead.

## Step 4: Run the tests

```bash
uv run pytest -n 4 \
    recidiviz/tests/ingest/direct/raw_data/raw_file_configs_test.py \
    recidiviz/tests/ingest/direct/raw_data/documentation_exemptions_test.py \
    recidiviz/tests/ingest/direct/raw_data/datetime_sql_parser_exemptions_test.py \
    recidiviz/tests/ingest/direct/raw_data/raw_table_relationship_info_test.py \
    recidiviz/tests/ingest/direct/regions/direct_ingest_region_structure_test.py \
    recidiviz/tests/ingest/direct/types/raw_data_import_types_test.py \
    recidiviz/tests/ingest/direct/direct_ingest_regions_test.py
```

## Step 5: Offer a sandbox import

`recidiviz/tools/ingest/operations/import_raw_files_to_sandbox.py` imports
real files to a sandbox dataset with the configs in your checkout. Offer to
run it only for files that the profile script in Step 2 could read, and show
the exact command. **Do not run it until the user says yes.**

Do not offer it for a file that BigQuery could not read, such as a file with
a custom line terminator. The import converts such a file on this machine, so
the file's contents would pass through this machine's memory. Tell the user
that a config for such a file is not tested against the data.

```bash
uv run python -m recidiviz.tools.ingest.operations.import_raw_files_to_sandbox \
    --state-code US_XX \
    --sandbox-dataset-prefix <user's prefix> \
    --source-bucket recidiviz-staging-direct-ingest-state-us-xx \
    --file-tag-filter-regex "^(file_tag_a|file_tag_b)$"
```

`--file-tag-filter-regex` matches any part of a tag, so anchor it with
`^(...)$`.

## Step 6: Offer a PR

Ask the user if they want you to open a PR. If they say yes, open it with the
`create-pr:create-pr` skill.
