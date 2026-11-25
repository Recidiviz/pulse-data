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
the repo or the PR, and never commit a data file.

## Step 1: Learn the state's patterns

1. Read `recidiviz/ingest/direct/regions/us_xx/raw_data/us_xx_default.yaml`.
   Every file in the state inherits its settings.
2. Read one or two existing configs from the same state. Copy their
   conventions for descriptions, PII, datetime parsers, and `known_values`.

## Step 2: Read the data

1. Look for the files in the state's ingest bucket, staging first:

   ```bash
   gcloud storage ls gs://recidiviz-staging-direct-ingest-state-us-xx/ | grep -i <table_name>
   ```

   The production bucket is `gs://recidiviz-123-direct-ingest-state-us-xx/`.
2. If the files are not in either bucket, ask the user where they are.
3. Copy each file to your scratchpad directory, and read the first 2 KB to
   find the separator, the encoding, and the header:

   ```bash
   gcloud storage cp gs://recidiviz-staging-direct-ingest-state-us-xx/<file> <scratchpad>/
   head -c 2000 <scratchpad>/<file>
   ```

4. Profile the full file. The script prints one line per column, so the
   output stays short. It prints values only for small sets of repeated
   values, and value shapes (`99/99/9999`) for all other columns. Use the
   values for `known_values`, and use the shapes for date parsers:

   ```bash
   uv run python -m recidiviz.tools.ingest.development.profile_raw_data_file \
       --file-path <scratchpad>/<file> \
       --separator '|' \
       --encoding UTF-8 \
       --ignore-quotes False \
       --primary-key-columns <COL_A> <COL_B> \
       --hide-values-columns <name and free text columns>
   ```

   Take `--separator`, `--encoding`, `--ignore-quotes`, and
   `--custom-line-terminator` from the state default.

   When you finish, do not delete the copies yourself. Give the user the full
   path of each copy, and tell them to delete the files with iShredder.

5. For a large file, or for checks that need SQL (such as a join to a code
   table), BigQuery can help. **Ask the user before you upload anything, and
   show the exact command.** For a standard CSV file, use
   `recidiviz/tools/upload_local_file_to_bq.py`:

   ```bash
   uv run python -m recidiviz.tools.upload_local_file_to_bq \
       --project-id recidiviz-staging \
       --destination-table <user's scratch dataset>.<file_tag> \
       --local-filepath <scratchpad>/<file> \
       --separator '|' \
       --dry-run False
   ```

   That script fails on a custom line terminator, and on free text with
   quote characters that are not closed. For those files, use the sandbox
   import in Step 5, and query the sandbox tables.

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
  foreign table. Check it in the data. If the cardinality is not
  confirmed, leave it out. The default is many-to-many.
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
run it, and show the exact command. **Do not run it until the user says
yes.**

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
