# CLAUDE.md

## Rules

These apply to **every task** without exception:

- **License headers**: Use the current year (e.g., `Copyright (C) 2026 Recidiviz, Inc.`) in new Python file headers. Look at recently created files for the correct format.
- **No test imports in production**: Never import from `recidiviz/tests/` outside of `recidiviz/tests/`. Test utilities and constants must stay in test code.
- **No obvious comments**: Don't add inline comments that explain things obvious from reading the code, or that are only meaningful in the current conversation context.
- **TODO format**: Reference GitHub issues as `TODO(#12345)` and Linear issues as `TODO(OBT-12345)` (any Linear team prefix works, e.g. `TODO(TN-12345)` — use the ticket's own team, don't convert it to OBT). The org has moved to Linear for issue tracking so use Linear ticket number if you have it. Use `TODO(XXXX)` as a placeholder before filing. This fails lint, forcing the task to be filed before merging. A closed issue doesn't necessarily mean the TODO was addressed.
- **Data privacy**: Never access data from Maine (`US_ME`) or California (`US_CA`). If a query might touch this data, flag it to the user and confirm before running.
- **normalized_state over state**: BigQuery views that read state entity data must read `normalized_state`, never `state`. The `state` dataset holds pre-normalization ingest output.
- **Migrations are immutable**: Never modify an existing Alembic migration file; always create a new migration. Local tests and CI pass on edited migrations, but staging and production apply migrations incrementally and will crash.
- **Keep shared code state-agnostic**: Don't add state-specific branches to state-agnostic views, validations, query builders or pipelines. Put the logic in the state's own view, config or delegate, or fix the data at ingest. When a fix is right for every state, make it for every state rather than one.
- **US_ID vs US_IX**: Idaho uses two state codes (`US_ID` and `US_IX`) that historically shared the same codebase and data infrastructure. If working in Idaho-related code, confirm with the user which state code applies before proceeding.
- **Worktree naming**: Name worktrees `<us_xx>_<feature_name>` (e.g. `us_nc_location_metadata`), prepending the state code of the state the work relates to. If the work spans multiple states or isn't state-specific, be flexible — just use a descriptive `<feature_name>`.
- **GitHub CLI**: Use `gh` for all GitHub operations (PRs, issues, etc.) — it has authenticated access to the private repo.
- **Python style**: Follow the Python style rules in `.claude/rules/python-style.md` (loaded below) whenever writing or modifying Python.
- **SQL style**: Before writing SQL, or code in any language that generates SQL, read the SQL style rules in `.claude/rules/sql-style.md`.

## Development Commands

### Environment Setup

- Use Python 3.11 with uv for dependency management
- First time setup: `./initial_setup.sh`
- Manual sync: `uv sync --all-extras` or `make uv-sync`
- Run commands with: `uv run <cmd>`
- Activate environment: `source .venv/bin/activate` or `make uv-shell`
- Common tasks available via Makefile: `make help`

### Python Testing

Tests live in `recidiviz/tests/` and mirror the source path. For example,
`recidiviz/big_query/big_query_view.py` is tested in
`recidiviz/tests/big_query/big_query_view.py`.

- Run a specific test file: `uv run pytest recidiviz/tests/path/to/test_file.py`
- Run all tests: `uv run pytest recidiviz` (slow — normally handled by CI)
- Test configuration in `setup.cfg` with coverage settings

### Code Quality

- Lint: `make pylint` (runs differential pylint on changed files; requires code to be committed, i.e. HEAD != main)
- Type checking: `uv run mypy recidiviz/path/to/changed/file.py` (run on specific files; full-repo mypy is slow)
- Security checking: `uv run bandit` (configured in `.bandit`)
- Auto-formatting: `black` and `isort` run automatically via pre-commit hooks

### Docker Development

- Build dev image: `make docker-build-dev`
- Admin panel: `make docker-admin`

### Querying Actual Data

The BigQuery (BQ) MCP server allows querying actual data. If no BQ MCP server
is configured locally, use the `bq` CLI.

See the **Data privacy** rule above — never query ME or CA data.

## Codebase Architecture

### Core Components

- **`recidiviz/`** - Main package with domain-specific modules:
  - **`admin_panel/`** - Administrative web interface
  - **`aggregated_metrics/`** - BQ view generation framework for aggregated metrics views
  - **`airflow/`** - Apache Airflow logic for orchestration deployed in Google Cloud Composer
  - **`calculator/`** - Stores query logic for many (but not all) BQ views
  - **`case_triage/`** - Case triage and pathways functionality
  - **`documents/`** - Document storage and LLM-based extraction
  - **`ingest/`** - Data ingestion configuration for different states/sources
  - **`persistence/`** - Database schemas, entities, and data access
  - **`pipelines/`** - Apache Beam data processing pipelines (see [Pipelines Documentation](./recidiviz/pipelines/CLAUDE.md))
    - **`ingest/`** - Ingest pipelines
      - **`activity/`** - Activity ingest pipeline
      - **`identity/`** - Identity ingest pipeline
    - **`metrics/`** - Metric computation pipelines
    - **`supplemental/`** - State-specific supplemental dataset pipelines
  - **`tools/`** - Scripts for local, CI, or Cloud Build use
  - **`validation/`** - Framework for validation and quality checks
  - **`workflows/`** - Workflow orchestration and ETL

### Key Patterns

- SQLAlchemy for database ORM (version pinned <2.0.0)
- Apache Beam for data processing pipelines
- Flask for web applications
- Google Cloud Platform integration throughout
- State-specific ingest configurations in `recidiviz/ingest/direct/regions/`

### Configuration

- Environment-specific settings managed via `recidiviz/utils/environment.py`
- Database migrations handled by Alembic
- Pre-commit hooks configured for code quality enforcement

## Additional Context

States are abbreviated as `US_XX`. `US_OZ` is the playground/demo state — it
has a real region directory and is not a unit-test placeholder. In unit tests,
use the fake codes (`US_XX`, `US_YY`, `US_WW`) when testing generic
functionality.

## Creature Comforts

**Make references clickable.** In chat, whenever you mention something the user might want to look up — a file, class, function, variable, BQ view, PR, issue, or commit — print it as a markdown link, not bare text, so the user can Cmd-click the link to open it directly.

- Local code: `[name](vscode://file/{absolute path}:{line})`. Include line when you know it. Link to the specific class/function definition, not just the file. If the user specifies a different IDE and URL scheme, use that instead.
- GitHub: link PR numbers, issue numbers, and commit hashes to their github.com URLs.

## Sub-module Documentation

- [Ingest Process](./recidiviz/ingest/CLAUDE.md)
- [Raw Data YAML Configs](./recidiviz/ingest/direct/regions/CLAUDE.md)
- [Pipelines](./recidiviz/pipelines/CLAUDE.md)
- [BigQuery Tooling](./recidiviz/big_query/CLAUDE.md)
- [Document Extraction](./recidiviz/NOT_FOR_PRODUCTION_USE/documents/CLAUDE.md)
- [Task Eligibility Spans](./recidiviz/task_eligibility/CLAUDE.md)
- [Classification](./recidiviz/calculator/query/state/views/classification/CLAUDE.md)
- [Aggregated Metrics](./recidiviz/aggregated_metrics/CLAUDE.md)
- [Observations](./recidiviz/observations/CLAUDE.md)
- [Deploy Tooling and Versioning](./recidiviz/tools/deploy/CLAUDE.md)
- [Research Notebooks](./recidiviz/research/notebooks/CLAUDE.md)

## Skills

Skills are invocable workflows. Repo-local ones are documented in
`.claude/skills/[skill_name]/SKILL.md`. Others are installed as plugins from the
shared [`Recidiviz/claude-skills`](https://github.com/Recidiviz/claude-skills)
marketplace, declared under `extraKnownMarketplaces` and `enabledPlugins` in
`.claude/settings.json`. Either way, available skills are listed in the system
prompt at session start.

**The `enabledPlugins` declaration does not install anything.** It only
activates a plugin that is already installed on your machine. Each developer
must install each declared plugin once per machine:

```
claude plugin install <name>@recidiviz --scope project
```

If a declared plugin is not installed, its skills and hooks silently do not
load. A session-start hook in this repo checks for this and prints the install
command for any plugin that is missing.

`create-pr` and `review-pr-comments` come from the shared marketplace and are
invoked with a plugin-namespaced name — `/create-pr:create-pr`, not `/create-pr`.
To opt out of one locally, set it to `false` under `enabledPlugins` in
`.claude/settings.local.json`. To install other shared skills just for yourself,
run `claude plugin install <name>@recidiviz`.

# Python Style Rules

Python style conventions that apply whenever writing or modifying Python code in
this repository:

- @.claude/rules/python-style.md

# Security Rules

Security patterns and anti-patterns that apply to all code in this repository:

- @.claude/rules/security.md

# Personal preferences

Each developer can maintain a personal local settings file at
`.claude/pulse-data-local-settings.md`. This file is gitignored and never
checked in. Use it for personal preferences, local paths, or any
machine-specific context you want Claude to have.

- @.claude/pulse-data-local-settings.md
