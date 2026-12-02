# git-profile - netbox-sync

## Deploy trigger

None. Merge to `main` deploys nothing.
NetBox pulls this repo as a git Data Source; the change goes live when the data source is re-synced in NetBox (manual sync or its schedule).

## Pre-push checks

None yet; the repo has no code or CI.
Once scripts exist: `ruff check .` and `ruff format --check .`.

## CI jobs

None.

## Deploy constraints

- Scripts must be idempotent and dry-run by default (commit only when the `commit` checkbox is set).
- Scripts never delete objects; they mark them `decommissioning` or `offline`.
- No secrets in the repo; credentials live in `/etc/netbox/sync.env` on the NetBox host (root:netbox, 0640).

## Post-merge checks

- Re-sync the data source in NetBox and confirm the script loads without an import error.

## Cross-repo hazards

- NetBox 4.7 custom-script API (`extras.scripts.Script`); a NetBox upgrade can break scripts.

## Board
Project number: none
Owner: none

## Repo quirks

- Rollback: revert the commit on `main`, then re-sync the data source in NetBox.
- Repo settings: auto-delete branches was not set at creation (token lacked admin); no branch protection, matching other ops repos.
