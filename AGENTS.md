# AGENTS.md

NetBox custom scripts that mirror Proxmox, UniFi, Tailscale and GCP into NetBox.
NetBox syncs this repo as a git Data Source; there is no deploy step.

## Rules

- Scripts live in `scripts/` as NetBox 4.7 custom scripts (`extras.scripts.Script`).
- Scripts must be idempotent: a second run with no source changes makes no changes.
- Scripts are dry-run by default. Commit changes only when the `commit` checkbox is set.
- Never delete objects. Mark them `decommissioning` or `offline` instead.
- Never write secrets to the repo. Credentials live on the NetBox host in `/etc/netbox/sync.env` (owner `root:netbox`, mode `0640`; the RQ worker runs as user `netbox`). Not under `/opt/netbox`: it is a versioned symlink, so files there are lost on upgrade.

## Change flow

- Branch and PR; never push to `main`.
- Merge does nothing until NetBox re-syncs the data source.
- Rollback: revert the commit, then re-sync the data source in NetBox.
