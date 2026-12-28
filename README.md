# netbox-sync

NetBox custom scripts that mirror our infrastructure sources into NetBox on a schedule.
NetBox pulls this repo as a git Data Source and runs the scripts in `scripts/`.

## Sources

- Proxmox VE API
- UniFi Network local API
- Tailscale API
- GCP Cloud Asset Inventory

Credentials live on the NetBox host in `/etc/netbox/sync.env` (owner `root:netbox`, mode `0640`; the RQ worker runs as user `netbox`), never in this repo.
Do not put them under `/opt/netbox`: it is a versioned symlink, so files there are lost on upgrade.

## Airflow DAGs (CT 119)

`dags/` holds the Airflow DAGs deployed on Airflow CT 119 (`/opt/airflow/dags/`). They are not NetBox custom scripts.

- `dags/homelab_hw_fw_netbox_sync.py` — weekly (Sundays 09:00 UTC / 03:00 CT). Inventories Proxmox hardware, firmware, OS, guests, and stored images, then updates NetBox only when something changed. Triggers `homelab_firmware_update_watch`.
- `dags/homelab_firmware_update_watch.py` — triggered by the sync DAG. Reads NetBox, checks online firmware/OS sources, and POSTs a signed report to the Tera webhook.

Credentials are Airflow Variables, never committed: `netbox_api_url`, `netbox_api_token`, `pve_api_url`, `pve_token_id`, `pve_token_secret`, `tera_webhook_url`, `tera_webhook_secret`.

