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
