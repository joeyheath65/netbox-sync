# netbox-sync

NetBox custom scripts that mirror our infrastructure sources into NetBox on a schedule.
NetBox pulls this repo as a git Data Source and runs the scripts in `scripts/`.

## Sources

- Proxmox VE API
- UniFi Network local API
- Tailscale API
- GCP Cloud Asset Inventory

Credentials live in NetBox's environment, never in this repo.
