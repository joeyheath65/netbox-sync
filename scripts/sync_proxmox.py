"""Mirror the Proxmox VE cluster (nodes and guests) into NetBox.

Reads credentials from /etc/netbox/sync.env (root:netbox 0640) (PVE_HOST, PVE_TOKEN_ID, PVE_TOKEN_SECRET, PVE_VERIFY_SSL).
Idempotent. Runs as a dry run unless "Commit changes" is ticked. Never deletes: guests that
disappear from Proxmox are set to "decommissioning".
"""
import re

import requests
import urllib3
from django.utils.text import slugify

from dcim.models import Device, Platform
from extras.models import Tag
from extras.scripts import ObjectVar, Script
from ipam.models import IPAddress, VLAN
from virtualization.models import Cluster, VirtualDisk, VirtualMachine, VMInterface
from dcim.models import DeviceRole, MACAddress

ENV_FILE = '/etc/netbox/sync.env'
SIZE_UNITS = {'K': 1e-3, 'M': 1, 'G': 1000, 'T': 1000 * 1000}


def load_env(path=ENV_FILE):
    env = {}
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if line and not line.startswith('#') and '=' in line:
                key, value = line.split('=', 1)
                env[key.strip()] = value.strip()
    return env


def parse_kv(value):
    """Parse a Proxmox property string like 'name=eth0,bridge=vmbr0,tag=5' (first bare item -> '_')."""
    out = {}
    for part in value.split(','):
        if '=' in part:
            k, v = part.split('=', 1)
            out[k] = v
        else:
            out['_'] = part
    return out


def size_mb(size):
    m = re.fullmatch(r'(\d+(?:\.\d+)?)([KMGT])', size or '')
    return int(float(m.group(1)) * SIZE_UNITS[m.group(2)]) if m else None


class SyncProxmox(Script):
    class Meta:
        name = 'Sync Proxmox'
        description = 'Mirror Proxmox nodes and guests (VMs and LXCs) into the NetBox cluster'
        commit_default = False
        scheduling_enabled = True

    cluster = ObjectVar(model=Cluster, description='NetBox cluster that mirrors the Proxmox cluster',
                        query_params={'type': 'proxmox-ve'})

    def api(self, path):
        r = self.session.get(f"https://{self.env['PVE_HOST']}:8006/api2/json{path}", timeout=20)
        r.raise_for_status()
        return r.json()['data']

    def run(self, data, commit):
        self.env = load_env()
        self.session = requests.Session()
        self.session.headers['Authorization'] = f"PVEAPIToken={self.env['PVE_TOKEN_ID']}={self.env['PVE_TOKEN_SECRET']}"
        self.session.verify = self.env.get('PVE_VERIFY_SSL', 'true').lower() == 'true'
        if not self.session.verify:
            # NOTE: Proxmox uses its self-signed cluster CA on the LAN; silence the per-request warning.
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        cluster = data['cluster']
        self.vlans = {v.vid: v for v in VLAN.objects.all()}
        self.platforms = {p.slug: p for p in Platform.objects.all()}

        nodes = self.sync_nodes(cluster)
        seen = self.sync_guests(cluster, nodes)
        self.mark_missing(cluster, seen)
        return f'{len(nodes)} nodes, {len(seen)} guests checked'

    # ---- nodes ----
    def sync_nodes(self, cluster):
        nodes = {}
        for n in self.api('/nodes'):
            name = n['node']
            dev = Device.objects.filter(name=name, cluster=cluster).first()
            if not dev:
                self.log_warning(f'Proxmox node {name} has no NetBox device in {cluster} - skipped')
                continue
            nodes[name] = dev
            if n.get('status') != 'online':
                self.log_warning(f'Node {name} is {n.get("status")}')
                continue
            st = self.api(f'/nodes/{name}/status')
            ver = self.api(f'/nodes/{name}/version')
            cf = dev.custom_field_data
            new = {
                'os_version': f"PVE {ver['version']}, kernel {st['current-kernel']['release']}",
                'memory_gb': round(st['memory']['total'] / 2**30),
                'cpu_model': f"{st['cpuinfo']['model']} ({st['cpuinfo']['cores'] * st['cpuinfo']['sockets']}C/{st['cpuinfo']['cpus']}T)",
            }
            changed = {k: v for k, v in new.items() if cf.get(k) != v}
            if changed:
                dev.snapshot()
                cf.update(changed)
                dev.save()
                self.log_success(f'Updated {name}: {", ".join(changed)}', dev)
        return nodes

    # ---- guests ----
    def sync_guests(self, cluster, nodes):
        seen = set()
        role_lxc = DeviceRole.objects.filter(name='LXC Container').first()
        role_vm = DeviceRole.objects.filter(name='Virtual Machine').first()
        for g in self.api('/cluster/resources?type=vm'):
            if g.get('template'):
                continue
            vmid, node, kind = g['vmid'], g['node'], g['type']
            seen.add(vmid)
            host = nodes.get(node)
            cfg = self.api(f'/nodes/{node}/{kind}/{vmid}/config')
            vm = (VirtualMachine.objects.filter(cluster=cluster, custom_field_data__vmid=vmid).first()
                  or VirtualMachine.objects.filter(cluster=cluster, name__iexact=g['name']).first())
            created = vm is None
            if created:
                vm = VirtualMachine(cluster=cluster, name=g['name'], tenant=cluster.tenant, site=host.site if host else None)
            else:
                vm.snapshot()
            vm.device = host
            vm.status = 'active' if g['status'] == 'running' else 'offline'
            vm.vcpus = cfg.get('cores', 1) * cfg.get('sockets', 1) if kind == 'qemu' else cfg.get('cores', g.get('maxcpu', 1))
            vm.memory = int(cfg.get('memory', 0)) or None
            vm.role = role_vm if kind == 'qemu' else role_lxc
            platform = self.platform_for(kind, cfg)
            if platform:
                vm.platform = platform
            vm.custom_field_data['vmid'] = vmid
            desc = (cfg.get('description') or '').strip()
            if desc and not desc.startswith('<') and len(desc) < 200:
                vm.description = f"{'VM' if kind == 'qemu' else 'LXC'} {vmid} - {desc.splitlines()[0]}"[:200]
            elif not vm.description:
                vm.description = f"{'VM' if kind == 'qemu' else 'LXC'} {vmid}"
            vm.full_clean()
            vm.save()
            tags = [t for t in (cfg.get('tags') or '').replace(',', ';').split(';') if t]
            vm.tags.set([Tag.objects.get_or_create(name=t, defaults={'slug': slugify(t)})[0] for t in tags])
            self.sync_disks(vm, cfg, kind)
            primary = self.sync_nics(vm, cfg, kind, node, vmid, g['status'] == 'running')
            if primary and vm.primary_ip4_id != primary.pk:
                vm.primary_ip4 = primary
                vm.save()
            self.log_success(f"{'Created' if created else 'Synced'} {vm.name} ({vmid}) on {node}", vm)
        return seen

    def platform_for(self, kind, cfg):
        if kind == 'qemu':
            return self.platforms.get('home-assistant-os') if 'haos' in (cfg.get('tags') or '') + (cfg.get('name') or '').lower() or 'homeassistant' in (cfg.get('name') or '').lower() else None
        return {'debian': self.platforms.get('debian'), 'ubuntu': self.platforms.get('ubuntu'),
                'alpine': self.platforms.get('alpine-linux')}.get(cfg.get('ostype'))

    def sync_disks(self, vm, cfg, kind):
        keys = [k for k in cfg if re.fullmatch(r'(rootfs|mp\d+|scsi\d+|virtio\d+|sata\d+|ide\d+)', k)]
        total = 0
        for k in keys:
            props = parse_kv(cfg[k])
            if props.get('media') == 'cdrom' or 'size' not in props:
                continue
            mb = size_mb(props['size'])
            if not mb:
                continue
            total += mb
            vd = VirtualDisk.objects.filter(virtual_machine=vm, name=k).first() or VirtualDisk(virtual_machine=vm, name=k)
            vd.size = mb
            vd.description = props.get('_', '')[:200]
            vd.full_clean()
            vd.save()
        if total and vm.disk != total:
            VirtualMachine.objects.filter(pk=vm.pk).update(disk=total)

    def sync_nics(self, vm, cfg, kind, node, vmid, running):
        live = {}
        if kind == 'lxc' and running:
            try:
                for i in self.api(f'/nodes/{node}/lxc/{vmid}/interfaces'):
                    live[i.get('name')] = [a for a in (i.get('inet') or '').split() if a] or ([i['inet']] if i.get('inet') else [])
            except requests.HTTPError:
                pass
        primary = None
        for k in sorted(c for c in cfg if re.fullmatch(r'net\d+', c)):
            p = parse_kv(cfg[k])
            name = p.get('name', k)
            mac = p.get('hwaddr') or next((v for kk, v in p.items() if kk in ('virtio', 'e1000', 'vmxnet3', 'rtl8139')), None)
            vi = VMInterface.objects.filter(virtual_machine=vm, name=name).first() or VMInterface(virtual_machine=vm, name=name)
            vi.enabled = p.get('link_down') != '1'
            vi.mode = 'access'
            vi.untagged_vlan = self.vlans.get(int(p['tag'])) if p.get('tag') else None
            vi.description = f"bridge {p.get('bridge', '?')}, tag {p.get('tag', 'none')}"
            vi.full_clean()
            vi.save()
            if mac:
                mac = mac.upper()
                m = MACAddress.objects.filter(mac_address=mac).first()
                if m and m.assigned_object != vi:
                    m.assigned_object = vi
                    m.save()
                elif not m:
                    m = MACAddress(mac_address=mac, assigned_object=vi)
                    m.full_clean()
                    m.save()
                if vi.primary_mac_address_id != m.pk:
                    vi.primary_mac_address = m
                    vi.save()
            addrs = []
            if p.get('ip') and p['ip'] not in ('dhcp', 'manual'):
                addrs.append(p['ip'])
            addrs += [a for a in live.get(name, []) if '.' in a and a not in addrs]
            for addr in addrs:
                ip = IPAddress.objects.filter(address=addr).first()
                if not ip:
                    ip = IPAddress(address=addr, status='active', tenant=vm.tenant)
                    ip.assigned_object = vi
                    ip.full_clean()
                    ip.save()
                    self.log_info(f'New IP {addr} on {vm.name}/{name}', ip)
                elif ip.assigned_object != vi:
                    self.log_warning(f'{addr} is assigned to {ip.assigned_object} in NetBox but Proxmox shows it on {vm.name}/{name} - left as is', ip)
                if primary is None and not addr.startswith('172.'):
                    primary = ip if ip.assigned_object == vi else None
        return primary

    def mark_missing(self, cluster, seen):
        for vm in VirtualMachine.objects.filter(cluster=cluster).exclude(status='decommissioning'):
            vmid = vm.custom_field_data.get('vmid')
            if vmid and vmid not in seen:
                vm.snapshot()
                vm.status = 'decommissioning'
                vm.save()
                self.log_warning(f'{vm.name} (VMID {vmid}) is no longer in Proxmox - marked decommissioning', vm)
