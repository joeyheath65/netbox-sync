"""Weekly Proxmox hardware, firmware, OS & image inventory sync to NetBox.

Collects live data from Proxmox VE API + host-level SSH (dmidecode, ethtool,
smartctl, /proc/cpuinfo, pct exec, qdevice Pi), computes diffs against NetBox
v2 REST API, applies idempotent updates only when something changed, writes a
run summary JSON, and triggers homelab_firmware_update_watch.

All credentials are loaded from Airflow Variables (zero hardcoded secrets).
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import paramiko
import requests
import urllib3
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

SSH_KEY_PATH = "/home/airflow/.ssh/id_ed25519"
SUMMARY_PATH = "/opt/airflow/data/homelab_sync_latest.json"
CLUSTER_NAME = "Home Proxmox Cluster"
NODE_IPS = {
    "pve1": "192.168.0.100",
    "pve5": "192.168.0.150",
}
QDEVICE_IP = "192.168.0.130"
SIZE_UNITS_MB = {"K": 1e-3, "M": 1, "G": 1000, "T": 1000 * 1000}


def _ssh_exec(host: str, command: str, user: str = "root", timeout: int = 30) -> tuple[str, str, int]:
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        client.connect(host, username=user, key_filename=SSH_KEY_PATH, timeout=15)
        _, stdout, stderr = client.exec_command(command, timeout=timeout)
        code = stdout.channel.recv_exit_status()
        return stdout.read().decode("utf-8", errors="replace"), stderr.read().decode("utf-8", errors="replace"), code
    finally:
        client.close()


def _parse_dmi_kv(text: str, keys: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in (text or "").splitlines():
        m = re.match(r"^\s*([^:]+):\s*(.+)$", line)
        if m:
            k = m.group(1).strip()
            if k in keys and k not in out:
                out[k] = m.group(2).strip()
    return out


def _parse_dimms(text: str) -> list[dict[str, str]]:
    dimms: list[dict[str, str]] = []
    for block in (text or "").split("\nHandle "):
        if "Memory Device\n" not in block:
            continue
        d = _parse_dmi_kv(
            block,
            ["Locator", "Size", "Type", "Speed", "Configured Memory Speed", "Manufacturer", "Part Number", "Serial Number"],
        )
        if d.get("Size") and "No Module" not in d["Size"]:
            dimms.append(d)
    return dimms


def _parse_smart(text: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for pat, key in [
        (r"Firmware Version:\s*(.+)", "firmware"),
        (r"Model Number:\s*(.+)", "model"),
        (r"Device Model:\s*(.+)", "model"),
        (r"Serial Number:\s*(.+)", "serial"),
        (r"Percentage Used:\s*(\d+%)", "wear"),
        (r"Power On Hours:\s*([\d,]+)", "hours"),
        (r"Power_On_Hours\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+(\d+)", "hours"),
        (r"Temperature:\s*(\d+)\s*Celsius", "temp_c"),
        (r"Temperature_Celsius\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+(\d+)", "temp_c"),
        (r"Data Units Written:.*\[([^\]]+)\]", "data_written"),
    ]:
        if key not in out:
            m = re.search(pat, text or "", re.IGNORECASE)
            if m:
                out[key] = m.group(1).strip()
    return out


def _parse_disk_size_mb(cfg: dict[str, Any], gtype: str) -> int | None:
    total_mb = 0.0
    found = False
    for k, v in cfg.items():
        if not isinstance(v, str):
            continue
        if (gtype == "lxc" and (k == "rootfs" or re.fullmatch(r"mp\d+", k))) or (
            gtype == "qemu" and re.fullmatch(r"(scsi|virtio|sata|ide)\d+", k) and "media=cdrom" not in v
        ):
            m = re.search(r"size=(\d+(?:\.\d+)?)([KMGT])", v)
            if m:
                total_mb += float(m.group(1)) * SIZE_UNITS_MB[m.group(2)]
                found = True
    return int(round(total_mb)) if found else None


def _pve_session() -> tuple[requests.Session, str]:
    base = Variable.get("pve_api_url").rstrip("/")
    tid = Variable.get("pve_token_id")
    tsec = Variable.get("pve_token_secret")
    s = requests.Session()
    s.headers["Authorization"] = f"PVEAPIToken={tid}={tsec}"
    s.verify = False
    return s, base


def _pve_get(sess: requests.Session, base: str, path: str) -> Any:
    r = sess.get(f"{base}/api2/json{path}", timeout=20)
    r.raise_for_status()
    return r.json().get("data")


def _nb_session() -> tuple[requests.Session, str]:
    base = Variable.get("netbox_api_url").rstrip("/")
    tok = Variable.get("netbox_api_token")
    s = requests.Session()
    s.headers.update({
        "Authorization": f"Bearer {tok}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    })
    s.verify = False
    return s, base


def _nb_list(sess: requests.Session, base: str, path: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    url = f"{base}/api/{path.lstrip('/')}"
    results: list[dict[str, Any]] = []
    p = dict(params or {})
    p.setdefault("limit", 200)
    while url:
        r = sess.get(url, params=p, timeout=20)
        r.raise_for_status()
        data = r.json()
        results.extend(data.get("results", []))
        url = data.get("next")
        p = {}
    return results


HOST_PROBE_PY = r"""
import glob, json, os, subprocess

def run(cmd):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=20)
        return r.stdout.strip()
    except Exception:
        return ""

out = {
    "microcode": run("grep -m1 microcode /proc/cpuinfo"),
    "dmi_bios": run("dmidecode -t bios"),
    "dmi_system": run("dmidecode -t system"),
    "dmi_baseboard": run("dmidecode -t baseboard"),
    "dmi_memory": run("dmidecode -t memory"),
    "nics": {},
    "smart": {},
    "ct_os": {},
}
for p in sorted(glob.glob("/sys/class/net/*")):
    ifn = os.path.basename(p)
    if ifn in ("lo", "bonding_masters") or ifn.startswith(("veth", "fwbr", "fwpr", "fwln", "tap", "vmbr")):
        continue
    out["nics"][ifn] = {
        "ethtool_i": run(f"ethtool -i {ifn}"),
        "mac": run(f"cat /sys/class/net/{ifn}/address"),
        "operstate": run(f"cat /sys/class/net/{ifn}/operstate"),
        "offloads": run(f"ethtool -k {ifn} | grep -E 'tcp-segmentation-offload|generic-segmentation-offload|generic-receive-offload'"),
    }
for dev in sorted(glob.glob("/dev/nvme[0-9]n[0-9]") + glob.glob("/dev/sd[a-z]")):
    out["smart"][dev] = run(f"smartctl -i -A {dev}")
pct = run("pct list")
for line in pct.splitlines()[1:]:
    parts = line.split()
    if len(parts) >= 2 and parts[0].isdigit() and parts[1] == "running":
        out["ct_os"][parts[0]] = run(f"pct exec {parts[0]} -- cat /etc/os-release")
print(json.dumps(out))
"""


@dag(
    dag_id="homelab_hw_fw_netbox_sync",
    description="Weekly Proxmox hardware/firmware/OS/image inventory diff & idempotent NetBox sync",
    schedule="0 9 * * 0",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "airflow", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["homelab", "proxmox", "netbox", "firmware"],
)
def homelab_hw_fw_netbox_sync():
    @task
    def collect_proxmox_inventory() -> dict[str, Any]:
        sess, base = _pve_session()
        cluster_status = _pve_get(sess, base, "/cluster/status")
        nodes_out: dict[str, Any] = {}
        guests_out: list[dict[str, Any]] = []
        images_seen: dict[str, dict[str, Any]] = {}

        for node_name, ip in NODE_IPS.items():
            st = _pve_get(sess, base, f"/nodes/{node_name}/status")
            disks_api = _pve_get(sess, base, f"/nodes/{node_name}/disks/list")
            storages = _pve_get(sess, base, f"/nodes/{node_name}/storage")
            try:
                apt_upd = _pve_get(sess, base, f"/nodes/{node_name}/apt/update")
            except Exception:
                apt_upd = []

            raw_probe, _, rc = _ssh_exec(ip, "python3 - <<'PY'\n" + HOST_PROBE_PY + "\nPY", timeout=45)
            host_probe = json.loads(raw_probe) if rc == 0 and raw_probe.strip().startswith("{") else {}

            bios = _parse_dmi_kv(host_probe.get("dmi_bios", ""), ["Vendor", "Version", "Release Date", "Firmware Revision"])
            sys_dmi = _parse_dmi_kv(host_probe.get("dmi_system", ""), ["Manufacturer", "Product Name", "Serial Number", "SKU Number"])
            board = _parse_dmi_kv(host_probe.get("dmi_baseboard", ""), ["Manufacturer", "Product Name", "Version", "Serial Number"])
            dimms = _parse_dimms(host_probe.get("dmi_memory", ""))
            mc_match = re.search(r"0x[0-9a-fA-F]+", host_probe.get("microcode", ""))
            microcode = mc_match.group(0) if mc_match else None

            boot_info = st.get("boot-info") or {}
            boot_mode = "UEFI" if boot_info.get("mode") == "efi" else (boot_info.get("mode") or "unknown")
            secboot = "ON" if boot_info.get("secureboot") == 1 else "OFF"

            nics = {}
            for ifn, info in (host_probe.get("nics") or {}).items():
                et = _parse_dmi_kv(info.get("ethtool_i", ""), ["driver", "version", "firmware-version", "bus-info"])
                nics[ifn] = {
                    "driver": et.get("driver", ""),
                    "driver_version": et.get("version", ""),
                    "firmware": et.get("firmware-version", ""),
                    "bus_info": et.get("bus-info", ""),
                    "mac": info.get("mac", ""),
                    "operstate": info.get("operstate", ""),
                }

            disks = []
            for d in disks_api if isinstance(disks_api, list) else []:
                dev = d.get("devpath", "")
                sm = _parse_smart((host_probe.get("smart") or {}).get(dev, ""))
                disks.append({
                    "devpath": dev,
                    "name": os.path.basename(dev),
                    "type": d.get("type", ""),
                    "model": (d.get("model") or sm.get("model") or "").strip(),
                    "serial": (d.get("serial") or sm.get("serial") or "").strip(),
                    "size_gb": round(d.get("size", 0) / 1e9) if d.get("size") else None,
                    "health": d.get("health", "UNKNOWN"),
                    "firmware": sm.get("firmware", ""),
                    "wear": sm.get("wear"),
                    "temp_c": sm.get("temp_c"),
                    "hours": sm.get("hours"),
                    "data_written": sm.get("data_written"),
                    "used": d.get("used", ""),
                })

            pve_ver_raw = st.get("pveversion", "")
            pve_ver = pve_ver_raw.split("/")[1] if "/" in pve_ver_raw else pve_ver_raw
            krel = (st.get("kversion") or "").split()[1] if st.get("kversion") else ""

            installed_ram_gb = sum(
                int(re.search(r"(\d+)", d.get("Size", "0")).group(1))
                for d in dimms
                if re.search(r"(\d+)", d.get("Size", ""))
            ) or round((st.get("memory", {}).get("total", 0)) / (1024**3))

            for s_item in storages if isinstance(storages, list) else []:
                if not s_item.get("active"):
                    continue
                sname = s_item["storage"]
                try:
                    contents = _pve_get(sess, base, f"/nodes/{node_name}/storage/{sname}/content")
                except Exception:
                    continue
                for it in contents if isinstance(contents, list) else []:
                    if it.get("content") in ("iso", "vztmpl"):
                        vol = it.get("volid", "")
                        fname = vol.split("/")[-1]
                        key = f"{it['content']}:{fname}"
                        if key not in images_seen:
                            images_seen[key] = {
                                "type": it["content"],
                                "name": fname,
                                "storage": sname,
                                "size_mb": round(it.get("size", 0) / 1e6, 1) if it.get("size") else None,
                            }

            for vm in _pve_get(sess, base, f"/nodes/{node_name}/qemu") or []:
                vmid = vm["vmid"]
                cfg = _pve_get(sess, base, f"/nodes/{node_name}/qemu/{vmid}/config") or {}
                os_pretty = None
                if vm.get("status") == "running":
                    try:
                        osi = _pve_get(sess, base, f"/nodes/{node_name}/qemu/{vmid}/agent/get-osinfo") or {}
                        os_pretty = (osi.get("result") or osi).get("pretty-name")
                    except Exception:
                        pass
                guests_out.append({
                    "node": node_name,
                    "type": "qemu",
                    "vmid": vmid,
                    "name": vm.get("name"),
                    "status": "active" if vm.get("status") == "running" else "offline",
                    "vcpus": (cfg.get("sockets", 1) or 1) * (cfg.get("cores", 1) or 1),
                    "memory_mb": int(cfg.get("memory") or round(vm.get("maxmem", 0) / 1048576)),
                    "disk_mb": _parse_disk_size_mb(cfg, "qemu"),
                    "os_version": os_pretty,
                })

            for ct in _pve_get(sess, base, f"/nodes/{node_name}/lxc") or []:
                vmid = ct["vmid"]
                cfg = _pve_get(sess, base, f"/nodes/{node_name}/lxc/{vmid}/config") or {}
                osr = (host_probe.get("ct_os") or {}).get(str(vmid), "")
                m_os = re.search(r'PRETTY_NAME="([^"]+)"', osr)
                guests_out.append({
                    "node": node_name,
                    "type": "lxc",
                    "vmid": vmid,
                    "name": ct.get("name"),
                    "status": "active" if ct.get("status") == "running" else "offline",
                    "vcpus": int(cfg.get("cores") or ct.get("cpus") or 1),
                    "memory_mb": int(cfg.get("memory") or round(ct.get("maxmem", 0) / 1048576)),
                    "disk_mb": _parse_disk_size_mb(cfg, "lxc"),
                    "os_version": m_os.group(1) if m_os else None,
                })

            pending_pkgs = [
                {"package": u.get("Package"), "old": u.get("OldVersion"), "new": u.get("Version")}
                for u in (apt_upd if isinstance(apt_upd, list) else [])
            ]

            nodes_out[node_name] = {
                "ip": ip,
                "pve_version": pve_ver,
                "kernel": krel,
                "os_version": f"PVE {pve_ver}, kernel {krel}",
                "cpu_model": f"{st.get('cpuinfo', {}).get('model', '')} ({st.get('cpuinfo', {}).get('cores', '')}C/{st.get('cpuinfo', {}).get('cpus', '')}T)",
                "microcode": microcode,
                "memory_gb": installed_ram_gb,
                "system": sys_dmi,
                "baseboard": board,
                "bios": bios,
                "boot_mode": boot_mode,
                "secureboot": secboot,
                "firmware_version": (
                    f"BIOS {bios.get('Version', '?')} ({bios.get('Release Date', '?')}), "
                    f"FW {bios.get('Firmware Revision', '?')}, {boot_mode} SecureBoot={secboot}, "
                    f"microcode {microcode or '?'}"
                ),
                "dimms": dimms,
                "nics": nics,
                "disks": disks,
                "pending_apt_count": len(pending_pkgs),
                "pending_apt_key": [
                    p for p in pending_pkgs
                    if p["package"] in (
                        "proxmox-ve", "pve-manager", "proxmox-kernel-7.0",
                        "intel-microcode", "pve-qemu-kvm", "lxc-pve", "corosync", "qemu-server"
                    )
                ],
            }

        # Probe Raspberry Pi qdevice via pve1
        q_cmd = (
            f"ssh -o BatchMode=yes -o ConnectTimeout=5 {QDEVICE_IP} "
            "'uname -r; cat /etc/os-release; dpkg-query -W corosync-qnetd 2>/dev/null; vcgencmd version 2>/dev/null'"
        )
        q_out, _, q_rc = _ssh_exec(NODE_IPS["pve1"], q_cmd, timeout=20)
        qdevice: dict[str, Any] = {"reachable": q_rc == 0}
        if q_rc == 0 and q_out.strip():
            lines = q_out.splitlines()
            q_kern = lines[0].strip() if lines else ""
            m_ver = re.search(r"DEBIAN_VERSION_FULL=([^\s]+)", q_out)
            m_code = re.search(r"VERSION_CODENAME=([^\s]+)", q_out)
            m_qnetd = re.search(r"corosync-qnetd\s+([^\s]+)", q_out)
            m_fw_date = re.search(r"^([A-Z][a-z]{2}\s+\d+\s+\d{4})", q_out, re.MULTILINE)
            m_fw_hash = re.search(r"version\s+([0-9a-f]{10,})", q_out)
            deb_v = m_ver.group(1) if m_ver else "13"
            deb_c = m_code.group(1) if m_code else "trixie"
            qnetd_v = m_qnetd.group(1) if m_qnetd else ""
            fw_date = m_fw_date.group(1) if m_fw_date else "unknown"
            fw_hash = m_fw_hash.group(1)[:10] if m_fw_hash else ""
            qdevice.update({
                "cpu_model": "Broadcom BCM2837B0 (4C ARMv8)",
                "memory_gb": 1,
                "os_version": f"Debian {deb_v} ({deb_c}), kernel {q_kern}, corosync-qnetd {qnetd_v}".strip(", "),
                "firmware_version": f"Broadcom GPU/boot {fw_date} ({fw_hash})" if fw_hash else f"Broadcom GPU/boot {fw_date}",
                "kernel": q_kern,
                "fw_date": fw_date,
                "fw_hash": fw_hash,
            })

        return {
            "collected_at_utc": datetime.now(timezone.utc).isoformat(),
            "cluster_quorate": any(x.get("quorate") == 1 for x in (cluster_status or []) if x.get("type") == "cluster"),
            "nodes": nodes_out,
            "qdevice": qdevice,
            "guests": sorted(guests_out, key=lambda g: g["vmid"]),
            "images": sorted(images_seen.values(), key=lambda x: (x["type"], x["name"])),
        }

    @task
    def diff_and_update_netbox(inv: dict[str, Any]) -> dict[str, Any]:
        sess, base = _nb_session()
        changes: list[dict[str, Any]] = []

        devices = {d["name"]: d for d in _nb_list(sess, base, "dcim/devices/")}
        clusters = {c["name"]: c for c in _nb_list(sess, base, "virtualization/clusters/")}
        cluster = clusters.get(CLUSTER_NAME)
        if not cluster:
            raise RuntimeError(f"NetBox cluster '{CLUSTER_NAME}' not found")

        def upsert_inventory_item(device_id: int, device_name: str, existing: dict[str, dict], name: str, part_id: str, serial: str, desc: str):
            cur = existing.get(name)
            payload = {
                "device": device_id,
                "name": name,
                "part_id": (part_id or "")[:50],
                "serial": (serial or "")[:50],
                "description": (desc or "")[:200],
            }
            if not cur:
                r = sess.post(f"{base}/api/dcim/inventory-items/", json=payload, timeout=20)
                r.raise_for_status()
                changes.append({"object": f"device:{device_name}/item:{name}", "action": "created", "new": payload["description"]})
            else:
                diffs = {
                    k: (cur.get(k) or "", payload[k])
                    for k in ("part_id", "serial", "description")
                    if (cur.get(k) or "") != payload[k]
                }
                if diffs:
                    r = sess.patch(f"{base}/api/dcim/inventory-items/{cur['id']}/", json=payload, timeout=20)
                    r.raise_for_status()
                    changes.append({"object": f"device:{device_name}/item:{name}", "action": "updated", "diffs": diffs})

        for node_name, nd in inv["nodes"].items():
            dev = devices.get(node_name)
            if not dev:
                continue
            cf = dict(dev.get("custom_fields") or {})
            desired_cf = {
                "cpu_model": nd["cpu_model"],
                "memory_gb": nd["memory_gb"],
                "os_version": nd["os_version"],
                "firmware_version": nd["firmware_version"],
            }
            cf_diffs = {k: (cf.get(k), v) for k, v in desired_cf.items() if cf.get(k) != v}
            if cf_diffs:
                r = sess.patch(
                    f"{base}/api/dcim/devices/{dev['id']}/",
                    json={"custom_fields": {**cf, **desired_cf}},
                    timeout=20,
                )
                r.raise_for_status()
                changes.append({"object": f"device:{node_name}", "action": "updated", "diffs": cf_diffs})

            inv_items = {
                ii["name"]: ii
                for ii in _nb_list(sess, base, "dcim/inventory-items/", {"device_id": dev["id"]})
            }
            upsert_inventory_item(
                dev["id"], node_name, inv_items, "CPU",
                nd["cpu_model"].split(" (")[0][:50], "",
                f"{nd['cpu_model']}, microcode {nd.get('microcode') or 'unknown'}",
            )
            bb = nd.get("baseboard") or {}
            if bb.get("Product Name"):
                upsert_inventory_item(
                    dev["id"], node_name, inv_items, "Baseboard",
                    f"{bb.get('Manufacturer', '')} {bb.get('Product Name', '')}".strip(),
                    "" if bb.get("Serial Number") == "System" else (bb.get("Serial Number") or ""),
                    f"KBC/Rev: {bb.get('Version', '')}, BIOS {nd['bios'].get('Version', '')} FW {nd['bios'].get('Firmware Revision', '')}",
                )
            for ifn, ninfo in sorted((nd.get("nics") or {}).items()):
                upsert_inventory_item(
                    dev["id"], node_name, inv_items, f"NIC {ifn}",
                    f"{ninfo.get('driver', '')} ({ninfo.get('bus_info', '')})".strip(),
                    ninfo.get("mac", ""),
                    f"driver {ninfo.get('driver', '?')}, fw {ninfo.get('firmware', '?')}, state {ninfo.get('operstate', '?')}",
                )
            for dk in nd.get("disks") or []:
                parts = [f"{dk.get('size_gb', '?')} GB {dk.get('type', '').upper()}"]
                if dk.get("firmware"):
                    parts.append(f"fw {dk['firmware']}")
                parts.append(f"SMART {dk.get('health', '?')}")
                if dk.get("wear"):
                    parts.append(f"wear {dk['wear']}")
                if dk.get("temp_c"):
                    parts.append(f"{dk['temp_c']}C")
                if dk.get("hours"):
                    parts.append(f"{dk['hours']}h")
                upsert_inventory_item(
                    dev["id"], node_name, inv_items, f"Disk {dk['name']}",
                    dk.get("model", ""), dk.get("serial", ""), ", ".join(parts),
                )
            for dm in nd.get("dimms") or []:
                loc = dm.get("Locator", "DIMM")
                sn = "" if dm.get("Serial Number") in (None, "", "00000000") else dm["Serial Number"]
                upsert_inventory_item(
                    dev["id"], node_name, inv_items, f"RAM {loc}",
                    dm.get("Part Number", ""), sn,
                    f"{dm.get('Size', '')} {dm.get('Type', '')} SODIMM {dm.get('Configured Memory Speed') or dm.get('Speed', '')}".strip(),
                )

        qdev = devices.get("pve-qdevice")
        qdata = inv.get("qdevice") or {}
        if qdev and qdata.get("reachable"):
            cf = dict(qdev.get("custom_fields") or {})
            desired_qcf = {
                "cpu_model": qdata["cpu_model"],
                "memory_gb": qdata["memory_gb"],
                "os_version": qdata["os_version"],
                "firmware_version": qdata["firmware_version"],
            }
            q_diffs = {k: (cf.get(k), v) for k, v in desired_qcf.items() if cf.get(k) != v}
            if q_diffs:
                r = sess.patch(
                    f"{base}/api/dcim/devices/{qdev['id']}/",
                    json={"custom_fields": {**cf, **desired_qcf}},
                    timeout=20,
                )
                r.raise_for_status()
                changes.append({"object": "device:pve-qdevice", "action": "updated", "diffs": q_diffs})
            q_items = {
                ii["name"]: ii
                for ii in _nb_list(sess, base, "dcim/inventory-items/", {"device_id": qdev["id"]})
            }
            upsert_inventory_item(qdev["id"], "pve-qdevice", q_items, "CPU", "Broadcom BCM2837B0", "", "4 cores ARM Cortex-A53 (aarch64) 1.4 GHz")
            upsert_inventory_item(qdev["id"], "pve-qdevice", q_items, "RAM", "LPDDR2 Soldered", "", "1 GB LPDDR2 (onboard)")
            upsert_inventory_item(qdev["id"], "pve-qdevice", q_items, "GPU/Boot Firmware", "Raspberry Pi 3B+ Rev 1.3", "", qdata["firmware_version"])

        vms = _nb_list(sess, base, "virtualization/virtual-machines/", {"cluster_id": cluster["id"]})
        vm_by_vmid = {(v.get("custom_fields") or {}).get("vmid"): v for v in vms if (v.get("custom_fields") or {}).get("vmid") is not None}
        vm_by_name = {v["name"].lower(): v for v in vms}

        for g in inv["guests"]:
            nb_vm = vm_by_vmid.get(g["vmid"]) or vm_by_name.get((g["name"] or "").lower())
            if not nb_vm:
                continue
            patch: dict[str, Any] = {}
            diffs: dict[str, Any] = {}
            host_dev = devices.get(g["node"])
            if host_dev and (nb_vm.get("device") or {}).get("id") != host_dev["id"]:
                patch["device"] = host_dev["id"]
                diffs["device"] = ((nb_vm.get("device") or {}).get("name"), g["node"])
            if (nb_vm.get("status") or {}).get("value") != g["status"]:
                patch["status"] = g["status"]
                diffs["status"] = ((nb_vm.get("status") or {}).get("value"), g["status"])
            if nb_vm.get("vcpus") != float(g["vcpus"]):
                patch["vcpus"] = g["vcpus"]
                diffs["vcpus"] = (nb_vm.get("vcpus"), g["vcpus"])
            if nb_vm.get("memory") != g["memory_mb"]:
                patch["memory"] = g["memory_mb"]
                diffs["memory"] = (nb_vm.get("memory"), g["memory_mb"])
            if g["disk_mb"] and nb_vm.get("disk") != g["disk_mb"]:
                patch["disk"] = g["disk_mb"]
                diffs["disk"] = (nb_vm.get("disk"), g["disk_mb"])
            cf = dict(nb_vm.get("custom_fields") or {})
            cf_changed = False
            if cf.get("vmid") != g["vmid"]:
                diffs["vmid"] = (cf.get("vmid"), g["vmid"])
                cf["vmid"] = g["vmid"]
                cf_changed = True
            if g.get("os_version") and cf.get("os_version") != g["os_version"]:
                diffs["os_version"] = (cf.get("os_version"), g["os_version"])
                cf["os_version"] = g["os_version"]
                cf_changed = True
            if cf_changed:
                patch["custom_fields"] = cf
            if patch:
                r = sess.patch(f"{base}/api/virtualization/virtual-machines/{nb_vm['id']}/", json=patch, timeout=20)
                r.raise_for_status()
                changes.append({"object": f"vm:{nb_vm['name']}(vmid={g['vmid']})", "action": "updated", "diffs": diffs})

        iso_lines = [f"- `{i['name']}` ({i['size_mb']} MB, `{i['storage']}`)" for i in inv["images"] if i["type"] == "iso"]
        tpl_lines = [f"- `{i['name']}` ({i['size_mb']} MB, `{i['storage']}`)" for i in inv["images"] if i["type"] == "vztmpl"]
        desired_comments = (
            "### Stored Proxmox Images & Templates (auto-synced)\n\n"
            "**ISOs:**\n" + ("\n".join(iso_lines) or "- (none)") + "\n\n"
            "**LXC Templates:**\n" + ("\n".join(tpl_lines) or "- (none)")
        )
        if (cluster.get("comments") or "").strip() != desired_comments.strip():
            r = sess.patch(
                f"{base}/api/virtualization/clusters/{cluster['id']}/",
                json={"comments": desired_comments},
                timeout=20,
            )
            r.raise_for_status()
            changes.append({"object": f"cluster:{CLUSTER_NAME}/images", "action": "updated", "count": len(inv["images"])})

        summary = {
            "synced_at_utc": datetime.now(timezone.utc).isoformat(),
            "changes_count": len(changes),
            "changes": changes,
            "pending_apt": {
                n: {"count": d["pending_apt_count"], "key_packages": d["pending_apt_key"]}
                for n, d in inv["nodes"].items()
            },
            "images_count": len(inv["images"]),
        }
        os.makedirs(os.path.dirname(SUMMARY_PATH), exist_ok=True)
        with open(SUMMARY_PATH, "w", encoding="utf-8") as fh:
            json.dump(summary, fh, indent=2)
        return summary

    trigger_watch = TriggerDagRunOperator(
        task_id="trigger_firmware_watch",
        trigger_dag_id="homelab_firmware_update_watch",
        conf={"sync_summary_path": SUMMARY_PATH},
        wait_for_completion=False,
    )

    inv_data = collect_proxmox_inventory()
    sync_summary = diff_and_update_netbox(inv_data)
    sync_summary >> trigger_watch


homelab_hw_fw_netbox_sync()
