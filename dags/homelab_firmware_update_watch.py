"""Check online firmware, BIOS, microcode, and OS updates using NetBox inventory,
then report findings back to Tera via signed webhook.

Triggered automatically at the end of homelab_hw_fw_netbox_sync.
All credentials are loaded from Airflow Variables (zero hardcoded secrets).
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
import urllib3
from airflow.decorators import dag, task
from airflow.models import Variable

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

DEFAULT_SUMMARY_PATH = "/opt/airflow/data/homelab_sync_latest.json"
HTTP_TIMEOUT = 15


def _nb_session() -> tuple[requests.Session, str]:
    base = Variable.get("netbox_api_url").rstrip("/")
    tok = Variable.get("netbox_api_token")
    s = requests.Session()
    s.headers.update({"Authorization": f"Bearer {tok}", "Accept": "application/json"})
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


def _safe_get_json(url: str, headers: dict[str, str] | None = None) -> Any:
    try:
        r = requests.get(url, headers=headers or {"User-Agent": "homelab-firmware-watch/1.0"}, timeout=HTTP_TIMEOUT)
        if r.ok:
            return r.json()
    except Exception:
        pass
    return None


def _ver_tuple(v: str) -> tuple[int, ...]:
    nums = re.findall(r"\d+", v or "")
    return tuple(int(x) for x in nums[:4]) if nums else (0,)


@dag(
    dag_id="homelab_firmware_update_watch",
    description="Reads NetBox inventory, checks online firmware/OS update feeds, and reports to Tera webhook",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "airflow", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["homelab", "netbox", "firmware", "updates"],
)
def homelab_firmware_update_watch():
    @task
    def read_netbox_inventory(**context) -> dict[str, Any]:
        sess, base = _nb_session()
        devices = _nb_list(sess, base, "dcim/devices/")
        items = _nb_list(sess, base, "dcim/inventory-items/")
        clusters = _nb_list(sess, base, "virtualization/clusters/")
        pve_cluster = next((c for c in clusters if c["name"] == "Home Proxmox Cluster"), None)
        vms = _nb_list(sess, base, "virtualization/virtual-machines/", {"cluster_id": pve_cluster["id"]}) if pve_cluster else []

        items_by_dev: dict[int, list[dict[str, Any]]] = {}
        for ii in items:
            did = (ii.get("device") or {}).get("id")
            if did:
                items_by_dev.setdefault(did, []).append({
                    "name": ii["name"],
                    "part_id": ii.get("part_id"),
                    "serial": ii.get("serial"),
                    "description": ii.get("description"),
                })

        summary_path = (context.get("dag_run").conf or {}).get("sync_summary_path") or DEFAULT_SUMMARY_PATH
        sync_summary = {}
        if summary_path and os.path.exists(summary_path):
            try:
                with open(summary_path, encoding="utf-8") as fh:
                    sync_summary = json.load(fh)
            except Exception:
                pass

        return {
            "read_at_utc": datetime.now(timezone.utc).isoformat(),
            "devices": [
                {
                    "name": d["name"],
                    "role": (d.get("role") or {}).get("name"),
                    "manufacturer": ((d.get("device_type") or {}).get("manufacturer") or {}).get("name"),
                    "model": (d.get("device_type") or {}).get("model"),
                    "status": (d.get("status") or {}).get("value"),
                    "custom_fields": d.get("custom_fields") or {},
                    "inventory_items": items_by_dev.get(d["id"], []),
                }
                for d in devices
                if (d.get("status") or {}).get("value") == "active"
            ],
            "vms": [
                {
                    "name": v["name"],
                    "vmid": (v.get("custom_fields") or {}).get("vmid"),
                    "device": (v.get("device") or {}).get("name"),
                    "status": (v.get("status") or {}).get("value"),
                    "os_version": (v.get("custom_fields") or {}).get("os_version"),
                }
                for v in vms
            ],
            "sync_summary": sync_summary,
        }

    @task
    def check_online_updates(nb: dict[str, Any]) -> dict[str, Any]:
        findings: list[dict[str, Any]] = []
        sources_checked: list[str] = []

        eol_feeds = {}
        for prod in ("debian", "ubuntu", "alpine", "proxmox"):
            data = _safe_get_json(f"https://endoflife.date/api/{prod}.json")
            if isinstance(data, list):
                eol_feeds[prod] = data
                sources_checked.append(f"endoflife.date/{prod}")

        ha_rel = _safe_get_json("https://api.github.com/repos/home-assistant/operating-system/releases/latest")
        ha_latest = ha_rel.get("tag_name") if isinstance(ha_rel, dict) else None
        if ha_latest:
            sources_checked.append("github:home-assistant/operating-system")

        rpi_commits = _safe_get_json("https://api.github.com/repos/raspberrypi/firmware/commits?per_page=1")
        rpi_latest_date = None
        if isinstance(rpi_commits, list) and rpi_commits:
            rpi_latest_date = ((rpi_commits[0].get("commit") or {}).get("committer") or {}).get("date", "")[:10]
            sources_checked.append("github:raspberrypi/firmware")

        lvfs_ok = False
        try:
            r_lvfs = requests.head("https://cdn.fwupd.org/downloads/firmware.xml.gz", timeout=HTTP_TIMEOUT)
            lvfs_ok = r_lvfs.ok
            if lvfs_ok:
                sources_checked.append("lvfs:cdn.fwupd.org")
        except Exception:
            pass

        pending_apt = (nb.get("sync_summary") or {}).get("pending_apt") or {}
        now = datetime.now(timezone.utc)

        for dev in nb["devices"]:
            name = dev["name"]
            cf = dev.get("custom_fields") or {}
            fw = cf.get("firmware_version") or ""
            osv = cf.get("os_version") or ""

            if name in pending_apt and pending_apt[name].get("count", 0) > 0:
                pa = pending_apt[name]
                findings.append({
                    "category": "os_patch",
                    "severity": "medium",
                    "target": name,
                    "current": osv,
                    "available": f"{pa['count']} pending APT updates",
                    "details": [f"{p['package']}: {p['old']} -> {p['new']}" for p in pa.get("key_packages", [])],
                })

            if "PVE " in osv and "proxmox" in eol_feeds:
                m = re.search(r"PVE\s+(\d+\.\d+(?:\.\d+)?)", osv)
                if m:
                    cur_v = m.group(1)
                    latest_cycle = eol_feeds["proxmox"][0]
                    lat_v = latest_cycle.get("latest") or latest_cycle.get("cycle", "")
                    if lat_v and _ver_tuple(lat_v) > _ver_tuple(cur_v):
                        findings.append({
                            "category": "hypervisor_release",
                            "severity": "medium",
                            "target": name,
                            "current": f"PVE {cur_v}",
                            "available": f"PVE {lat_v}",
                            "details": [f"Upstream Proxmox VE {lat_v} available (endoflife.date)"],
                        })

            m_bios = re.search(r"BIOS\s+([^,]+)\s+\((\d{2}/\d{2}/\d{4}|\d{4}-\d{2}-\d{2})\)", fw)
            if m_bios:
                bver, bdate_str = m_bios.group(1), m_bios.group(2)
                try:
                    bdt = datetime.strptime(bdate_str, "%m/%d/%Y" if "/" in bdate_str else "%Y-%m-%d").replace(tzinfo=timezone.utc)
                    age_days = (now - bdt).days
                    if age_days > 365:
                        findings.append({
                            "category": "bios_firmware",
                            "severity": "high" if age_days > 1000 else "low",
                            "target": name,
                            "current": f"{bver} ({bdate_str})",
                            "available": "Check HP Support / LVFS for newer BIOS",
                            "details": [f"BIOS is {round(age_days / 365.25, 1)} years old ({dev.get('model')})"],
                        })
                except Exception:
                    pass

            if name == "pve-qdevice" and rpi_latest_date:
                m_qfw = re.search(r"([A-Z][a-z]{2}\s+\d+\s+\d{4})", fw)
                if m_qfw:
                    try:
                        qdt = datetime.strptime(m_qfw.group(1), "%b %d %Y").strftime("%Y-%m-%d")
                        if rpi_latest_date > qdt:
                            findings.append({
                                "category": "firmware",
                                "severity": "low",
                                "target": "pve-qdevice",
                                "current": f"Broadcom FW {qdt}",
                                "available": f"raspberrypi/firmware {rpi_latest_date}",
                                "details": ["Newer upstream Raspberry Pi firmware commits exist (update via apt on Pi)"],
                            })
                    except Exception:
                        pass

            for ii in dev.get("inventory_items") or []:
                desc = ii.get("description") or ""
                if ii["name"].startswith("Disk "):
                    m_temp = re.search(r"(\d+)C", desc)
                    m_hrs = re.search(r"([\d,]+)h", desc)
                    temp = int(m_temp.group(1)) if m_temp else 0
                    hrs = int(m_hrs.group(1).replace(",", "")) if m_hrs else 0
                    if temp >= 60 or hrs >= 40000:
                        findings.append({
                            "category": "hardware_health",
                            "severity": "high",
                            "target": f"{name}/{ii['name']}",
                            "current": desc,
                            "available": "Preemptive disk replacement recommended",
                            "details": [f"Part: {ii.get('part_id')}, S/N: {ii.get('serial')}"],
                        })

        for vm in nb["vms"]:
            osv = vm.get("os_version") or ""
            vname = f"{vm['name']} (VMID {vm.get('vmid')})"

            if "Home Assistant OS" in osv and ha_latest:
                m = re.search(r"(\d+\.\d+(?:\.\d+)?)", osv)
                cur = m.group(1) if m else "0"
                if _ver_tuple(ha_latest) > _ver_tuple(cur):
                    findings.append({
                        "category": "guest_os",
                        "severity": "medium",
                        "target": vname,
                        "current": osv,
                        "available": f"Home Assistant OS {ha_latest}",
                        "details": ["github:home-assistant/operating-system"],
                    })

            if "Debian" in osv and "debian" in eol_feeds:
                m = re.search(r"Debian[^0-9]*(\d+(?:\.\d+)?)", osv)
                if m:
                    major = m.group(1).split(".")[0]
                    cyc = next((c for c in eol_feeds["debian"] if str(c.get("cycle")) == major), None)
                    latest_major = str(eol_feeds["debian"][0].get("cycle", ""))
                    if cyc and latest_major and int(major) < int(latest_major):
                        findings.append({
                            "category": "guest_os",
                            "severity": "low",
                            "target": vname,
                            "current": osv,
                            "available": f"Debian {latest_major} (current branch latest: {cyc.get('latest')})",
                            "details": [f"Debian {major} EOL: {cyc.get('eol')}, LTS: {cyc.get('lts')}"],
                        })

            if "Ubuntu" in osv and "ubuntu" in eol_feeds:
                m = re.search(r"Ubuntu\s+(\d+\.\d+(?:\.\d+)?)", osv)
                if m:
                    cur = m.group(1)
                    cycle = ".".join(cur.split(".")[:2])
                    cyc = next((c for c in eol_feeds["ubuntu"] if str(c.get("cycle")) == cycle), None)
                    if cyc and cyc.get("latest") and _ver_tuple(cyc["latest"]) > _ver_tuple(cur):
                        findings.append({
                            "category": "guest_os",
                            "severity": "low",
                            "target": vname,
                            "current": osv,
                            "available": f"Ubuntu {cyc['latest']}",
                            "details": [f"Cycle {cycle} EOL: {cyc.get('eol')}"],
                        })

            if "Alpine" in osv and "alpine" in eol_feeds:
                m = re.search(r"v?(\d+\.\d+(?:\.\d+)?)", osv)
                if m:
                    cur = m.group(1)
                    cycle = ".".join(cur.split(".")[:2])
                    cyc = next((c for c in eol_feeds["alpine"] if str(c.get("cycle")) == cycle), None)
                    if cyc and cyc.get("latest") and _ver_tuple(cyc["latest"]) > _ver_tuple(cur):
                        findings.append({
                            "category": "guest_os",
                            "severity": "low",
                            "target": vname,
                            "current": osv,
                            "available": f"Alpine {cyc['latest']}",
                            "details": [f"Cycle {cycle} EOL: {cyc.get('eol')}"],
                        })

        sync_changes = (nb.get("sync_summary") or {}).get("changes") or []
        return {
            "checked_at_utc": datetime.now(timezone.utc).isoformat(),
            "sources_checked": sources_checked,
            "lvfs_reachable": lvfs_ok,
            "netbox_changes_count": len(sync_changes),
            "netbox_changes": sync_changes[:30],
            "findings_count": len(findings),
            "findings": findings,
        }

    @task
    def report_to_tera(report: dict[str, Any]) -> dict[str, Any]:
        if report["findings_count"] == 0 and report["netbox_changes_count"] == 0:
            return {"sent": False, "reason": "no updates or changes found"}

        url = Variable.get("tera_webhook_url")
        secret = Variable.get("tera_webhook_secret")

        payload = {
            "event": "homelab_firmware_os_update_report",
            "checked_at_utc": report["checked_at_utc"],
            "sources_checked": report["sources_checked"],
            "netbox_changes_count": report["netbox_changes_count"],
            "netbox_changes": report["netbox_changes"],
            "findings_count": report["findings_count"],
            "findings": report["findings"],
        }
        raw_body = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        ts = str(int(time.time()))
        sig = hmac.new(secret.encode("utf-8"), f"{ts}.{raw_body}".encode("utf-8"), hashlib.sha256).hexdigest()

        r = requests.post(
            url,
            data=raw_body.encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "X-Tera-Signature": f"t={ts},v1={sig}",
            },
            timeout=20,
        )
        r.raise_for_status()
        return {
            "sent": True,
            "http_status": r.status_code,
            "findings_count": report["findings_count"],
            "netbox_changes_count": report["netbox_changes_count"],
        }

    nb_inv = read_netbox_inventory()
    upd_report = check_online_updates(nb_inv)
    report_to_tera(upd_report)


homelab_firmware_update_watch()
