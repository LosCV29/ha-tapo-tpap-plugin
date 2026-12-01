"""Move a device from the built-in `tplink` integration to `tapo_bulbs`.

Keeps every entity ID, name, icon, area, alias, label, hidden/disabled flag
and voice-assistant exposure, and rebuilds any `switch_as_x` helper that
wrapped one of the device's entities (Home Assistant deletes those helpers
when their source entity is removed).

Usage (env: HA_URL, HA_TOKEN):
    python migrate_from_tplink.py --list
    python migrate_from_tplink.py "Mini Fan HS103" --dry-run
    python migrate_from_tplink.py "Mini Fan HS103" --yes

Order of operations is chosen so a failure never leaves you with nothing:
the device is added to tapo_bulbs FIRST; the tplink entry is only removed
once the new entry is loaded. A JSON snapshot is written before any change.

tapo_bulbs needs the TP-Link account in memory: add one device through the
UI after each HA restart, then this script can add the rest by host only.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import pathlib
import sys
import time
import urllib.request

import websockets

HA_URL = os.environ.get("HA_URL", "http://192.168.68.82:8123").rstrip("/")
TOKEN = os.environ["HA_TOKEN"]
SNAP_DIR = pathlib.Path(os.environ.get("SNAP_DIR", pathlib.Path.home() / "kasa-migration"))
REG_FIELDS = ("name", "icon", "area_id", "aliases", "labels", "hidden_by", "disabled_by")
ASSISTANTS = ("conversation", "cloud.alexa", "cloud.google_assistant")


def rest(method: str, path: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(
        f"{HA_URL}{path}",
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        raw = r.read()
    return json.loads(raw) if raw else {}


class WS:
    def __init__(self) -> None:
        self.i = 0

    async def __aenter__(self) -> "WS":
        url = HA_URL.replace("http", "ws", 1) + "/api/websocket"
        self.ws = await websockets.connect(url, max_size=None)
        await self.ws.recv()
        await self.ws.send(json.dumps({"type": "auth", "access_token": TOKEN}))
        if json.loads(await self.ws.recv())["type"] != "auth_ok":
            sys.exit("HA auth failed")
        return self

    async def __aexit__(self, *a) -> None:
        await self.ws.close()

    async def call(self, type_: str, **kw):
        self.i += 1
        await self.ws.send(json.dumps({"id": self.i, "type": type_, **kw}))
        while True:
            msg = json.loads(await self.ws.recv())
            if msg.get("id") == self.i:
                if not msg.get("success"):
                    raise RuntimeError(f"{type_} failed: {msg.get('error')}")
                return msg.get("result")


def entries(domain: str) -> list[dict]:
    return rest("GET", f"/api/config/config_entries/entry?domain={domain}")


# The REST/WS API does not expose entry.data / entry.options, which hold the
# device host (tplink) and the wrapped entity (switch_as_x). Read just those
# two facts from HA's storage over SSH; nothing else (no credentials) leaves HA.
FACTS_CMD = os.environ.get(
    "HA_FACTS_CMD",
    "ssh pmx \"ssh root@192.168.68.82 'docker exec -i homeassistant python3 -'\"",
)
FACTS_PY = r'''
import json
es = json.load(open("/config/.storage/core.config_entries"))["data"]["entries"]
print(json.dumps({
  "tplink_hosts": {e["entry_id"]: e["data"].get("host") for e in es if e["domain"] == "tplink"},
  "switch_as_x": {e["entry_id"]: e["options"] for e in es if e["domain"] == "switch_as_x"},
  "tapo_hosts": {e["data"].get("host"): e["entry_id"] for e in es if e["domain"] == "tapo_bulbs"},
}))
'''


def ha_facts() -> dict:
    import subprocess
    out = subprocess.run(FACTS_CMD, shell=True, input=FACTS_PY, capture_output=True, text=True, timeout=60)
    if out.returncode != 0:
        sys.exit(f"Could not read HA storage facts: {out.stderr.strip()}")
    return json.loads(out.stdout.strip().splitlines()[-1])


async def entities_for_entry(ws: WS, entry_id: str) -> list[dict]:
    allents = await ws.call("config/entity_registry/list")
    out = []
    for e in allents:
        if e.get("config_entry_id") == entry_id:
            out.append(await ws.call("config/entity_registry/get", entity_id=e["entity_id"]))
    return out


def exposure(ent: dict) -> dict:
    opts = ent.get("options") or {}
    return {a: opts.get(a, {}).get("should_expose") for a in ASSISTANTS if a in opts}


async def snapshot(ws: WS, entry: dict, facts: dict) -> dict:
    ents = await entities_for_entry(ws, entry["entry_id"])
    ent_ids = {e["entity_id"] for e in ents}
    devices = await ws.call("config/device_registry/list")
    dev = next((d for d in devices if entry["entry_id"] in (d.get("config_entries") or [])), None)
    titles = {h["entry_id"]: h["title"] for h in entries("switch_as_x")}
    helpers = []
    for hid, opts in facts["switch_as_x"].items():
        if opts.get("entity_id") in ent_ids:
            hents = await entities_for_entry(ws, hid)
            helpers.append({
                "title": titles.get(hid, hid),
                "options": opts,
                "entities": [
                    {"entity_id": he["entity_id"], **{f: he.get(f) for f in REG_FIELDS}, "expose": exposure(he)}
                    for he in hents
                ],
            })
    return {
        "taken_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "entry": {"entry_id": entry["entry_id"], "title": entry["title"], "disabled_by": entry.get("disabled_by")},
        "host": facts["tplink_hosts"].get(entry["entry_id"]),
        "device": {"name_by_user": dev.get("name_by_user"), "area_id": dev.get("area_id"), "labels": dev.get("labels")} if dev else None,
        "entities": [
            {"entity_id": e["entity_id"], "unique_id": e["unique_id"], **{f: e.get(f) for f in REG_FIELDS}, "expose": exposure(e)}
            for e in ents
        ],
        "helpers": helpers,
    }


async def restore_entity(ws: WS, current_id: str, want: dict) -> str:
    upd = {f: want[f] for f in REG_FIELDS if f in want}
    if current_id != want["entity_id"]:
        upd["new_entity_id"] = want["entity_id"]
    # hidden_by/disabled_by may only be set to "user" (or None) via the API
    for f in ("hidden_by", "disabled_by"):
        if upd.get(f) not in (None, "user"):
            upd.pop(f)
    await ws.call("config/entity_registry/update", entity_id=current_id, **upd)
    for assistant, should in want.get("expose", {}).items():
        if should is not None:
            await ws.call("homeassistant/expose_entity", assistants=[assistant],
                          entity_ids=[want["entity_id"]], should_expose=should)
    return want["entity_id"]


def add_tapo_entry(host: str) -> dict:
    flow = rest("POST", "/api/config/config_entries/flow", {"handler": "tapo_bulbs", "show_advanced_options": False})
    res = rest("POST", f"/api/config/config_entries/flow/{flow['flow_id']}", {"host": host})
    if res.get("type") != "create_entry":
        try:
            rest("DELETE", f"/api/config/config_entries/flow/{flow['flow_id']}")
        except Exception:
            pass
        raise RuntimeError(
            f"tapo_bulbs did not create an entry for {host}: type={res.get('type')} "
            f"step={res.get('step_id')} errors={res.get('errors')} "
            "(step user_auth_confirm = no TP-Link login in memory: add one device in the UI first)"
        )
    return res["result"]


async def make_switch_as_x(ws: WS, helper: dict) -> str:
    opts = helper["options"]
    flow = rest("POST", "/api/config/config_entries/flow", {"handler": "switch_as_x", "show_advanced_options": False})
    schema_keys = {f["name"] for f in flow.get("data_schema", [])}
    body = {k: v for k, v in opts.items() if k in schema_keys}
    res = rest("POST", f"/api/config/config_entries/flow/{flow['flow_id']}", body)
    if res.get("type") != "create_entry":
        raise RuntimeError(f"switch_as_x flow failed: {res}")
    return res["result"]["entry_id"]


async def migrate(title: str, dry: bool) -> None:
    async with WS() as ws:
        tp = next((e for e in entries("tplink") if e["title"] == title), None)
        if not tp:
            sys.exit(f"No tplink entry titled {title!r}")
        facts = ha_facts()
        snap = await snapshot(ws, tp, facts)
        host = snap["host"]
        existing_tapo = facts["tapo_hosts"].get(host)
        print(f"== {title}  host={host}  entities={len(snap['entities'])}  helpers={[h['title'] for h in snap['helpers']]}")
        for e in snap["entities"]:
            print(f"   {e['entity_id']:<55} uid={e['unique_id'][-30:]} expose={e['expose']}")
        if not host:
            sys.exit("Could not determine host; aborting")
        SNAP_DIR.mkdir(parents=True, exist_ok=True)
        snap_file = SNAP_DIR / f"{title.replace(' ', '_')}-{int(time.time())}.json"
        snap_file.write_text(json.dumps(snap, indent=2))
        print(f"   snapshot -> {snap_file}")
        if dry:
            print("   DRY RUN: nothing changed")
            return

        # 1. add to tapo_bulbs first (nothing is deleted if this fails)
        if existing_tapo:
            new_entry = {"entry_id": existing_tapo, "title": title}
            print(f"   reusing existing tapo_bulbs entry {existing_tapo} for {host}")
        else:
            new_entry = add_tapo_entry(host)
            print(f"   added tapo_bulbs entry {new_entry['entry_id']} ({new_entry['title']})")
        st = next((e for e in entries("tapo_bulbs") if e["entry_id"] == new_entry["entry_id"]), {})
        if st.get("state") != "loaded":
            sys.exit(f"   tapo_bulbs entry is {st.get('state')!r}, not loaded: stopping before removing tplink")

        # 2. remove the tplink entry (HA also removes wrapping switch_as_x helpers)
        rest("DELETE", f"/api/config/config_entries/entry/{tp['entry_id']}")
        print("   removed tplink entry")
        await asyncio.sleep(2)

        # 3. rename new entities back to the old IDs by unique_id
        new_ents = await entities_for_entry(ws, new_entry["entry_id"])
        by_uid = {e["unique_id"]: e for e in new_ents}
        missing = []
        for old in snap["entities"]:
            cur = by_uid.get(old["unique_id"])
            if not cur:
                missing.append(old["entity_id"])
                continue
            await restore_entity(ws, cur["entity_id"], old)
            print(f"   {cur['entity_id']} -> {old['entity_id']}")
        if missing:
            print(f"   NOTE: no tapo_bulbs entity for {missing} (feature not provided by the plugin)")

        if snap["device"]:
            devices = await ws.call("config/device_registry/list")
            dev = next((d for d in devices if new_entry["entry_id"] in (d.get("config_entries") or [])), None)
            if dev:
                await ws.call("config/device_registry/update", device_id=dev["id"],
                              area_id=snap["device"]["area_id"], name_by_user=snap["device"]["name_by_user"],
                              labels=snap["device"]["labels"] or [])

        # 4. rebuild switch_as_x helpers with their old entity IDs and settings
        for h in snap["helpers"]:
            hid = await make_switch_as_x(ws, h)
            hents = await entities_for_entry(ws, hid)
            for want, cur in zip(h["entities"], hents):
                await restore_entity(ws, cur["entity_id"], want)
                print(f"   rebuilt helper {h['title']}: {cur['entity_id']} -> {want['entity_id']}")

        # 5. verify
        await asyncio.sleep(3)
        for old in snap["entities"]:
            if old.get("disabled_by"):
                continue
            st = rest("GET", f"/api/states/{old['entity_id']}")
            if old["entity_id"].split(".")[0] in ("switch", "light", "fan"):
                print(f"   state {old['entity_id']}: {st.get('state')}")
        print("   DONE")


async def list_entries() -> None:
    for e in entries("tplink"):
        print(f"{e['title']:<32} state={e['state']:<12} disabled={e.get('disabled_by')}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("title", nargs="?")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--yes", action="store_true", help="required to make changes")
    ap.add_argument("--list", action="store_true")
    a = ap.parse_args()
    if a.list or not a.title:
        asyncio.run(list_entries())
        return
    if not a.dry_run and not a.yes:
        sys.exit("Refusing to change anything without --yes (use --dry-run to preview)")
    asyncio.run(migrate(a.title, a.dry_run))


if __name__ == "__main__":
    main()
