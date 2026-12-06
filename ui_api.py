"""JSON API + SPA bundle for the new panel (/app, /api/*). Reuses app.py's helpers.

The app module is taken from the handler's class (`sys.modules[type(h).__module__]`), so when app.py
runs as __main__ we share its DB connection and in-memory state (_pair codes) instead of re-importing it.
Login/logout stay on app.py's /login and /logout (same cookie, same throttle).
"""
import json, os, re, sys, threading, time

BUNDLE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ui", "index.html")


def _json(h, code, obj):
    h.send(code, json.dumps(obj), "application/json", [("Cache-Control", "no-store")])
    return True


def _dev_json(app, d, state):
    # conversations = contacts whose latest WhatsApp traffic went through this device
    n = app.q("select count(*) n from contacts where device_id=?", d["id"])[0]["n"]
    return {"id": d["id"], "alias": d["alias"], "number": d["number"], "status": state, "mode": d["mode"], "conversations": n,
            "assigned_user": d["assigned_user"], "last_open": d["last_open"], "created": d["created"],  # epoch s, watchdog/insert
            **{k: bool(d[k]) for k in FLAGS}}


FLAGS = ("lead_capture", "main", "ads_data", "transcriptions", "outbound_capture", "show_source_in", "show_source_out")


def handle(h, method, path):
    """Returns True when the request was answered. Called for /app and /api/* only."""
    app = sys.modules[type(h).__module__]
    if path == "/app":
        if method != "GET":
            return _json(h, 405, {"error": "method"})
        with open(BUNDLE, "rb") as f:
            return h.send(200, f.read(), "text/html; charset=utf-8", [("Cache-Control", "no-cache")]) or True
    w = h.who()
    if not w:
        return _json(h, 401, {"error": "auth"})
    if method == "POST" and "json" not in (h.headers.get("Content-Type") or ""):
        return _json(h, 415, {"error": "json required"})
    body = h.form() if method == "POST" else {}
    if path == "/api/me":
        if w == "admin":
            return _json(h, 200, {"role": "admin", "username": app.ADMIN_USER})
        t, access, user = h.member()
        if not t:
            return _json(h, 401, {"error": "auth"})
        return _json(h, 200, {"role": "tenant", "access": access, "user": user, "username": t["username"], "name": t["name"],
                              "location_id": t["location_id"], "team_numbers": t["team_numbers"] or "",
                              "plan": t["plan"], "device_limit": t["device_limit"], "provider_mode": app.provider_mode(t),
                              # GHL workflow 'Webhook' action URL for WhatsApp groups: + /send|create|add|remove|announce|launch
                              "group_action_url": f"{app.PUBLIC_URL}/ghl/action/{t['id']}/{app.groups.action_key(app.SECRET, t['id'])}"})
    if path.startswith("/api/admin/"):
        return _admin(h, app, method, path, body) if w == "admin" else _json(h, 404, {"error": "not found"})
    t, access, user = h.member()
    if not t:
        return _json(h, 404, {"error": "not found"})
    shared = _shared(h, app, t, user, method, path, body)  # operators: view groups/launches and send
    if shared is not None:
        return shared
    if access != "admin" and (method == "POST" or path == "/api/members"):
        return _json(h, 403, {"error": "Solo un administrador puede cambiar esto."})
    return _tenant(h, app, t, method, path, body)


def _shared(h, app, t, user, method, path, f):
    """Endpoints every panel user of the tenant may use. None = not one of them."""
    if path == "/api/schedules":
        if method == "GET":
            return _json(h, 200, {"schedules": app.groups.list_schedules(t)})
        st, out = app.groups.add_schedule(t, user, f)
        return _json(h, st, out)
    m = re.fullmatch(r"/api/schedules/(\d+)/cancel", path)
    if m and method == "POST":
        app.q("update schedules set status='cancelled' where id=? and tenant_id=? and status='pending'", int(m.group(1)), t["id"])
        return _json(h, 200, {"ok": True})
    return None


def _members(h, app, t, method, path, f):
    """Panel users of the tenant (admin only). The tenant's own login is the first admin and cannot be removed."""
    if path == "/api/members" and method == "GET":
        rows = app.q("select id, username, role, created from users where tenant_id=? order by id", t["id"])
        return _json(h, 200, {"members": [{"id": 0, "username": t["username"], "role": "admin", "owner": True}] +
                              [{**dict(r), "owner": False} for r in rows]})
    if path == "/api/members" and method == "POST":
        u, pw, role = str(f.get("username") or "").strip(), str(f.get("password") or ""), str(f.get("role") or "operator")
        if not re.fullmatch(r"[A-Za-z0-9._@-]{3,60}", u) or role not in ("admin", "operator"):
            return _json(h, 400, {"error": "Usuario de 3-60 caracteres (letras, números, . _ @ -) y rol admin u operador."})
        if len(pw) < 10:
            return _json(h, 400, {"error": "La contraseña debe tener al menos 10 caracteres."})
        if u == app.ADMIN_USER or app.q("select 1 from tenants where username=?", u):
            return _json(h, 409, {"error": "Ese usuario ya existe."})
        try:
            app.q("insert into users(tenant_id,username,pw_hash,role,created) values(?,?,?,?,?)", t["id"], u, app.hash_pw(pw), role, time.time())
        except Exception:  # UNIQUE
            return _json(h, 409, {"error": "Ese usuario ya existe."})
        return _json(h, 201, {"ok": True})
    m = re.fullmatch(r"/api/members/(\d+)/delete", path)
    if m and method == "POST":
        app.q("delete from users where id=? and tenant_id=?", int(m.group(1)), t["id"])
        return _json(h, 200, {"ok": True})
    return None


def _admin(h, app, method, path, f):
    m = re.fullmatch(r"/api/admin/tenants/(\d+)", path)
    if m and method == "POST":  # edit plan / device limit (the real ceiling is server RAM, see README)
        try:
            limit = max(1, min(50, int(f.get("device_limit"))))
        except (TypeError, ValueError):
            return _json(h, 400, {"error": "Límite de dispositivos no válido."})
        plan = str(f.get("plan") or "").strip()[:40] or "standard"
        app.q("update tenants set device_limit=?, plan=? where id=?", limit, plan, int(m.group(1)))
        if "events_inbound" in f:  # edits/deletes/reactions: False = contact notes (default), True = inbound messages
            app.q("update tenants set wa_events_inbound=? where id=?", 1 if f["events_inbound"] else 0, int(m.group(1)))
        if "group_hook" in f:  # group messages -> this URL (GHL Inbound Webhook trigger); "" = off
            hook = str(f["group_hook"] or "").strip()
            if hook and not (hook.startswith("https://") and app.public_url(hook)):
                return _json(h, 400, {"error": "La URL del webhook de grupos debe ser https y pública."})
            app.q("update tenants set group_hook=? where id=?", hook or None, int(m.group(1)))
        return _json(h, 200, {"ok": True})
    if path != "/api/admin/tenants":
        return _json(h, 404, {"error": "not found"})
    if method == "GET":
        rows = app.q("select t.*, (select count(*) from devices d where d.tenant_id=t.id) n from tenants t order by id")
        return _json(h, 200, {"tenants": [{"id": r["id"], "name": r["name"], "location_id": r["location_id"],
                                           "username": r["username"], "devices": r["n"], "device_limit": r["device_limit"],
                                           "plan": r["plan"], "oauth": bool(r["oauth_refresh"]),
                                           "events_inbound": bool(r["wa_events_inbound"])} for r in rows]})
    s = lambda k: str(f.get(k) or "").strip()
    if not (s("name") and s("location_id") and s("ghl_token") and s("username")):
        return _json(h, 400, {"error": "Rellena nombre, Location ID, token y usuario."})
    if len(str(f.get("password") or "")) < 10:
        return _json(h, 400, {"error": "La contraseña debe tener al menos 10 caracteres."})
    try:
        limit = max(1, min(50, int(f.get("device_limit") or 5)))
        app.q("insert into tenants(name,location_id,ghl_token,username,pw_hash,device_limit,plan,created) values(?,?,?,?,?,?,?,?)",
              s("name")[:80], s("location_id"), app.enc(s("ghl_token")), s("username"), app.hash_pw(str(f["password"])),
              limit, s("plan") or "standard", time.time())
    except ValueError:
        return _json(h, 400, {"error": "Límite de dispositivos no válido."})
    except Exception as e:  # sqlite IntegrityError: duplicate location/username
        return _json(h, 409, {"error": "Ya existe un cliente con ese usuario o Location ID." if "UNIQUE" in str(e) else type(e).__name__})
    return _json(h, 201, {"ok": True})


def _tenant(h, app, t, method, path, f):
    if path.startswith("/api/members"):
        return _members(h, app, t, method, path, f) or _json(h, 404, {"error": "not found"})
    if path == "/api/team" and method == "POST":  # team WhatsApp numbers: added + promoted to admin in new launch groups
        nums = app.groups.phones(str(f.get("numbers") or ""))[:20]
        app.q("update tenants set team_numbers=? where id=?", ", ".join("+" + n for n in nums) or None, t["id"])
        return _json(h, 200, {"ok": True, "numbers": len(nums)})
    m = re.fullmatch(r"/api/launches/([a-z0-9-]{1,40})/team", path)
    if m and method == "POST":  # apply the team to the existing groups of a launch (background, paced)
        threading.Thread(target=app.groups.apply_team_launch, args=(t, m.group(1)), daemon=True).start()
        return _json(h, 202, {"ok": True})
    if path == "/api/users" and method == "GET":  # GHL users of the location, for 'Asignar a'
        users = app.ghl_users(t)
        return _json(h, 200, {"users": users}) if users is not None else _json(h, 502, {"error": "GHL no deja leer los usuarios de la subcuenta."})
    if path == "/api/groups" and method == "GET":  # known groups: members, joins/leaves 7 d, launch link
        return _json(h, 200, {"groups": app.groups.panel_groups(t)})
    m = re.fullmatch(r"/api/groups/([0-9-]{5,40}@g\.us)/members\.csv", path)
    if m and method == "GET":
        csv = app.groups.members_csv(t, m.group(1))
        if csv is None:
            return _json(h, 404, {"error": "No se pudo leer ese grupo ahora (número desconectado o grupo desconocido)."})
        name = f"miembros-{m.group(1).split('@')[0]}.csv"
        return h.send(200, csv.encode("utf-8-sig"), "text/csv; charset=utf-8",
                      [("Content-Disposition", f'attachment; filename="{name}"'), ("Cache-Control", "no-store")]) or True
    if path == "/api/devices":
        if method == "GET":
            devs = app.q("select * from devices where tenant_id=? order by id", t["id"])
            out = [_dev_json(app, d, app.device_status(d)) for d in devs]
            # device_status may have filled in the number; re-read so the list shows it at once
            nums = {r["id"]: r["number"] for r in app.q("select id, number from devices where tenant_id=?", t["id"])}
            for d in out:
                d["number"] = nums.get(d["id"], d["number"])
            return _json(h, 200, {"devices": out, "limit": t["device_limit"]})
        lim = app.limit_error(t, app.q("select count(*) n from devices where tenant_id=?", t["id"])[0]["n"])
        if lim:
            return _json(h, 402 if lim == app.PENDING_MSG else 409, {"error": lim})
        inst, err = app.create_device(t, (str(f.get("alias") or "").strip() or "WhatsApp")[:60], bool(f.get("lead_capture", True)))
        if err:
            return _json(h, 502, {"error": err})
        return _json(h, 201, {"id": app.q("select id from devices where instance=?", inst)[0]["id"]})
    m = re.fullmatch(r"/api/devices/(\d+)(?:/(connect|pair|delete|update))?", path)
    if not m:
        return _json(h, 404, {"error": "not found"})
    d = app.q("select * from devices where id=? and tenant_id=?", int(m.group(1)), t["id"])
    if not d:
        return _json(h, 404, {"error": "not found"})  # same answer for missing and other tenants' devices
    d, action = d[0], m.group(2)
    if method == "GET" and not action:
        return _json(h, 200, _dev_json(app, d, app.device_status(d)))
    if method != "POST" or not action:
        return _json(h, 405, {"error": "method"})
    if action == "connect":  # same as GET /connect/<id>: a pairing-mode instance is recreated fresh for QR
        state = app.device_status(d)
        if state != "open" and d["mode"] == "pair" and d["instance"].startswith(app.PREFIX + "-"):
            err = app.recreate(d, "qr")
            if err:
                return _json(h, 502, {"error": err})
        return _json(h, 200, {"status": state})
    if action == "pair":
        code, err = app.pairing_code(d, str(f.get("number") or ""))
        return _json(h, 200, {"code": code}) if code else _json(h, 400, {"error": err})
    if action == "update":
        uid = str(f.get("assigned_user") or "").strip()
        if uid and uid not in {u["id"] for u in app.ghl_users(t) or []}:  # a bad id would make GHL refuse new leads
            return _json(h, 400, {"error": "Ese usuario no existe en la subcuenta."})
        if "alias" in f:
            app.q("update devices set alias=? where id=?", (str(f["alias"]).strip() or d["alias"])[:60], d["id"])
        if f.get("main"):  # only one main device per tenant
            app.q("update devices set main=0 where tenant_id=?", t["id"])
        for k in (k for k in FLAGS if k in f):  # k comes from FLAGS, never from the request
            app.q(f"update devices set {k}=? where id=?", 1 if f[k] else 0, d["id"])
        if "assigned_user" in f:  # GHL user id, or empty = nobody
            app.q("update devices set assigned_user=? where id=?", uid or None, d["id"])
        return _json(h, 200, {"ok": True})
    # delete: same as POST /device/delete
    if d["instance"].startswith(app.PREFIX + "-"):
        app.delete_instance(d["instance"])
        app.q("delete from devices where id=?", d["id"])
    return _json(h, 200, {"ok": True})
