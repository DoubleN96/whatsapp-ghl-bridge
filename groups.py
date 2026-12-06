"""WhatsApp groups from GHL workflows + launch links ("lanzamientos").

POST /ghl/action/<tenant>/<key>/<action>   action = send | create | add | remove | announce | launch
     Called by GHL's built-in workflow action "Webhook" (body = contact fields + customData) today, and by Marketplace
     custom workflow actions later (body = {data, extras, meta}): parse_action() reads both. <key> = action_key().
GET  /l/<tenant>/<slug>   one invite link for a launch: redirects to the first group with room, creates the next when
     all are full (announcement-only, owner-only: people join through the link, nobody is added by force).
Group messages -> tenant's group_hook (e.g. a GHL "Inbound Webhook" trigger URL) with group + author fields.
"""
import hashlib, hmac, re, sys, threading, time, unicodedata, urllib.parse

ACTIONS = ("send", "create", "add", "remove", "announce", "launch")
INFO_TTL = 60  # seconds a cached member count is trusted before asking WhatsApp again
WA_GROUP_MAX = 1024
_launch_mu = threading.Lock()  # ponytail: one lock for every launch link; per-launch locks if clicks get heavy


def _app():
    return sys.modules["__main__"]

# ---------------------------------------------------------------- pure logic (selfcheck)

def action_key(secret, tid):
    return hmac.new(secret.encode(), f"act:{tid}".encode(), hashlib.sha256).hexdigest()[:24]


def parse_action(body):
    """GHL 'Webhook' action (contact fields + customData) or Marketplace custom action ({data, extras}) ->
    (location_id, contact_id, contact_phone, fields)."""
    ex = body.get("extras") or {}
    f = body["data"] if isinstance(body.get("data"), dict) else body.get("customData") or {}
    loc = ex.get("locationId") or (body.get("location") or {}).get("id") or body.get("locationId") or ""
    fields = {str(k).lower(): ", ".join(map(str, v)) if isinstance(v, list) else str(v).strip() for k, v in f.items() if v is not None}
    return loc, ex.get("contactId") or body.get("contact_id") or "", body.get("phone") or "", fields


def phones(s):
    """'+1 555 555 0123, 15551…' -> ['15555550123', ...] (8-15 digits, deduplicated, order kept)."""
    out = []
    for p in re.split(r"[,;\n]+", s or ""):
        d = re.sub(r"\D", "", p)
        if 8 <= len(d) <= 15 and d not in out:
            out.append(d)
    return out


def truthy(v, default=False):
    v = str(v if v is not None else "").strip().lower()
    return default if not v else v in ("1", "true", "yes", "si", "sí", "on", "y", "s")


def slugify(s):
    s = unicodedata.normalize("NFKD", s or "").encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", "-", s).strip("-")[:40]


def pick_group(rows, cap):
    """Launch groups in creation order -> first one with room, or None (all full: create the next)."""
    return next((r for r in rows if (r["n"] or 0) < cap), None)


def clamp_cap(v):
    try:
        return max(2, min(WA_GROUP_MAX - 24, int(v)))  # margin under WhatsApp's 1024: counts lag up to INFO_TTL
    except (TypeError, ValueError):
        return 250


def hook_body(group_jid, subject, msg):
    """Group message -> payload for the tenant's group_hook (fields a GHL workflow can map)."""
    return {"event": "whatsapp_group_message", "group_id": group_jid, "group_name": subject or "",
            "author_name": msg.get("author") or "", "author_phone": msg.get("author_phone") or "",
            "message": msg.get("body") or "", "from_me": bool(msg.get("from_me")), "message_id": msg.get("wa_id") or ""}

# ---------------------------------------------------------------- WhatsApp side

def _qj(jid):
    return urllib.parse.quote(jid)


def group_info(dev, jid):
    a = _app()
    st, r = a.evo("GET", f"/group/findGroupInfos/{dev['instance']}?groupJid={_qj(jid)}", timeout=15)
    if st == 404 and "item-not-found" in str(r):  # the linked number is not in that group any more
        mark_gone(jid)
    return r if st == 200 and isinstance(r, dict) else None


def mark_gone(jid):
    """Launch group the linked number left / was removed from / that was deleted: the launch link never sends people there."""
    if _app().q("select 1 from launch_groups where jid=? and not gone", jid):
        _app().q("update launch_groups set gone=1 where jid=?", jid)
        _app().log("launch group gone", jid)


def create_group(dev, name, parts, announce):
    """-> (jid, invite_url, error). No participants = owner-only group (Evolution needs one: the device itself)."""
    a = _app()
    own = re.sub(r"\D", "", dev["number"] or "")
    st, r = a.evo("POST", f"/group/create/{dev['instance']}", {"subject": name[:100], "participants": parts or [own]}, timeout=40)
    jid = r.get("id") if isinstance(r, dict) else None
    if not jid:
        return None, None, f"No se pudo crear el grupo (Evolution {st}: {str(r)[:160]})"
    if announce:
        a.evo("POST", f"/group/updateSetting/{dev['instance']}?groupJid={_qj(jid)}", {"action": "announcement"})
    st, r = a.evo("GET", f"/group/inviteCode/{dev['instance']}?groupJid={_qj(jid)}")
    return jid, (r or {}).get("inviteUrl"), None


def find_groups(t, dev, ref, contact_id=""):
    """Group reference -> [jid]: a jid, a launch (all its groups), an exact group name, or (empty ref) the workflow's
    contact when that contact is a WhatsApp group."""
    a = _app()
    ref = (ref or "").strip()
    if not ref:
        r = a.q("select phone from contacts where tenant_id=? and contact_id=? and phone like '%@g.us'", t["id"], contact_id or "-")
        return [r[0]["phone"]] if r else []
    if a.is_group(ref):
        return [ref]
    L = a.q("select id from launches where tenant_id=? and slug=?", t["id"], slugify(ref))
    if L:
        return [r["jid"] for r in a.q("select jid from launch_groups where launch_id=? order by created", L[0]["id"])]
    # Never /group/fetchAllGroups: on a number with many groups it fires one metadata query per group and WhatsApp
    # answers rate-overlimit (429, seen 06/12). Names resolve only among groups the bridge already knows.
    known = [r["phone"] for r in a.q("select phone from contacts where tenant_id=? and phone like '%@g.us'", t["id"])]
    known += [r["jid"] for r in a.q("select g.jid from launch_groups g join launches l on l.id=g.launch_id where l.tenant_id=?", t["id"])]
    want = ref.casefold()
    return [j for j in dict.fromkeys(known) if (subject(dev, j) or "").strip().casefold() == want]


META_TTL = 600  # group metadata (subject, members) is asked to WhatsApp at most once per 10 min per group
_meta = {}  # jid -> (findGroupInfos dict or None, fetched at); ponytail: in-memory, never evicted (a few dozen groups per tenant)


def meta(dev, jid, fetch=True, now=None):
    """Cached group metadata -> (info or None, fetched at). Per known group only, never fetchAllGroups."""
    now = now or time.time()
    info, at = _meta.get(jid, (None, 0))
    if fetch and dev and now - at > META_TTL:
        info, at = group_info(dev, jid), now
        _meta[jid] = (info, at)
    return info, at


def subject(dev, jid, now=None):
    return (meta(dev, jid, now=now)[0] or {}).get("subject")


def record_out(t, dev, jid, text):
    """Show a message the bridge sent to a group in that group's GHL conversation (no delivery: direction outbound)."""
    a = _app()
    if not (a.provider_mode(t) and a.GHL_PROVIDER_ID and text):
        return
    with a.contact_lock(t["id"], jid):
        cid, conv = a.ensure_contact(t, dev, jid, "")
    if conv:
        st, r = a.ghl(t, "POST", "/conversations/messages/inbound", {"type": "Custom", "conversationProviderId": a.GHL_PROVIDER_ID,
                                                                     "direction": "outbound", "message": text, "conversationId": conv})
        a.log("group action recorded", jid, st)


def send_groups(t, dev, jids, text, att):
    """Paced like every other send (SEND_GAP/JITTER/MAX_PER_HOUR per device): one message per group, in order."""
    a = _app()
    for jid in jids:
        ok, st, r, err = a.deliver(dev, jid, {"body": text, "attachments": [att] if att else []}, "group-action")
        a.log("group action send", jid, "ok" if ok else err)
        if ok:
            record_out(t, dev, jid, text)

# ---------------------------------------------------------------- launches

def launch_url(t, slug):
    return f"{_app().PUBLIC_URL}/l/{t['id']}/{slug}"


def new_launch_group(L, dev, k):
    jid, inv, err = create_group(dev, f"{L['name']} #{k}", [], L["announce"])
    if jid:
        a = _app()
        a.q("insert into launch_groups(launch_id,jid,invite,n,checked,created) values(?,?,?,1,?,?)", L["id"], jid, inv, time.time(), time.time())
        t = a.q("select * from tenants where id=?", L["tenant_id"])[0]
        threading.Thread(target=after_create, args=(t, dev, jid, L["slug"]), daemon=True).start()  # the link answers at once
    return jid, inv, err


def after_create(t, dev, jid, slug):
    try:
        launch_contact(t, dev, jid, slug)
        apply_team(t, dev, jid)
    except Exception as e:
        _app().log("launch group setup error", jid, repr(e)[:200])


def launch_contact(t, dev, jid, slug):
    """Launch group -> its GHL contact «Grupo · <name> #n» right away (not at the first message), tagged lanzamiento:<slug>,
    so join/leave notes and messages land from minute one. Idempotent: an existing contact only gets the tag."""
    a = _app()
    with a.contact_lock(t["id"], jid):
        cid, conv = a.ensure_contact(t, dev, jid, "")
    if cid:
        a.ghl(t, "POST", f"/contacts/{cid}/tags", {"tags": [f"lanzamiento:{slug}"]})
    a.log("launch contact", t["id"], jid, cid)
    return cid


TEAM_WHY = {"403": "su privacidad no deja que le añadan", "408": "salió hace poco de este grupo",
            "400": "no está en WhatsApp", "404": "no está en WhatsApp", "451": "no está en WhatsApp",  # 451 seen 06/12 for +1 500 555 0006
            "401": "WhatsApp no deja añadirle"}


def team_report(nums, st, r):
    """Evolution updateParticipant answer -> {number: None (ok) | reason}. Baileys gives [{status, jid}] per participant;
    matched by number, else by position (a reply jid can be an @lid)."""
    if st not in (200, 201):
        return {n: f"error de WhatsApp ({st})" for n in nums}
    items = [x for x in (r or {}).get("updateParticipants") or [] if isinstance(x, dict)] if isinstance(r, dict) else []
    by = {re.sub(r"\D", "", str(x.get("jid") or "").split("@")[0]): str(x.get("status")) for x in items}
    out = {}
    for i, n in enumerate(nums):
        s = by.get(n) or (str(items[i].get("status")) if len(items) == len(nums) else "200")
        out[n] = None if s in ("200", "409") else TEAM_WHY.get(s, f"no se pudo añadir ({s})")
    return out


def apply_team(t, dev, jid):
    """Tenant's team numbers -> added to one launch group and promoted to admin. Problems (privacy, not on WhatsApp...)
    are only reported in the panel (team_issues), never worked around with invite messages."""
    a = _app()
    own = re.sub(r"\D", "", dev["number"] or "")
    nums = [n for n in phones(t["team_numbers"] or "") if n != own]
    if not nums:
        return {}
    path = f"/group/updateParticipant/{dev['instance']}?groupJid={_qj(jid)}"
    rep = team_report(nums, *a.evo("POST", path, {"action": "add", "participants": nums}, timeout=30))
    ok = [n for n in nums if rep[n] is None]
    if ok:
        time.sleep(a.SEND_GAP_S)  # same spacing as messages: two group changes in a row, not a burst
        st, r = a.evo("POST", path, {"action": "promote", "participants": ok}, timeout=30)
        for n, why in team_report(ok, st, r).items():
            rep[n] = why and "añadido, pero no se pudo hacer admin"
    issues = {n: why for n, why in rep.items() if why}
    a.q("update launch_groups set team_issues=? where jid=?", a.json.dumps(issues, ensure_ascii=False) if issues else None, jid)
    a.log("launch team", t["id"], jid, len(nums), "issues", len(issues))
    return issues


def apply_team_launch(t, slug):
    """Panel button: the team to every live group of a launch, one group at a time."""
    a = _app()
    L = a.q("select * from launches where tenant_id=? and slug=?", t["id"], slug)
    dev = L and a.q("select * from devices where id=?", L[0]["device_id"])
    if not dev:
        return
    for g in a.q("select jid from launch_groups where launch_id=? and not gone order by created", L[0]["id"]):
        apply_team(t, dev[0], g["jid"])
        time.sleep(a.SEND_GAP_S)


def is_launch(t, jid):
    return bool(_app().q("select 1 from launch_groups g join launches l on l.id=g.launch_id where l.tenant_id=? and g.jid=?", t["id"], jid))


def backfill_launch_contacts():
    """Boot (after the watchdog stamped live devices): launch groups created before this existed get their contact + tag
    (findGroupInfos only for groups without a contact, never fetchAll; existing contacts just get the tag again)."""
    a = _app()
    time.sleep(90)
    rows = a.q("select l.tenant_id, l.slug, l.device_id, g.jid from launch_groups g join launches l on l.id=g.launch_id "
               "where not g.gone")
    for r in rows:
        t, dev = a.q("select * from tenants where id=?", r["tenant_id"]), a.q("select * from devices where id=?", r["device_id"])
        if t and dev and live(dev[0]):
            launch_contact(t[0], dev[0], r["jid"], r["slug"])
            time.sleep(2)


def join_target(L, dev, now=None):
    """Invite URL of the first launch group with room; refreshes stale member counts; creates the next group when all
    are full. -> (url, error)."""
    a = _app()
    now = now or time.time()
    with _launch_mu:
        rows = [dict(r) for r in a.q("select * from launch_groups where launch_id=? order by created", L["id"])]
        for r in rows:
            if r["gone"] or (r["n"] or 0) >= L["cap"]:
                continue
            if now - (r["checked"] or 0) > INFO_TTL:
                info = group_info(dev, r["jid"])
                if info:
                    r["n"] = int(info.get("size") or len(info.get("participants") or []))
                    a.q("update launch_groups set n=?, checked=? where launch_id=? and jid=?", r["n"], now, L["id"], r["jid"])
                elif a.q("select 1 from launch_groups where jid=? and gone", r["jid"]):
                    continue  # just found out the linked number is not in it
            g = pick_group([r], L["cap"])
            if g and g["invite"]:
                return g["invite"], None
        jid, inv, err = new_launch_group(L, dev, len(rows) + 1)
        return inv, err if not inv else None


def launch(t, dev, f):
    a = _app()
    name = (f.get("name") or f.get("group") or "").strip()[:80]
    slug = slugify(f.get("slug") or name)
    if not slug:
        return 400, {"error": "Falta el nombre del lanzamiento (campo name)."}
    L = a.q("select * from launches where tenant_id=? and slug=?", t["id"], slug)
    if not L:
        a.q("insert into launches(tenant_id,slug,name,device_id,cap,announce,created) values(?,?,?,?,?,?,?)", t["id"], slug, name,
            dev["id"], clamp_cap(f.get("cap")), 1 if truthy(f.get("announcement"), True) else 0, time.time())
        L = a.q("select * from launches where tenant_id=? and slug=?", t["id"], slug)
        jid, inv, err = new_launch_group(L[0], dev, 1)
        if err:
            return 502, {"error": err}
    groups = a.q("select jid, invite, n from launch_groups where launch_id=? order by created", L[0]["id"])
    return 200, {"ok": True, "link": launch_url(t, slug), "cap": L[0]["cap"], "groups": [dict(g) for g in groups]}

# ---------------------------------------------------------------- HTTP

def tenant_for(tid, key, loc):
    a = _app()
    t = a.q("select * from tenants where id=?", tid)
    if not t or not hmac.compare_digest(key, action_key(a.SECRET, tid)):
        return None
    return t[0] if not loc or loc == t[0]["location_id"] else None  # a URL copied into another sub-account fails


def pick_device(t, alias):
    a = _app()
    devs = a.q("select * from devices where tenant_id=? order by id", t["id"])
    by = [d for d in devs if alias and (d["alias"] or "").casefold() == alias.casefold()]
    return by[0] if by else a.main_device(devs)


def run_action(t, action, contact_id, contact_phone, f):
    """-> (http status, json). Long sends run in the background (GHL webhooks time out); the rest answer inline."""
    a = _app()
    dev = pick_device(t, f.get("device", ""))
    if not dev:
        return 409, {"error": "No hay ningún WhatsApp vinculado."}
    if action == "launch":
        return launch(t, dev, f)
    if action == "create":
        parts = phones(f.get("participants", ""))
        if truthy(f.get("add_contact")) and contact_phone:
            parts += [p for p in phones(contact_phone) if p not in parts]
        name = (f.get("name") or f.get("group") or "").strip()
        if not name:
            return 400, {"error": "Falta el nombre del grupo (campo name)."}
        jid, inv, err = create_group(dev, name, parts[:50], truthy(f.get("announcement")))  # ponytail: 50 = ban-safe cap per call
        return (502, {"error": err}) if err else (200, {"ok": True, "group_id": jid, "invite_link": inv, "participants": len(parts[:50])})
    jids = find_groups(t, dev, f.get("group", ""), contact_id)
    if not jids:
        return 404, {"error": "No encuentro ese grupo (usa el nombre exacto, el id …@g.us o el nombre del lanzamiento)."}
    if action == "send":
        text, att = f.get("message", ""), f.get("attachment", "")
        if not (text or att):
            return 400, {"error": "Falta el mensaje (campo message)."}
        threading.Thread(target=send_groups, args=(t, dev, jids, text, att), daemon=True).start()
        return 202, {"ok": True, "queued": len(jids)}
    if action == "announce":
        on = truthy(f.get("announcement", "1"), True)
        res = [a.evo("POST", f"/group/updateSetting/{dev['instance']}?groupJid={_qj(j)}",
                     {"action": "announcement" if on else "not_announcement"})[0] for j in jids]
        return 200, {"ok": all(s in (200, 201) for s in res), "groups": len(jids)}
    nums = phones(f.get("phone") or contact_phone)  # add / remove: the workflow's contact unless a phone is given
    if not nums:
        return 400, {"error": "El contacto no tiene teléfono."}
    st, r = a.evo("POST", f"/group/updateParticipant/{dev['instance']}?groupJid={_qj(jids[0])}",
                  {"action": action, "participants": nums}, timeout=30)
    return (200 if st in (200, 201) else 502), {"ok": st in (200, 201), "result": r}


def mkt_key(secret):
    """Header X-Stratoma-Key set in the dev portal on every custom action / trigger subscription (one URL for all installs)."""
    return action_key(secret, "marketplace")


GHL_HOSTS = (".leadconnectorhq.com", ".gohighlevel.com", ".msgsndr.com")


def ghl_target(u):
    p = urllib.parse.urlparse(u or "")
    return p.scheme == "https" and any(("." + (p.hostname or "")).endswith(s) for s in GHL_HOSTS)


def trigger_sub(body):
    """Custom trigger lifecycle (CREATED/UPDATED/DELETED) -> (location_id, trigger_id, target_url or None to delete)."""
    td, ex = body.get("triggerData") or {}, body.get("extras") or {}
    tgt = td.get("targetUrl") if td.get("eventType") in ("CREATED", "UPDATED") else None
    return ex.get("locationId") or "", td.get("id") or "", tgt if ghl_target(tgt) else None


def mkt(h, path, a):
    """POST /ghl/mkt/action/<action> (custom workflow action) and /ghl/mkt/trigger (custom trigger subscription)."""
    if not hmac.compare_digest(h.headers.get("X-Stratoma-Key") or "", mkt_key(a.SECRET)):
        return h.send(401, '{"error":"key"}', "application/json") or True
    try:
        body = h.form()
    except ValueError:
        return h.send(400, '{"error":"json"}', "application/json") or True
    body = body if isinstance(body, dict) else {}
    if path == "/ghl/mkt/trigger":
        loc, tid, tgt = trigger_sub(body)
        t = a.q("select id from tenants where location_id=?", loc)
        if not (t and tid):
            return h.send(404, '{"error":"location"}', "application/json") or True
        if tgt:
            a.q("insert or replace into trigger_subs(id, tenant_id, target_url, created) values(?,?,?,?)", tid, t[0]["id"], tgt, time.time())
        else:
            a.q("delete from trigger_subs where id=? and tenant_id=?", tid, t[0]["id"])
        a.log("trigger sub", t[0]["id"], tid, "on" if tgt else "off")
        return h.send(200, '{"ok":true}', "application/json") or True
    action = path.rsplit("/", 1)[-1]
    loc, cid, phone, f = parse_action(body)
    if not loc:  # the dev portal's "Test your request" posts only the flat field values, without extras
        return h.send(400, '{"error":"Sin extras.locationId: ejecuta la acción desde un workflow de la subcuenta."}', "application/json") or True
    t = a.q("select * from tenants where location_id=?", loc)
    if not t or action not in ACTIONS:
        return h.send(404, '{"error":"not found"}', "application/json") or True
    t = t[0]
    if cid and not phone and action in ("create", "add", "remove"):
        st, r = a.ghl(t, "GET", f"/contacts/{cid}")
        phone = (r.get("contact") or {}).get("phone") or "" if st == 200 else ""
    try:
        st, out = run_action(t, action, cid, phone, f)
    except Exception as e:
        a.log("mkt action error", action, repr(e)[:200])
        st, out = 500, {"error": f"Error interno ({type(e).__name__})"}
    a.log("mkt action", t["id"], action, st)
    return h.send(st, a.json.dumps(out, ensure_ascii=False), "application/json") or True


def handle(h, method, path):
    """Routes /ghl/action/... and /ghl/mkt/... (POST) and /l/... (GET). Returns True when answered."""
    a = _app()
    if method == "POST" and path.startswith("/ghl/mkt/"):
        return mkt(h, path, a)
    m = re.fullmatch(r"/ghl/action/(\d+)/([0-9a-f]{24})/(\w+)", path)
    if m and method == "POST":
        try:
            body = h.form()
        except ValueError:
            return h.send(400, '{"error":"json"}', "application/json") or True
        loc, cid, phone, f = parse_action(body if isinstance(body, dict) else {})
        t = tenant_for(int(m.group(1)), m.group(2), loc)
        if not t or m.group(3) not in ACTIONS:
            return h.send(404, '{"error":"not found"}', "application/json") or True
        try:
            st, out = run_action(t, m.group(3), cid, phone, f)
        except Exception as e:  # never a 500 page into a GHL execution log
            a.log("group action error", m.group(3), repr(e)[:200])
            st, out = 500, {"error": f"Error interno ({type(e).__name__})"}
        a.log("group action", t["id"], m.group(3), st)
        return h.send(st, a.json.dumps(out, ensure_ascii=False), "application/json") or True
    m = re.fullmatch(r"/l/(\d+)/([a-z0-9-]{1,40})", path)
    if m and method == "GET":
        L = a.q("select * from launches where tenant_id=? and slug=?", int(m.group(1)), m.group(2))
        dev = L and a.q("select * from devices where id=?", L[0]["device_id"])
        if not dev:
            return h.send(404, a.page("Enlace no válido", "<p>Este enlace de grupo no existe.</p>")) or True
        url, err = join_target(L[0], dev[0])
        if not url:
            a.log("launch link failed", m.group(1), m.group(2), err)
            return h.send(503, a.page("Un momento", "<p>Estamos preparando el grupo. Vuelve a intentarlo en unos segundos.</p>")) or True
        return h.send(302, "", headers=[("Location", url), ("Cache-Control", "no-store")]) or True
    return False


def fire_hook(t, dev, msg):
    """Group message -> tenant's group_hook (GHL Inbound Webhook trigger URL), best effort, in the webhook thread."""
    if hooks_on(t):
        post_hooks(t, hook_body(msg["phone"], subject(dev, msg["phone"]), msg), msg.get("wa_id"))


def hooks_on(t):
    return bool((t["group_hook"] and _app().public_url(t["group_hook"])) or has_subs(t))


def post_hooks(t, body, ref, subs=True):
    a = _app()
    url = t["group_hook"]
    if url and a.public_url(url):
        st, r = a.http("POST", url, {"User-Agent": "wa-ghl-bridge/1.0"}, body, timeout=10)
        a.log("group hook", t["id"], body["event"], ref, st)
    for s in has_subs(t) if subs else []:  # Marketplace custom trigger «Mensaje nuevo en grupo de WhatsApp»: GHL applies the workflow filters
        st, r = a.http("POST", s["target_url"], {"Authorization": "Bearer " + a.bearer(t), "Version": "2021-07-28",
                       "User-Agent": "wa-ghl-bridge/1.0"}, body, timeout=10)
        a.log("group trigger", t["id"], s["id"], body["event"], st)


def has_subs(t):
    return _app().q("select id, target_url from trigger_subs where tenant_id=?", t["id"])

# ---------------------------------------------------------------- join / leave alerts (Evolution GROUP_PARTICIPANTS_UPDATE)

GP_EVENT = {"add": "join", "remove": "leave", "promote": "promote", "demote": "demote"}
GP_NOTE = {"join": "👋 Entró", "leave": "🚪 Salió", "promote": "⭐ Ahora es admin", "demote": "▫️ Ya no es admin"}
GP_DELTA = {"join": 1, "leave": -1}


def _s(v):
    return v if isinstance(v, str) else ""


def parse_participants(payload):
    """Evolution group-participants.update -> (group jid, event, [{phone, name}]) or None.
    Baileys 7 sends participants as objects {id, phoneNumber, admin}; Evolution 2.3.7 then fails to match them for its
    participantsData ('[object Object]'), so phones come from the objects, or from participantsData when it holds a real
    jid. An @lid without a phone jid gets phone '' (shown as a hidden number), never the lid digits."""
    if payload.get("event") not in ("group-participants.update", "GROUP_PARTICIPANTS_UPDATE"):
        return None
    d = payload.get("data") or {}
    ev, gid = GP_EVENT.get(d.get("action")), _s(d.get("id"))
    if not (ev and gid.endswith("@g.us")):
        return None
    extra = {x["jid"]: x for x in d.get("participantsData") or [] if isinstance(x, dict) and isinstance(x.get("jid"), str)}
    people = []
    for p in d.get("participants") or []:
        p = p if isinstance(p, dict) else {"id": p}
        x = extra.get(_s(p.get("id")), {})
        alt = _s(p.get("phoneNumber")) or _s(p.get("participantAlt")) or _s(x.get("phoneNumber"))
        phone = _app().jid_to_phone({"remoteJidAlt": alt, "remoteJid": _s(p.get("id"))}) or ""
        pid = _s(p.get("id"))
        people.append({"phone": phone, "name": _s(p.get("name")) or _s(p.get("notify")) or _s(x.get("name")),
                       "lid": pid if pid.endswith("@lid") else _s(p.get("lid"))})
    return gid, ev, people


def who(p):
    n, ph = p.get("name"), p.get("phone")
    return f"{n} ({ph})" if n and ph else n or ph or "número oculto"


def note_text(ev, people):
    return "\n".join(f"{GP_NOTE[ev]}: {who(p)}" for p in people)


def tally(evs, jid, since):
    """Stored events -> (joins, leaves) of one group after `since`."""
    sel = [e["event"] for e in evs if e["jid"] == jid and e["at"] > since]
    return sel.count("join"), sel.count("leave")


def contact_name(t, phone):
    """Name of a participant the bridge already knows as a GHL contact ('' otherwise: no lookups for strangers)."""
    a = _app()
    r = phone and a.q("select contact_id from contacts where tenant_id=? and phone=?", t["id"], phone)
    if not r:
        return ""
    st, c = a.ghl(t, "GET", f"/contacts/{r[0]['contact_id']}")
    c = (c.get("contact") or {}) if st == 200 and isinstance(c, dict) else {}
    return c.get("contactName") or c.get("name") or " ".join(filter(None, [c.get("firstName"), c.get("lastName")]))


def lid_phone(lid, rows, info):
    """@lid -> phone from earlier events of the same person or from group metadata participants ({id, phoneNumber}), else ''."""
    if not lid:
        return ""
    hit = next((r["phone"] for r in rows if r["lid"] == lid and r["phone"]), "")
    for p in (info or {}).get("participants") or []:
        if not hit and _s(p.get("id")) == lid:
            hit = _app().jid_to_phone({"remoteJidAlt": _s(p.get("phoneNumber"))}) or ""
    return hit


def resolve_lids(t, dev, jid, ev, people):
    """WhatsApp often sends a leave (and some joins) with only the @lid. Look it up in this tenant's stored events, then in
    the cached metadata of that group; a join may refresh that one group's metadata (at most once per INFO_TTL, never
    fetchAllGroups) because the newcomer is in the member list right after joining. A leaver is not, so no fetch then."""
    if all(p["phone"] or not p.get("lid") for p in people):
        return people
    a = _app()
    rows = a.q("select lid, phone from group_events where tenant_id=? and lid<>'' and phone<>'' order by at desc", t["id"])
    info, at = meta(dev, jid, fetch=False)
    if ev == "join" and live(dev) and time.time() - at > INFO_TTL and any(not lid_phone(p.get("lid"), rows, info) for p in people):
        _meta.pop(jid, None)
        info, at = meta(dev, jid)
    return [{**p, "phone": p["phone"] or lid_phone(p.get("lid"), rows, info)} for p in people]


def record_events(tid, jid, ev, people, now):
    a = _app()
    for p in people:
        a.q("insert into group_events(tenant_id,jid,event,phone,name,at,lid) values(?,?,?,?,?,?,?)", tid, jid, ev, p["phone"], p["name"],
            now, p.get("lid") or "")
    d = GP_DELTA.get(ev, 0) * len(people)
    if d:  # the launch link trusts this count at once instead of waiting for the next INFO_TTL refresh
        a.q("update launch_groups set n=max(1, coalesce(n,1)+?), checked=? where jid=? and launch_id in "
            "(select id from launches where tenant_id=?)", d, now, jid, tid)


def on_participants(instance, gp):
    """Join/leave/promote/demote -> stored event + launch count, note on the group's GHL contact (a note, not an inbound
    message: no customer_reply workflows), and for join/leave the tenant group hook with event=join|leave (never the Marketplace
    message trigger: it would run message workflows on joins)."""
    a = _app()
    jid, ev, people = gp
    dev = a.q("select * from devices where instance=?", instance)
    if not dev:
        return
    dev = dev[0]
    me = [p for p in people if p["phone"] and p["phone"] == dev["number"]]  # the linked number itself
    if me and ev == "leave":
        mark_gone(jid)
    people = [p for p in people if p not in me]
    if not people:
        return
    t = a.q("select * from tenants where id=?", dev["tenant_id"])[0]
    people = resolve_lids(t, dev, jid, ev, people)
    people = [{**p, "name": p["name"] or contact_name(t, p["phone"])} for p in people]
    record_events(t["id"], jid, ev, people, time.time())
    row = a.q("select contact_id from contacts where tenant_id=? and phone=?", t["id"], jid)
    if row and row[0]["contact_id"]:
        st, r = a.ghl(t, "POST", f"/contacts/{row[0]['contact_id']}/notes", {"body": f"{note_text(ev, people)}\nDispositivo: {dev['alias']}"})
        a.log("group members", t["id"], jid, ev, len(people), "-> note", st)
    if ev in ("join", "leave") and t["group_hook"] and a.public_url(t["group_hook"]):  # not the message trigger subs
        subj = subject(dev, jid)
        for p in people:
            body = hook_body(jid, subj, {"author": p["name"], "author_phone": p["phone"], "body": f"{GP_NOTE[ev]}: {who(p)}"})
            post_hooks(t, {**body, "event": ev, "phone": p["phone"], "name": p["name"]}, jid, subs=False)

# ---------------------------------------------------------------- panel: known groups, member CSV


def live(dev, now=None):
    """Device open recently (watchdog stamps last_open every 60 s): never ask Evolution about a closed socket."""
    return bool(dev) and (now or time.time()) - (dev["last_open"] or 0) < 180


def known_groups(t):
    """GHL group contacts + launch groups -> {jid: group dict with a private '_dev'}."""
    a = _app()
    devs = {d["id"]: d for d in a.q("select * from devices where tenant_id=?", t["id"])}
    main = a.main_device(list(devs.values())) if devs else None
    out, k = {}, {}
    for r in a.q("select l.slug, l.name, l.device_id, l.cap, g.jid, g.n, g.gone, g.team_issues from launch_groups g "
                 "join launches l on l.id=g.launch_id where l.tenant_id=? order by l.id, g.created", t["id"]):
        k[r["slug"]] = k.get(r["slug"], 0) + 1
        out[r["jid"]] = {"jid": r["jid"], "name": f"{r['name']} #{k[r['slug']]}", "members": r["n"], "contact_id": None,
                         "launch": {"name": r["name"], "slug": r["slug"], "cap": r["cap"], "link": launch_url(t, r["slug"])},
                         "gone": bool(r["gone"]), "team_issues": a.json.loads(r["team_issues"]) if r["team_issues"] else {},
                         "_dev": devs.get(r["device_id"]) or main}
    for r in a.q("select phone, contact_id, device_id from contacts where tenant_id=? and phone like '%@g.us'", t["id"]):
        g = out.setdefault(r["phone"], {"jid": r["phone"], "name": None, "members": None, "launch": None,
                                        "_dev": devs.get(r["device_id"]) or main})
        g["contact_id"] = r["contact_id"]
    return out


def panel_groups(t, budget=8, now=None):
    """Panel list. Metadata is fetched lazily (only here, only known groups, 10-min cache, at most `budget` WhatsApp
    queries per call: the rest fill in on the next refresh). Counts = cached size + joins - leaves since that fetch."""
    a = _app()
    now = now or time.time()
    evs = [dict(r) for r in a.q("select jid, event, at from group_events where tenant_id=? and at>?", t["id"], now - 7 * 86400)]
    out = []
    for g in known_groups(t).values():
        dev = g.pop("_dev")
        if not g["launch"]:
            stale = now - _meta.get(g["jid"], (None, 0))[1] > META_TTL
            info, at = meta(dev, g["jid"], fetch=stale and budget > 0 and live(dev, now), now=now)
            budget -= stale and live(dev, now)
            if info:
                j, l = tally(evs, g["jid"], at)
                g["name"] = info.get("subject") or g["name"]
                g["members"] = int(info.get("size") or len(info.get("participants") or [])) + j - l
        g["joins_7d"], g["leaves_7d"] = tally(evs, g["jid"], now - 7 * 86400)
        out.append(g)
    return sorted(out, key=lambda g: (g["launch"] is None, -(g["joins_7d"] + g["leaves_7d"])))


def csv_text(rows):
    import csv, io
    buf = io.StringIO()
    w = csv.writer(buf)
    for r in rows:  # names come from WhatsApp users: never let a spreadsheet run them as formulas
        w.writerow(["'" + c if isinstance(c, str) and c[:1] and c[0] in "=+-@" and not re.fullmatch(r"\+\d+", c) else c for c in r])
    return buf.getvalue()


def members_csv(t, jid):
    """Members of one known group as CSV (phone, name, admin, GHL contact id), or None (unknown group / no answer)."""
    a = _app()
    g = known_groups(t).get(jid)
    if not g or not live(g["_dev"]):
        return None
    info, at = meta(g["_dev"], jid)
    if not info:
        return None
    cids = {r["phone"]: r["contact_id"] for r in a.q("select phone, contact_id from contacts where tenant_id=?", t["id"])}
    names = {r["phone"]: r["name"] for r in a.q("select phone, name from group_events where tenant_id=? and name<>'' order by at", t["id"])}
    rows = [("telefono", "nombre", "admin", "ghl_contact_id")]
    for p in info.get("participants") or []:
        ph = a.jid_to_phone({"remoteJidAlt": _s(p.get("phoneNumber")), "remoteJid": _s(p.get("id"))}) or ""
        rows.append((ph or "número oculto", names.get(ph, ""), _s(p.get("admin")), cids.get(ph, "") if ph else ""))
    return csv_text(rows)


# ---------------------------------------------------------------- scheduled broadcasts (panel)

TZ = "Europe/Madrid"


def parse_when(s, now, tz=TZ):
    """'2026-12-07T10:30' (panel datetime-local, Madrid time) -> epoch, or an error text."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    try:
        at = datetime.strptime(str(s)[:16], "%Y-%m-%dT%H:%M").replace(tzinfo=ZoneInfo(tz)).timestamp()
    except ValueError:
        return None, "Fecha y hora no válidas."
    if at < now - 60:
        return None, "Esa hora ya ha pasado."
    if at > now + 90 * 86400:
        return None, "Como mucho 90 días vista."
    return at, None


def schedule_targets(t, target):
    """'launch:<slug>' (its live groups) | 'group:<jid>' (a known group) -> (device, [jid], label) or (None, [], error)."""
    a = _app()
    kind, _, ref = str(target or "").partition(":")
    if kind == "launch":
        L = a.q("select * from launches where tenant_id=? and slug=?", t["id"], ref)
        dev = L and a.q("select * from devices where id=?", L[0]["device_id"])
        jids = [r["jid"] for r in a.q("select jid from launch_groups where launch_id=? and not gone order by created", L[0]["id"])] if L else []
        return (dev[0], jids, f"{L[0]['name']} (todos sus grupos)") if dev and jids else (None, [], "Ese lanzamiento no tiene grupos.")
    g = known_groups(t).get(ref) if kind == "group" else None
    name = g and (g["name"] or (meta(g["_dev"], ref, fetch=live(g["_dev"]))[0] or {}).get("subject") or "Grupo")
    return (g["_dev"], [ref], name) if g and g["_dev"] else (None, [], "Ese grupo no existe.")


def add_schedule(t, by, f, now=None):
    a = _app()
    now = now or time.time()
    text, image = str(f.get("text") or "").strip()[:4000], str(f.get("image") or "").strip()
    if not (text or image):
        return 400, {"error": "Escribe un mensaje o pon una imagen."}
    if image and not (image.startswith("https://") and a.public_url(image)):
        return 400, {"error": "La imagen debe ser una URL https pública."}
    at, err = parse_when(f.get("when"), now)
    dev, jids, label = schedule_targets(t, f.get("target"))
    if err or not dev:
        return 400, {"error": err or label}
    a.q("insert into schedules(tenant_id,target,text,image,at,created_by,created) values(?,?,?,?,?,?,?)",
        t["id"], str(f["target"]), text, image or None, at, by, now)
    return 201, {"ok": True}


def list_schedules(t):
    a = _app()
    rows = a.q("select * from schedules where tenant_id=? order by (status='pending') desc, at desc limit 50", t["id"])
    return [{"id": r["id"], "target": r["target"], "label": schedule_targets(t, r["target"])[2] if r["status"] == "pending" else r["target"],
             "text": r["text"], "image": r["image"], "at": r["at"], "status": r["status"], "by": r["created_by"], "result": r["result"]}
            for r in rows]


def run_schedule(r):
    a = _app()
    t = a.q("select * from tenants where id=?", r["tenant_id"])[0]
    dev, jids, label = schedule_targets(t, r["target"])
    if not dev:
        return a.q("update schedules set status='failed', result=? where id=?", label, r["id"])
    send_groups(t, dev, jids, r["text"], r["image"] or "")  # paced like every send; recorded in each group's GHL conversation
    a.q("update schedules set status='done', result=? where id=?", f"{len(jids)} grupo(s)", r["id"])
    a.log("schedule sent", r["id"], len(jids))


def scheduler():
    """Every 20 s: due broadcasts, one at a time. Stored in sqlite, so pending ones survive restarts; one cut mid-send is
    marked 'interrupted' (never re-sent: a half-sent broadcast twice is worse than a missing tail)."""
    a = _app()
    a.q("update schedules set status='interrupted' where status='sending'")
    while True:
        for r in a.q("select * from schedules where status='pending' and at<=? order by at", time.time()):
            a.q("update schedules set status='sending' where id=?", r["id"])
            try:
                run_schedule(r)
            except Exception as e:
                a.q("update schedules set status='failed', result=? where id=?", type(e).__name__, r["id"])
                a.log("schedule error", r["id"], repr(e)[:200])
        time.sleep(20)


def selfcheck():
    k = action_key("s", 7)
    assert len(k) == 24 and k == action_key("s", 7) and k != action_key("s", 8) and k != action_key("t", 7)
    wh = {"contact_id": "C1", "phone": "+15555550111", "location": {"id": "LOC"}, "customData": {"Group": "Lanzamiento", "message": " hola "}}
    assert parse_action(wh) == ("LOC", "C1", "+15555550111", {"group": "Lanzamiento", "message": "hola"})
    mk = {"data": {"group": "x@g.us", "participants": ["+1 555 555 0123", "15551"]}, "extras": {"locationId": "L2", "contactId": "C2"}}
    assert parse_action(mk) == ("L2", "C2", "", {"group": "x@g.us", "participants": "+1 555 555 0123, 15551"})
    assert parse_action({}) == ("", "", "", {})
    assert phones("+1 555 555 0123, 15555550123;\n+1 (555) 000-0001, 123") == ["15555550123", "15550000001"]
    assert truthy("Sí") and truthy("on") and not truthy("no") and truthy("", True) and not truthy(None)
    assert slugify("Lanzamiento Enero ñ 2027!") == "lanzamiento-enero-n-2027" and slugify("") == ""
    rows = [{"n": 250}, {"n": 249}, {"n": 0}]
    assert pick_group(rows, 250) is rows[1] and pick_group(rows[:1], 250) is None and pick_group([{"n": None}], 2) == {"n": None}
    assert clamp_cap("300") == 300 and clamp_cap("5000") == 1000 and clamp_cap("x") == 250 and clamp_cap(1) == 2
    b = hook_body("g@g.us", "Lanz #1", {"author": "Ana", "author_phone": "+1555", "body": "hola", "wa_id": "W"})
    assert b["group_name"] == "Lanz #1" and b["author_phone"] == "+1555" and b["message"] == "hola" and not b["from_me"]
    assert mkt_key("s") == mkt_key("s") != mkt_key("t") and mkt_key("s") != action_key("s", 1)
    tgt = "https://services.leadconnectorhq.com/workflows-marketplace/triggers/execute/L9/T1"
    sub = {"triggerData": {"id": "T1", "eventType": "CREATED", "targetUrl": tgt}, "extras": {"locationId": "L9"}}
    assert trigger_sub(sub) == ("L9", "T1", tgt)
    assert trigger_sub({**sub, "triggerData": {**sub["triggerData"], "eventType": "DELETED"}}) == ("L9", "T1", None)
    assert trigger_sub({**sub, "triggerData": {**sub["triggerData"], "targetUrl": "https://evil.com/x"}})[2] is None
    assert not ghl_target("http://services.leadconnectorhq.com/x") and not ghl_target("https://leadconnectorhq.com.evil.io/")
    # join/leave parser: Baileys 7 objects (as Evolution 2.3.7 forwards them), legacy strings + participantsData, @lid
    gp = lambda action, parts, **kw: {"event": "group-participants.update", "data": {"id": "120363@g.us", "action": action, "participants": parts, **kw}}
    bad = {"jid": {"id": "x"}, "phoneNumber": "[object Object]"}  # what 2.3.7 builds from object participants
    assert parse_participants(gp("add", [{"id": "99@lid", "phoneNumber": "15555550123@s.whatsapp.net", "admin": None}], participantsData=[bad])) == \
        ("120363@g.us", "join", [{"phone": "+15555550123", "name": "", "lid": "99@lid"}])
    assert parse_participants(gp("remove", ["15551000000@s.whatsapp.net"])) == ("120363@g.us", "leave", [{"phone": "+15551000000", "name": "", "lid": ""}])
    assert parse_participants(gp("add", ["77@lid"], participantsData=[{"jid": "77@lid", "phoneNumber": "15555550122@s.whatsapp.net", "name": "Ana"}]))[2] == \
        [{"phone": "+15555550122", "name": "Ana", "lid": "77@lid"}]
    assert parse_participants(gp("add", ["77@lid"], participantsData=[{"jid": "77@lid", "phoneNumber": "77"}]))[2] == [{"phone": "", "name": "", "lid": "77@lid"}]
    # REAL shape of the 18:32Z leave (Baileys 7 «leave» node without phone_number: undefined fields dropped by JSON; Evolution
    # 2.3.7 participantsData built from the object) -> only the lid; resolved from an earlier join or the cached members
    real = {"event": "group-participants.update", "instance": "wgb-1-x", "data": {"id": "120363000000000730@g.us",
            "author": "5550001@lid", "action": "remove", "participants": [{"id": "5550001@lid", "admin": None}],
            "participantsData": [{"jid": {"id": "5550001@lid", "admin": None}, "phoneNumber": "[object Object]"}]}}
    assert parse_participants(real) == ("120363000000000730@g.us", "leave", [{"phone": "", "name": "", "lid": "5550001@lid"}])
    # REAL shapes of the 06/12 link join (author null) and «Salir» leave (author = the leaver), fictional numbers
    obj = {"id": "5550002@lid", "phoneNumber": "15555550124@s.whatsapp.net", "admin": None}
    for action, author, ev in (("add", None, "join"), ("remove", "5550002@lid", "leave")):
        pl = {"event": "group-participants.update", "instance": "wgb-1-x", "data": {"id": "120363000000000552@g.us", "author": author,
              "participants": [obj], "action": action, "participantsData": [{"jid": obj, "phoneNumber": "[object Object]"}]}}
        assert parse_participants(pl) == ("120363000000000552@g.us", ev, [{"phone": "+15555550124", "name": "", "lid": "5550002@lid"}])
    assert lid_phone("5550001@lid", [{"lid": "5550001@lid", "phone": "+15555550123"}], None) == "+15555550123"
    assert lid_phone("5550001@lid", [], {"participants": [{"id": "5550001@lid", "phoneNumber": "15555550123@s.whatsapp.net"}]}) == "+15555550123"
    assert lid_phone("5550001@lid", [], {"participants": [{"id": "5550001@lid"}]}) == "" and lid_phone("", [], None) == ""
    assert parse_participants(gp("promote", [{"id": "15555550123@s.whatsapp.net"}]))[1] == "promote"
    assert parse_participants(gp("modify", ["1@lid"])) is None and parse_participants({"event": "call", "data": {}}) is None
    assert parse_participants({"event": "group-participants.update", "data": {"id": "34600@s.whatsapp.net", "action": "add"}}) is None
    assert who({"name": "Ana", "phone": "+1555"}) == "Ana (+1555)" and who({"name": "", "phone": "+1"}) == "+1" and who({}) == "número oculto"
    assert note_text("join", [{"name": "Ana", "phone": "+1555"}, {"phone": ""}]) == "👋 Entró: Ana (+1555)\n👋 Entró: número oculto"
    assert note_text("leave", [{"phone": "+1"}]) == "🚪 Salió: +1"
    evs = [{"jid": "g", "event": "join", "at": 10}, {"jid": "g", "event": "join", "at": 20}, {"jid": "g", "event": "leave", "at": 30},
           {"jid": "h", "event": "join", "at": 30}, {"jid": "g", "event": "promote", "at": 30}]
    assert tally(evs, "g", 0) == (2, 1) and tally(evs, "g", 15) == (1, 1) and tally(evs, "x", 0) == (0, 0)
    assert csv_text([("telefono", "nombre"), ("+1555", "=HYPERLINK(1)"), ("+15551", "-x"), ("+1", "")]).splitlines() == \
        ["telefono,nombre", "+1555,'=HYPERLINK(1)", "+15551,'-x", "+1,"]
    # launch counter follows join/leave at once (real sqlite, throwaway tenant -99)
    a = _app()
    a.q("insert into launches(tenant_id,slug,name,device_id,cap,announce,created) values(-99,'sc','SC',0,10,1,0)")
    lid = a.q("select id from launches where tenant_id=-99 and slug='sc'")[0]["id"]
    a.q("insert into launch_groups(launch_id,jid,invite,n,checked,created) values(?,'sc@g.us','',5,0,0)", lid)
    try:
        mark_gone("sc@g.us")
        assert a.q("select gone from launch_groups where launch_id=?", lid)[0]["gone"] == 1
        a.q("update launch_groups set gone=0 where launch_id=?", lid)
        two = [{"phone": "+1", "name": ""}, {"phone": "+2", "name": "B"}]
        record_events(-99, "sc@g.us", "join", two, 100)
        n = lambda: dict(a.q("select n, checked from launch_groups where launch_id=?", lid)[0])
        assert n() == {"n": 7, "checked": 100}
        record_events(-99, "sc@g.us", "leave", two[:1], 101) or record_events(-99, "sc@g.us", "promote", two[:1], 102)
        assert n()["n"] == 6
        record_events(-99, "sc@g.us", "leave", two * 10, 103)
        assert n()["n"] == 1  # never below the owner
        stored = [dict(r) for r in a.q("select jid, event, at from group_events where tenant_id=-99")]
        assert tally(stored, "sc@g.us", 0) == (2, 21) and len(stored) == 24
    finally:
        a.q("delete from group_events where tenant_id=-99")
        a.q("delete from launch_groups where launch_id=?", lid)
        a.q("delete from launches where id=?", lid)
    # team admins: Baileys statuses per participant (by number, else by position), errors for the whole call
    rep = team_report(["15555550123", "15551000000", "15555550122"], 200, {"updateParticipants": [
        {"status": "200", "jid": "15555550123@s.whatsapp.net"}, {"status": "403", "jid": "9@lid"}, {"status": "409", "jid": "8@lid"}]})
    assert rep == {"15555550123": None, "15551000000": TEAM_WHY["403"], "15555550122": None}
    assert team_report(["15555550123"], 200, {"updateParticipants": [{"status": "400", "jid": "15555550123@s.whatsapp.net"}]}) == \
        {"15555550123": "no está en WhatsApp"}
    assert team_report(["15005550006"], 200, {"updateParticipants": [{"status": "451", "jid": "15005550006@s.whatsapp.net"}]}) == \
        {"15005550006": "no está en WhatsApp"}  # real answer 06/12 for a number without WhatsApp
    assert team_report(["1", "2"], 500, {}) == {"1": "error de WhatsApp (500)", "2": "error de WhatsApp (500)"}
    # scheduled broadcasts: panel datetime-local in Madrid time
    base = 1_796_600_000  # 2026-12-06T..Z
    at, err = parse_when("2026-12-07T10:30", base)
    assert err is None and at == 1_796_635_800  # 09:30Z (CET = UTC+1)
    assert parse_when("2026-07-07T10:30", 1_783_000_000)[0] == 1_783_413_000  # summer: 08:30Z (CEST)
    assert parse_when("ayer", base)[1] and parse_when("2026-12-06T00:00", base)[1] == "Esa hora ya ha pasado."
    assert parse_when("2027-06-01T10:00", base)[1] == "Como mucho 90 días vista."
    print("groups selfcheck OK")
