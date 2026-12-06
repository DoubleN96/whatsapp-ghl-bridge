"""wa-ghl-bridge: WhatsApp (Evolution API, QR) <-> GoHighLevel conversations. Multi-tenant, stdlib only.

Inbound : Evolution webhook -> find/create GHL contact -> POST /conversations/messages/inbound (type SMS)
Outbound: poll GHL conversations -> outbound WhatsApp/SMS messages GHL itself marked `failed`
          (i.e. no native provider delivered them) -> send through the contact's WhatsApp device.
Run: python app.py            (server)    |    python app.py selfcheck   (mapping logic tests)
"""
import base64, hashlib, hmac, html, ipaddress, json, mimetypes, os, random, re, secrets, socket, sqlite3, subprocess, sys, threading, time
import urllib.error, urllib.parse, urllib.request
import ui_api  # new panel: /app (SPA bundle) + /api/* JSON
import groups  # WhatsApp groups from GHL workflows (/ghl/action/...) + launch links (/l/...)
from datetime import datetime, timezone
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DATA = os.environ.get("DATA_DIR", "./data")
EVO_URL = os.environ.get("EVOLUTION_URL", "http://localhost:8080").rstrip("/")
EVO_KEY = os.environ.get("EVOLUTION_API_KEY", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "http://localhost:8000").rstrip("/")
SELF_URL = os.environ.get("SELF_URL", "http://wa-ghl-bridge:8000")  # how Evolution reaches us
SECRET = os.environ.get("SECRET_KEY", "")
HOOK_TOKEN = os.environ.get("WEBHOOK_TOKEN", "")
ADMIN_USER, ADMIN_PASS = os.environ.get("ADMIN_USER", "admin"), os.environ.get("ADMIN_PASSWORD", "")
POLL_S = int(os.environ.get("POLL_SECONDS", "8"))
GHL = "https://services.leadconnectorhq.com"
# Marketplace app (Conversation Provider, "custom" SMS-type channel). Unset = PIT + polling mode only.
GHL_CLIENT_ID, GHL_CLIENT_SECRET = os.environ.get("GHL_CLIENT_ID", ""), os.environ.get("GHL_CLIENT_SECRET", "")
GHL_PROVIDER_ID = os.environ.get("GHL_PROVIDER_ID", "")  # custom provider (own channel in the composer)
GHL_SMS_PROVIDER_ID = os.environ.get("GHL_SMS_PROVIDER_ID", "")  # SMS-replacement provider (selectable as default SMS)
APP_NAME = os.environ.get("APP_NAME", "WhatsApp Connect")
PROVIDER_NAME = os.environ.get("GHL_PROVIDER_NAME", "WhatsApp App")  # name you gave the SMS provider in GHL
GHL_CALL_PROVIDER_ID = os.environ.get("GHL_CALL_PROVIDER_ID", "")  # Call-type provider: voice notes as voicemail + player
GHL_PUBKEY = base64.b64decode("MCowBQYDK2VwAyEAi2HR1srL4o18O8BRa7gVJY7G7bupbN3H9AwJrHCDiOg=")[-32:]  # X-GHL-Signature (Ed25519)
PREFIX = "wgb"  # every instance we create is named wgb-...; we never touch any other instance

# ---------------------------------------------------------------- pure mapping logic (selfcheck)

def jid_to_phone(key):
    """Evolution message key -> E.164 phone, or None for groups/broadcast/unknown @lid."""
    for j in (key.get("remoteJidAlt"), key.get("senderPn"), key.get("remoteJid")):
        if j and j.endswith("@s.whatsapp.net"):
            return "+" + j.split("@")[0].split(":")[0]
    return None


def is_group(jid):
    return bool(jid) and jid.endswith("@g.us")


WA_WRAPPERS = ("associatedChildMessage", "ephemeralMessage", "viewOnceMessage", "viewOnceMessageV2",
               "viewOnceMessageV2Extension", "documentWithCaptionMessage", "editedMessage", "lottieStickerMessage")
# no customer content: reactions, edits/deletes, crypto keys, album header (its items arrive as associatedChildMessage)
WA_SILENT = {"messageContextInfo", "base64", "reactionMessage", "encReactionMessage", "protocolMessage",
             "senderKeyDistributionMessage", "albumMessage", "pollUpdateMessage", "keepInChatMessage", "pinInChatMessage", "secretEncryptedMessage"}


def parse_evo(payload):
    """Evolution messages.upsert webhook -> dict(phone,name,text,media_b64,mime,filename,wa_id) or None."""
    if payload.get("event") not in ("messages.upsert", "MESSAGES_UPSERT"):
        return None
    d = payload.get("data") or {}
    key = d.get("key") or {}
    group = is_group(key.get("remoteJid"))
    phone = key["remoteJid"] if group else jid_to_phone(key)  # a group is one GHL contact keyed by its jid
    if not phone:
        return None
    m = d.get("message") or {}
    b64 = d.get("base64") or m.get("base64")
    for _ in range(3):  # album items, disappearing, view-once, captioned docs come wrapped (sometimes twice)
        w = next((w for w in WA_WRAPPERS if isinstance(m.get(w), dict) and "message" in m[w]), None)
        if not w:
            break
        m = m[w]["message"] or {}
    text, mime, fname = m.get("conversation") or (m.get("extendedTextMessage") or {}).get("text"), None, None
    for kind in ("imageMessage", "videoMessage", "ptvMessage", "audioMessage", "documentMessage", "stickerMessage"):
        if kind in m:
            mm = m[kind] or {}
            text = text or mm.get("caption")
            mime = (mm.get("mimetype") or "application/octet-stream").split(";")[0]
            fname = mm.get("fileName")
            break
    if text or mime:  # a reply to an earlier message: keep what it answers ('sí' to which of 3 offers?)
        text = quoted_prefix(m) + (text or "")
    loc = m.get("locationMessage") or m.get("liveLocationMessage")
    if not text and not mime and loc:
        text = " · ".join(filter(None, ["📍 https://maps.google.com/?q=%s,%s" % (loc.get("degreesLatitude"), loc.get("degreesLongitude")),
                                       loc.get("name"), loc.get("address")]))
    cards = [m["contactMessage"]] if m.get("contactMessage") else (m.get("contactsArrayMessage") or {}).get("contacts") or []
    if not text and not mime and cards:
        text = "\n".join("👤 " + " ".join(filter(None, [c.get("displayName"), *re.findall(r"TEL[^:\n]*:([^\n]+)", c.get("vcard") or "")]))
                         for c in cards)
    ev = edit_delete_reaction(m) if not text and not mime else None
    if ev:
        text = event_inbound_text(ev)
    if not text and not mime:
        if not set(m) - WA_SILENT:
            return None  # reactions, protocol msgs, album headers, etc.
        text = "[tipo de mensaje de WhatsApp no soportado]"  # never drop a customer message silently
    from_me = bool(key.get("fromMe"))
    body, sp = text or "", None
    if group and not from_me and not ev:  # sign each group message with its author
        sp = jid_to_phone({"remoteJid": key.get("participantAlt") or key.get("participant") or ""})
        who = " ".join(filter(None, [d.get("pushName"), sp and f"({sp})"])) or "?"
        text = f"{who}: {text}" if text else who  # media-only: just the author, no dangling colon
    return {"phone": phone, "name": "" if from_me or group else d.get("pushName") or "", "text": text or "",
            "body": body, "author": (d.get("pushName") or "") if group and not from_me else "", "author_phone": sp or "",
            "media_b64": b64 if mime else None, "mime": mime, "filename": fname, "wa_id": key.get("id"),
            "from_me": from_me, "ts": int(d.get("messageTimestamp") or 0), "event": ev, "ad": ad_info(d, m)}


def ad_info(d, m):
    """Click-to-WhatsApp ad on the first message -> dict(title, body, url, ctwa) or None. Baileys proto
    ContextInfo.externalAdReply {title, body, sourceUrl, sourceId, sourceType, ctwaClid, ...}; Evolution 2.3.7 copies the
    content's contextInfo to data.contextInfo (prepareMessage) and its chatbots read msg.extendedTextMessage.contextInfo
    .externalAdReply || msg.contextInfo.externalAdReply, so look in both places."""
    for ci in [d.get("contextInfo")] + [v.get("contextInfo") for v in m.values() if isinstance(v, dict)]:
        ar = ci.get("externalAdReply") if isinstance(ci, dict) else None
        if isinstance(ar, dict) and (ar.get("sourceUrl") or ar.get("ctwaClid") or ar.get("title")):
            return {"title": ar.get("title") or ar.get("body"), "url": ar.get("sourceUrl"), "ctwa": ar.get("ctwaClid")}
    return None


def ad_note(ad):
    return "📣 Vino de un anuncio: " + (" · ".join(x for x in (ad["title"], ad["url"]) if x) or "(sin título)")


def with_source(text, dev, from_me):
    """'Show Message Source': '[<alias>] ' before the body when the device's in/out option is on."""
    return f"[{dev['alias'] or 'default'}] {text}" if dev["show_source_out" if from_me else "show_source_in"] else text


def main_device(devs):
    """Device for a conversation that never went through one: the one flagged main, else the oldest."""
    return next((d for d in devs if d["main"]), devs[0] if devs else None)


WA_MEDIA = ("imageMessage", "videoMessage", "ptvMessage", "audioMessage", "documentMessage", "stickerMessage")


def quoted_prefix(m):
    """'↪ «<quoted text, 80 chars>»\n' when the message quotes another one (contextInfo.quotedMessage), else ''."""
    for v in m.values():
        qm = isinstance(v, dict) and (v.get("contextInfo") or {}).get("quotedMessage")
        if isinstance(qm, dict) and qm:
            for w in WA_WRAPPERS:  # quoted view-once / captioned doc
                if isinstance(qm.get(w), dict) and "message" in qm[w]:
                    qm = qm[w]["message"] or {}
            txt = qm.get("conversation") or (qm.get("extendedTextMessage") or {}).get("text") or next(
                (qm[k].get("caption") for k in WA_MEDIA if (qm.get(k) or {}).get("caption")), None) or (
                "[adjunto]" if any(k in qm for k in WA_MEDIA) else "[mensaje]")
            txt = " ".join(txt.split())
            return f"↪ «{txt[:80]}{'…' if len(txt) > 80 else ''}»\n"
    return ""


def edit_delete_reaction(m):
    """Edits, deletes and reactions -> event dict(kind, new, emoji, ref) or None. `ref` = WhatsApp id of the message
    they act on. Other protocol messages (ephemeral settings, history sync, keys) and removed reactions stay silent."""
    pm = m.get("protocolMessage") or {}
    ref = (pm.get("key") or {}).get("id")
    if pm.get("type") in (14, "MESSAGE_EDIT"):
        em = pm.get("editedMessage") or {}
        new = em.get("conversation") or (em.get("extendedTextMessage") or {}).get("text") or next(
            (em[k].get("caption") for k in ("imageMessage", "videoMessage", "documentMessage") if (em.get(k) or {}).get("caption")), None)
        return {"kind": "edit", "new": new, "ref": ref} if new else None
    if pm.get("type") in (0, "REVOKE"):
        return {"kind": "delete", "ref": ref}
    rm = m.get("reactionMessage") or {}
    return {"kind": "reaction", "emoji": rm["text"], "ref": (rm.get("key") or {}).get("id")} if rm.get("text") else None


def event_inbound_text(ev):
    """Optional mode (tenant wa_events_inbound=1): the event as an inbound message (fires customer_reply workflows)."""
    return {"edit": lambda: "✏️ Mensaje editado: " + ev["new"], "delete": lambda: "🗑️ Mensaje eliminado en WhatsApp",
            "reaction": lambda: f"{ev['emoji']} Reacción a un mensaje"}[ev["kind"]]()


def event_note(ev, orig):
    """Default mode: contact note, like call logs (no workflow fires). orig = text of the message acted on, if known."""
    q_ = lambda s: '"%s"' % (lambda x: x[:120] + ("…" if len(x) > 120 else ""))(" ".join(s.split()))
    if ev["kind"] == "reaction":
        return f"{ev['emoji']} Reacción (WhatsApp)" + (f" a: {q_(orig)}" if orig else " a un mensaje")
    if ev["kind"] == "edit":
        return f"✏️ Mensaje editado (WhatsApp): {q_(ev['new'])}" + (f" (antes: {q_(orig)})" if orig else "")
    return "🗑️ Mensaje eliminado (WhatsApp)" + (f": {q_(orig)}" if orig else "")


def wa_text(instance, wa_id):
    """Text of a stored WhatsApp message (Evolution keeps 30 days) or None. Best effort, short timeout."""
    if not wa_id:
        return None
    st, r = evo("POST", f"/chat/findMessages/{instance}", {"where": {"key": {"id": wa_id}}}, timeout=8)
    recs = ((r.get("messages") or {}).get("records") if isinstance(r, dict) else None) or []
    rec = next((x for x in recs if (x.get("key") or {}).get("id") == wa_id), None)
    if not rec:
        return None
    m = rec.get("message") or {}
    for w in WA_WRAPPERS:
        if isinstance(m.get(w), dict) and "message" in m[w]:
            m = m[w]["message"] or {}
    return m.get("conversation") or (m.get("extendedTextMessage") or {}).get("text") or next(
        (m[k].get("caption") for k in WA_MEDIA if (m.get(k) or {}).get("caption")), None) or (
        "[adjunto]" if any(k in m for k in WA_MEDIA) else None)


CALL_OUTCOME = {"accept": "atendida", "reject": "rechazada", "timeout": "perdida", "terminate": "perdida"}


def parse_call(payload):
    """Evolution `call` webhook (Baileys WACallEvent) -> dict(id,phone,outcome,video,ts) once the outcome is known, else None.
    offer/ringing carry no outcome; terminate after accept/reject is deduped by the caller (seen table)."""
    if payload.get("event") not in ("call", "CALL"):
        return None
    d = payload.get("data") or {}
    outcome = CALL_OUTCOME.get(d.get("status"))
    if not outcome or d.get("isGroup") or not d.get("id"):
        return None
    phone = jid_to_phone({"senderPn": d.get("callerPn"), "remoteJid": d.get("from"), "remoteJidAlt": d.get("chatId")})
    if not phone:
        return None  # ponytail: @lid caller without callerPn is skipped; resolve via Evolution lid mapping if it shows up
    try:
        ts = datetime.fromisoformat(str(d.get("date")).replace("Z", "+00:00")).timestamp()
    except ValueError:
        ts = time.time()
    return {"id": d["id"], "phone": phone, "outcome": outcome, "video": bool(d.get("isVideo")), "ts": ts}


WA_ACK = {"DELIVERY_ACK": "delivered", "READ": "read", "PLAYED": "read", "ERROR": "failed"}
ACK_RANK = {None: 0, "sent": 1, "delivered": 2, "read": 3}


def parse_ack(payload):
    """Evolution messages.update for a message WE sent -> (wa_id, ghl status) or None."""
    if payload.get("event") not in ("messages.update", "MESSAGES_UPDATE"):
        return None
    d = payload.get("data") or {}
    st = WA_ACK.get(d.get("status"))
    return (d["keyId"], st) if st and d.get("fromMe") and d.get("keyId") else None


def ack_step(cur, new):
    """Only move forward (acks arrive out of order); 'failed' only before WhatsApp confirmed delivery."""
    if cur == "failed" or new == cur:
        return None
    if new == "failed":
        return new if ACK_RANK.get(cur, 0) < 2 else None
    return new if ACK_RANK[new] > ACK_RANK.get(cur, 0) else None


def call_text(c, tz="Europe/Madrid"):
    """Call note text, e.g. '📞 Llamada de WhatsApp entrante · 4/12/26, 18:02 · perdida'."""
    from zoneinfo import ZoneInfo
    dt = datetime.fromtimestamp(c["ts"], ZoneInfo(tz))
    kind = "Videollamada" if c["video"] else "Llamada"
    return f"📞 {kind} de WhatsApp entrante · {dt.day}/{dt.month}/{dt:%y}, {dt:%H:%M} · {c['outcome']}"


def device_tags(dev, created):
    """Device tags (GHL lowercases them): '[device] - <alias>', plus '[whatsapp] - lead capture' on contacts it created."""
    tags = [f"[device] - {(dev['alias'] or 'default').strip().lower()}"]
    return tags + ["[whatsapp] - lead capture"] if created else tags


def iso_ts(s):
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0


def pick_outbound(messages, seen, since, types=("TYPE_WHATSAPP", "TYPE_SMS")):
    """GHL messages -> those the bridge must deliver: outbound, of `types`, failed in GHL, new, not seen."""
    out = []
    for m in messages:
        if (m.get("direction") == "outbound" and m.get("messageType") in types
                and m.get("status") == "failed" and m["id"] not in seen and iso_ts(m.get("dateAdded", "")) >= since
                and (m.get("body") or m.get("attachments"))):
            out.append(m)
    return sorted(out, key=lambda m: m.get("dateAdded", ""))


def to_wa_number(phone):
    return phone if is_group(phone) else re.sub(r"\D", "", phone or "")

# ---------------------------------------------------------------- storage

os.umask(0o077)  # bridge.db (encrypted tokens, panel hashes) and media: owner-only
os.makedirs(os.path.join(DATA, "media"), exist_ok=True)
_db_lock = threading.Lock()


def db():
    c = sqlite3.connect(os.path.join(DATA, "bridge.db"), check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c


DB = db()
DB.executescript("""
create table if not exists tenants(id integer primary key, name text, location_id text unique, ghl_token text,
  username text unique, pw_hash text, device_limit integer default 5, plan text default 'standard', created real);
create table if not exists devices(id integer primary key, tenant_id integer, instance text unique, alias text,
  number text, lead_capture integer default 1, created real);
create table if not exists contacts(tenant_id integer, phone text, contact_id text, conversation_id text,
  device_id integer, primary key(tenant_id, phone));
create table if not exists seen(msg_id text primary key, at real);
create table if not exists launches(id integer primary key, tenant_id integer, slug text, name text, device_id integer,
  cap integer, announce integer default 1, created real, unique(tenant_id, slug));
create table if not exists launch_groups(launch_id integer, jid text, invite text, n integer default 1, checked real default 0,
  created real, primary key(launch_id, jid));
create table if not exists trigger_subs(id text primary key, tenant_id integer, target_url text, created real);
create table if not exists users(id integer primary key, tenant_id integer, username text unique, pw_hash text,
  role text default 'operator', created real);
create table if not exists schedules(id integer primary key, tenant_id integer, target text, text text, image text, at real,
  status text default 'pending', created_by text, created real, result text);
create table if not exists group_events(tenant_id integer, jid text, event text, phone text, name text, at real);
create index if not exists group_events_t on group_events(tenant_id, at);
""")
for tbl, col in (("devices", "mode text default 'qr'"), ("tenants", "oauth_access text"),
                 ("tenants", "oauth_refresh text"), ("tenants", "oauth_exp real"),
                 ("tenants", "hold_allow text"),  # not null = parallel run: only these phones (comma list) pass, no polling
                 ("tenants", "sms_type integer default 0"),  # 1 = we are the location's default SMS provider: inbound as SMS
                 ("seen", "ghl_id text"), ("seen", "ghl_st text"),  # wa:<id> row -> GHL messageId + last status pushed
                 ("tenants", "wa_events_inbound integer default 0"),  # 1 = edits/deletes/reactions as inbound msgs, 0 = notes
                 ("devices", "last_open real"), ("devices", "down_alerted integer default 0"),  # device-down watchdog
                 ("tenants", "groups integer default 0"),  # 1 = WhatsApp groups go to GHL (one contact per group)
                 ("tenants", "group_hook text"),
                 ("group_events", "lid text default ''"),
                 ("launch_groups", "gone integer default 0"),
                 ("tenants", "team_numbers text"),  # team WhatsApp numbers added + promoted to admin in new launch groups
                 ("launch_groups", "team_issues text"),  # JSON {number: reason} the team could not be added/promoted  # 1 = linked number not in it: link skips it  # @lid of the participant: resolves later leaves  # URL that gets every group message as JSON (GHL Inbound Webhook trigger)
                 # per-device options
                 ("devices", "main integer default 0"),  # device for new outbound conversations (else the first one)
                 ("devices", "assigned_user text"),  # GHL user id set as assignedTo on contacts the bridge creates
                 ("devices", "ads_data integer default 1"),  # Click-to-WhatsApp ad -> contact note + tag
                 ("devices", "transcriptions integer default 0"),  # inbound voice notes -> text (Gemini free tier)
                 ("devices", "outbound_capture integer default 1"),  # messages typed on the phone recorded in GHL
                 ("devices", "show_source_in integer default 0"), ("devices", "show_source_out integer default 0")):  # "[alias] " prefix
    # additive migrations
    try:
        DB.execute(f"alter table {tbl} add column {col}")
    except sqlite3.OperationalError:
        pass


TOKEN_KEY = os.environ.get("TOKEN_KEY", "")  # Fernet key (bridge.env); GHL tokens are stored as "enc:<fernet>"
_fernet = []


def _fk():
    if not _fernet:
        from cryptography.fernet import Fernet
        _fernet.append(Fernet(TOKEN_KEY.encode()))
    return _fernet[0]


def enc(v):
    return "enc:" + _fk().encrypt(v.encode()).decode() if v and not v.startswith("enc:") else v


def dec(v):
    return _fk().decrypt(v[4:].encode()).decode() if v and v.startswith("enc:") else v


def encrypt_tokens_at_rest():
    """Boot migration (idempotent): encrypt any plaintext PIT / OAuth token left from older versions."""
    for t in q("select id, ghl_token, oauth_access, oauth_refresh from tenants"):
        new = [enc(t[k]) for k in ("ghl_token", "oauth_access", "oauth_refresh")]
        if new != [t[k] for k in ("ghl_token", "oauth_access", "oauth_refresh")]:
            q("update tenants set ghl_token=?, oauth_access=?, oauth_refresh=? where id=?", *new, t["id"])
            log("tokens encrypted at rest, tenant", t["id"])
    os.chmod(os.path.join(DATA, "bridge.db"), 0o600)


def q(sql, *a):
    with _db_lock:
        cur = DB.execute(sql, a)
        DB.commit()
        return cur.fetchall()


def claim(key):
    """Atomically mark key as seen; True only for the first caller (concurrent webhook retries dedupe too)."""
    with _db_lock:
        cur = DB.execute("insert or ignore into seen(msg_id, at) values(?,?)", (key, time.time()))
        DB.commit()
        return cur.rowcount == 1

# ---------------------------------------------------------------- auth

def hash_pw(pw, salt=None):
    salt = salt or secrets.token_bytes(16)
    return salt.hex() + ":" + hashlib.scrypt(pw.encode(), salt=salt, n=2**14, r=8, p=1).hex()


def check_pw(pw, stored):
    try:
        salt, _ = stored.split(":")
        return hmac.compare_digest(hash_pw(pw, bytes.fromhex(salt)), stored)
    except Exception:
        return False


def sign(v):
    exp = str(int(time.time()) + 12 * 3600)
    body = f"{v}|{exp}"
    return body + "|" + hmac.new(SECRET.encode(), body.encode(), "sha256").hexdigest()


def unsign(tok):
    try:
        v, exp, sig = tok.rsplit("|", 2)
        ok = hmac.compare_digest(sig, hmac.new(SECRET.encode(), f"{v}|{exp}".encode(), "sha256").hexdigest())
        return v if ok and int(exp) > time.time() else None
    except Exception:
        return None


_fails = {}  # ponytail: in-memory login throttle per IP, resets on restart


def throttled(ip):
    n, t = _fails.get(ip, (0, 0))
    return n >= 8 and time.time() - t < 900

# ---------------------------------------------------------------- HTTP clients

def http(method, url, headers, body=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={**headers, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            try:
                return r.status, (json.loads(raw) if raw else {})
            except ValueError:
                return r.status, {"raw": raw[:300].decode(errors="replace")}
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw[:300].decode(errors="replace")}
    except OSError as e:  # timeout, refused, DNS, reset: status 0 so callers fail/retry instead of dying mid-thread
        return 0, {"error": f"{type(e).__name__}: {e}"[:200]}


def evo(method, path, body=None, timeout=20):
    return http(method, EVO_URL + path, {"apikey": EVO_KEY}, body, timeout)


def oauth_token(form):
    data = urllib.parse.urlencode({"client_id": GHL_CLIENT_ID, "client_secret": GHL_CLIENT_SECRET, **form}).encode()
    req = urllib.request.Request(GHL + "/oauth/token", data=data, method="POST",
                                 headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json",
                                          "User-Agent": "wa-ghl-bridge/1.0"})  # urllib default UA gets Cloudflare 1010
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        log("oauth token", e.code, e.read()[:200])
        return {"_status": e.code}


def save_tokens(tenant_id, tok):
    q("update tenants set oauth_access=?, oauth_refresh=?, oauth_exp=? where id=?",
      enc(tok["access_token"]), enc(tok["refresh_token"]), time.time() + int(tok.get("expires_in", 86399)), tenant_id)


_oauth_mu, _oauth_alerted = threading.Lock(), {}  # GHL refresh tokens are single-use: one refresh at a time


def bearer(t):
    if not t["oauth_refresh"]:
        return dec(t["ghl_token"])
    if (t["oauth_exp"] or 0) >= time.time() + 300:
        return dec(t["oauth_access"])
    with _oauth_mu:
        t = q("select * from tenants where id=?", t["id"])[0]  # another thread may have refreshed meanwhile
        if (t["oauth_exp"] or 0) >= time.time() + 300:
            return dec(t["oauth_access"])
        tok = oauth_token({"grant_type": "refresh_token", "refresh_token": dec(t["oauth_refresh"]), "user_type": "Location"})
        if tok.get("access_token"):
            save_tokens(t["id"], tok)
            return tok["access_token"]
        if tok.get("_status") in (400, 401) and time.time() - _oauth_alerted.get(t["id"], 0) > 86400:
            _oauth_alerted[t["id"]] = time.time()  # invalid_grant: revoked/uninstalled, only a reinstall fixes it
            tg_alert(f"🔑 WhatsApp Connect: el token de GHL del cliente «{t['name']}» (tenant {t['id']}, "
                     f"subcuenta {t['location_id']}) ya no es válido (HTTP {tok['_status']}). Hay que reinstalar la app en esa subcuenta.")
        return dec(t["oauth_access"])


def ghl(t, method, path, body=None):
    return http(method, GHL + path, {"Authorization": "Bearer " + bearer(t), "Version": "2021-07-28",
                                     "Accept": "application/json", "User-Agent": "wa-ghl-bridge/1.0"}, body)


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def ghl_users(t):
    """Location users [{id, name}] or None. Needs users.readonly: the Marketplace app token may lack it, so the
    tenant's Private Integration token is tried too."""
    for tok in dict.fromkeys(filter(None, (bearer(t), dec(t["ghl_token"])))):
        st, r = http("GET", f"{GHL}/users/?locationId={t['location_id']}", {"Authorization": "Bearer " + tok,
                     "Version": "2021-07-28", "Accept": "application/json", "User-Agent": "wa-ghl-bridge/1.0"})
        if st == 200:
            return [{"id": u["id"], "name": u.get("name") or " ".join(filter(None, [u.get("firstName"), u.get("lastName")])) or u.get("email") or u["id"]}
                    for u in r.get("users") or [] if u.get("id") and not u.get("deleted")]
    return None


WHISPER_MODEL = os.environ.get("WHISPER_MODEL", "small")
_whisper, _whisper_mu = [], threading.Lock()


def transcribe(b64, mime):
    """Voice note -> text with local Whisper (faster-whisper, CPU int8, 2 threads, one note at a time), or None.
    Audio never leaves the server. Model is downloaded on first use into DATA/whisper (persistent volume)."""
    os.environ.setdefault("HF_HOME", os.path.join(DATA, "hf"))  # container user has no writable $HOME cache
    try:
        from faster_whisper import WhisperModel
    except ImportError:
        return None
    path = os.path.join(DATA, "media", "tx-" + secrets.token_hex(8))
    with _whisper_mu:
        try:
            if not _whisper:
                _whisper.append(WhisperModel(WHISPER_MODEL, device="cpu", compute_type="int8", cpu_threads=2,
                                             download_root=os.path.join(DATA, "whisper")))
            with open(path, "wb") as f:
                f.write(base64.b64decode(b64))
            import numpy  # decode with ffmpeg (PyAV's open() signature drifts between versions)
            pcm = subprocess.run(["ffmpeg", "-loglevel", "error", "-i", path, "-f", "f32le", "-ac", "1", "-ar", "16000", "-"],
                                 capture_output=True, timeout=60, check=True).stdout
            segs, _ = _whisper[0].transcribe(numpy.frombuffer(pcm, numpy.float32), beam_size=1, vad_filter=True)
            return " ".join(x.text.strip() for x in segs).strip() or None
        except Exception as e:  # never lose the message because transcription broke
            log("transcription failed", repr(e)[:200])
            return None
        finally:
            if os.path.exists(path):
                os.remove(path)

# ---------------------------------------------------------------- bridge logic

def ensure_contact(t, dev, phone, name):
    row = q("select * from contacts where tenant_id=? and phone=?", t["id"], phone)
    if row and row[0]["conversation_id"]:
        if row[0]["device_id"] != dev["id"]:  # tag only when the device changes, not on every message
            ghl(t, "POST", f"/contacts/{row[0]['contact_id']}/tags", {"tags": device_tags(dev, False)})
            q("update contacts set device_id=? where tenant_id=? and phone=?", dev["id"], t["id"], phone)
        return row[0]["contact_id"], row[0]["conversation_id"]
    if is_group(phone):  # no phone in GHL: a named contact, found again through our contacts table
        st, r = evo("GET", f"/group/findGroupInfos/{dev['instance']}?groupJid={urllib.parse.quote(phone)}", timeout=8)
        subject = (r.get("subject") if isinstance(r, dict) else None) or phone.split("@")[0]
        # GHL refuses provider sends to a phoneless contact: a fictional +1555 number (never a real line) unlocks replies
        fake = "+1555" + str(int(hashlib.sha1(phone.encode()).hexdigest(), 16) % 10**7).zfill(7)
        st, r = ghl(t, "POST", "/contacts/", {"locationId": t["location_id"], "firstName": "Grupo · " + subject[:80], "phone": fake,
                                              "source": "WhatsApp grupo", "tags": ["whatsapp-grupo"] + device_tags(dev, False)})
        cid = (r.get("contact") or {}).get("id")
        if not cid:
            log("group contact create failed", st, str(r)[:300])
            return None, None
    else:
        st, r = ghl(t, "GET", f"/contacts/search/duplicate?locationId={t['location_id']}&number={urllib.parse.quote(phone)}")
        cid = ((r or {}).get("contact") or {}).get("id")
        if cid:
            ghl(t, "POST", f"/contacts/{cid}/tags", {"tags": device_tags(dev, False)})
        else:
            if not dev["lead_capture"]:
                return None, None
            new = {"locationId": t["location_id"], "phone": phone, "firstName": name or phone,
                   "source": "WhatsApp", "tags": ["whatsapp"] + device_tags(dev, True)}
            st, r = ghl(t, "POST", "/contacts/upsert", {**new, "assignedTo": dev["assigned_user"]} if dev["assigned_user"] else new)
            if dev["assigned_user"] and 400 <= st < 500:  # assigned user removed from GHL: never lose the lead over it
                log("contact upsert refused with assignedTo", st, str(r)[:200], "-> retry unassigned")
                st, r = ghl(t, "POST", "/contacts/upsert", new)
            cid = (r.get("contact") or {}).get("id")
            if not cid:
                log("contact upsert failed", st, r)
                return None, None
    st, r = ghl(t, "GET", f"/conversations/search?locationId={t['location_id']}&contactId={cid}")
    convs = r.get("conversations") or []
    conv = convs[0]["id"] if convs else None
    if not conv:
        st, r = ghl(t, "POST", "/conversations/", {"locationId": t["location_id"], "contactId": cid})
        conv = (r.get("conversation") or {}).get("id")
    q("insert or replace into contacts values(?,?,?,?,?)", t["id"], phone, cid, conv, dev["id"])
    return cid, conv


SAFE_MEDIA = {".jpg": "image/jpeg", ".png": "image/png", ".webp": "image/webp", ".gif": "image/gif",
              ".mp4": "video/mp4", ".3gp": "video/3gpp", ".webm": "video/webm", ".ogg": "audio/ogg", ".opus": "audio/opus",
              ".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".aac": "audio/aac", ".amr": "audio/amr", ".pdf": "application/pdf",
              ".doc": "application/msword", ".xls": "application/vnd.ms-excel", ".ppt": "application/vnd.ms-powerpoint",
              ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
              ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
              ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
              ".csv": "text/csv", ".txt": "text/plain", ".zip": "application/zip", ".vcf": "text/vcard"}
for _e, _m in SAFE_MEDIA.items():
    mimetypes.add_type(_m, _e)  # slim image has no /etc/mime.types: make ext<->mime deterministic both ways


def media_ext(mime, filename):
    """Sender-controlled mime/fileName -> allow-listed extension; never .html/.svg/.xml (stored XSS on our origin)."""
    for e in (mimetypes.guess_extension((mime or "").split(";")[0].strip()), os.path.splitext(filename or "")[1]):
        e = {".jpeg": ".jpg", ".jpe": ".jpg", ".oga": ".ogg"}.get((e or "").lower(), (e or "").lower())
        if e in SAFE_MEDIA:
            return e
    return ".bin"


def save_media(b64, mime, filename):
    """-> local file path; served at {PUBLIC_URL}/m/<name> (fallback link, deleted after 30 days)."""
    ext = media_ext(mime, filename)
    path = os.path.join(DATA, "media", secrets.token_urlsafe(18) + ext)
    with open(path, "wb") as f:
        f.write(base64.b64decode(b64))
    return path


def to_mp3(path):
    """ogg/opus/amr voice note -> mp3 next to it (ffmpeg); the original path if not audio or conversion fails."""
    if not path or os.path.splitext(path)[1] not in (".ogg", ".opus", ".amr"):
        return path
    out = os.path.splitext(path)[0] + ".mp3"
    try:
        subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", path, "-ac", "1", "-b:a", "64k", out], timeout=60, check=True)
        os.remove(path)
        return out
    except (OSError, subprocess.SubprocessError) as e:
        log("mp3 conversion failed, keeping original", repr(e)[:150])
        return path


def multipart(fields, file_field, filename, mime, data):
    b = "----wgb" + secrets.token_hex(12)
    out = [f'--{b}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode() for k, v in fields.items()]
    out.append(f'--{b}\r\nContent-Disposition: form-data; name="{file_field}"; filename="{filename}"\r\n'
               f"Content-Type: {mime}\r\n\r\n".encode() + data + b"\r\n")
    return b"".join(out) + f"--{b}--\r\n".encode(), f"multipart/form-data; boundary={b}"


def media_url(t, conv, path, mime, filename):
    """Re-host the attachment in GHL's own storage (POST /conversations/messages/upload, conversations/message.write)
    so the CRM history keeps it after our 30-day deletion; our /m/ link only if GHL refuses."""
    ext = os.path.splitext(path)[1]
    name = re.sub(r"[^\w.\- ]", "_", os.path.splitext(filename or "")[0])[:60].strip() or "whatsapp"
    body, ctype = multipart({"conversationId": conv, "locationId": t["location_id"]}, "fileAttachment", name + ext,
                            SAFE_MEDIA.get(ext, "application/octet-stream"), open(path, "rb").read())
    req = urllib.request.Request(GHL + "/conversations/messages/upload", data=body, method="POST", headers={
        "Authorization": "Bearer " + bearer(t), "Version": "2021-07-28", "Accept": "application/json",
        "User-Agent": "wa-ghl-bridge/1.0", "Content-Type": ctype})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            url = next(iter((json.loads(r.read()).get("uploadedFiles") or {}).values()), None)
            if url:
                return url
    except (OSError, ValueError) as e:
        log("media upload to GHL failed", getattr(e, "code", ""), repr(e)[:200])
    return f"{PUBLIC_URL}/m/{os.path.basename(path)}"


_pair = {}  # instance -> latest pairing code; Baileys rotates it on every qr event (~20-40 s)


def qr_event_code(payload):
    if payload.get("event") not in ("qrcode.updated", "QRCODE_UPDATED"):
        return None
    d = payload.get("data") or {}
    return (d.get("qrcode") or d).get("pairingCode")


LATE_MAX = 86400  # offline/late deliveries (phone or bridge down, Evolution webhook retries) keep their WA send time


def stale(ts, now=None):
    """True only for messages/calls too old to be a late live delivery (Evolution's upsert webhook carries no
    notify/append type, and history sync arrives as messages.set, which parse_evo ignores)."""
    return bool(ts) and ts < (now or time.time()) - LATE_MAX


_clocks, _clocks_mu = {}, threading.Lock()


def contact_lock(tenant_id, phone):
    """Per (tenant, phone) lock: concurrent webhooks for one contact run ensure_contact + POST one at a time.
    ponytail: in-memory, single process; arrival order inside the lock is the thread scheduler's (webhooks are
    near-simultaneous). Never evicted: one small Lock per contact ever seen since boot."""
    with _clocks_mu:
        return _clocks.setdefault(f"{tenant_id}:{phone}", threading.Lock())


def held(t, phone):
    return t["hold_allow"] is not None and phone not in t["hold_allow"].split(",")


def handle_inbound(instance, payload):
    watch_conflict(instance, payload)
    code = qr_event_code(payload)
    if code:
        _pair[instance] = code
        return
    call = parse_call(payload)
    if call:
        return handle_call(instance, call)
    gp = groups.parse_participants(payload)
    if gp:  # join/leave/promote/demote in a group
        return groups.on_participants(instance, gp)
    ack = parse_ack(payload)
    if ack:
        dev = q("select tenant_id from devices where instance=?", instance)
        return dev and push_status(q("select * from tenants where id=?", dev[0]["tenant_id"])[0], *ack)
    msg = parse_evo(payload)
    if not msg:
        return
    dev = q("select * from devices where instance=?", instance)
    if not dev:
        return
    dev = dev[0]
    if stale(msg["ts"]):
        return log("inbound dropped (older than 24h)", instance, msg["wa_id"], msg["ts"])
    if dev["number"] and msg["phone"] == dev["number"]:
        return  # self-chat (notes/notifications to own number)
    if msg["from_me"] and q("select 1 from seen where msg_id=?", "wa:" + (msg["wa_id"] or "")):
        return  # echo of a message the bridge itself sent from GHL
    if msg["from_me"] and not dev["outbound_capture"]:
        return  # device option: messages typed on the phone are not recorded in GHL
    t = q("select * from tenants where id=?", dev["tenant_id"])[0]
    if is_group(msg["phone"]) and (t["group_hook"] or groups.has_subs(t)) and not msg.get("event") and claim("hook:" + (msg["wa_id"] or secrets.token_hex(6))):
        groups.fire_hook(t, dev, msg)  # workflow trigger for group messages, also when groups stay out of the CRM
    if is_group(msg["phone"]) and not t["groups"] and not groups.is_launch(t, msg["phone"]):  # launch groups always sync
        return  # groups are opt-in per tenant (a personal number would flood the CRM)
    if held(t, msg["phone"]):
        return  # parallel run with another WhatsApp app: real contacts are still handled there
    if msg["wa_id"]:  # Evolution webhook retry / offline replay: post each WhatsApp message to GHL once
        if not claim("in:" + msg["wa_id"]):
            return log("inbound duplicate skipped", instance, msg["wa_id"])
    with contact_lock(t["id"], msg["phone"]):  # 'hola' + text + photo from a new lead: one contact, posted in turn
        if msg.get("event") and not t["wa_events_inbound"]:
            return event_to_note(instance, t, dev, msg)
        post_inbound(instance, t, dev, msg)


def event_to_note(instance, t, dev, msg):
    """Edit/delete/reaction -> contact note (default): an inbound message would fire customer_reply workflows / AI."""
    cid, _ = ensure_contact(t, dev, msg["phone"], msg["name"])
    if not cid:
        return
    note = event_note(msg["event"], wa_text(instance, msg["event"].get("ref")))
    st, r = ghl(t, "POST", f"/contacts/{cid}/notes", {"body": f"{note}\nDispositivo: {dev['alias']}"})
    log("wa event", instance, msg["event"]["kind"], "-> note", st, (r.get("note") or {}).get("id"))


def post_inbound(instance, t, dev, msg):
    text = msg["text"]
    if dev["transcriptions"] and not msg["from_me"] and (msg["mime"] or "").startswith("audio/") and msg["media_b64"]:
        tx = transcribe(msg["media_b64"], msg["mime"])
        text = (text + "\n" if text else "") + (f"🎙️ «{tx}»" if tx else "")
    msg = {**msg, "text": with_source(text, dev, msg["from_me"]).strip()}
    body = {"type": "SMS", "conversationProviderId": "", "message": msg["text"] or " "}
    if msg["from_me"]:  # typed on the phone: record as outbound in GHL, GHL does not deliver it (status delivered)
        body["direction"] = "outbound"
    if provider_mode(t):  # our own channel in the composer; replies arrive by ProviderOutboundMessage webhook
        body.update(**provider_body(t))
        if is_group(msg["phone"]) and GHL_PROVIDER_ID:  # never type SMS: group chatter must not fire SMS-reply workflows
            body.update(type="Custom", conversationProviderId=GHL_PROVIDER_ID)
    # SMS type: GHL keeps attachments (WhatsApp type drops them) and the SMS composer is always available to agents
    media = save_media(msg["media_b64"], msg["mime"], msg["filename"]) if msg["media_b64"] else None
    media = to_mp3(media)  # GHL plays mp3 inline; WhatsApp voice notes (ogg/opus) show as a blank file
    if msg["mime"] and not media:
        body["message"] = (msg["text"] + " " if msg["text"] else "") + f"[{msg['mime']} no disponible]"
    cached = bool(q("select 1 from contacts where tenant_id=? and phone=? and conversation_id is not null", t["id"], msg["phone"]))
    for attempt in (0, 1):
        cid, conv = ensure_contact(t, dev, msg["phone"], msg["name"])
        if not conv:
            return
        if media:  # uploaded per conversation (a re-resolved contact gets its own copy)
            body["attachments"] = [media_url(t, conv, media, msg["mime"], msg["filename"])]
        call = voice_call_body(t, dev, msg, body) if media else None
        if call:  # voice note -> voicemail bubble with player (GHL mobile shows SMS audio as a blank file)
            st, r = ghl(t, "POST", "/conversations/messages/inbound", {**call, "conversationId": conv})
            if st < 300:  # the Call bubble hides its text: transcript/caption follow as a plain message (keeps workflows)
                body = {**{k: v for k, v in body.items() if k != "attachments"}, "message": call["message"]}
            else:
                log("voice note as Call refused", instance, st, str(r)[:200], "-> SMS-type with attachment")
        st, r = ghl(t, "POST", "/conversations/messages/inbound", {**body, "conversationId": conv})
        retry = inbound_fallback(body, st)
        if retry:  # SMS provider refused (not installed / no access): don't lose the message, post via the Custom provider
            log("inbound SMS-provider refused", instance, st, str(r)[:300], "-> retry Custom")
            st, r = ghl(t, "POST", "/conversations/messages/inbound", {**retry, "conversationId": conv})
        if not (cached and attempt == 0 and stale_cache(st)):
            break
        # contact/conversation deleted or merged in GHL since we cached it: forget it, resolve again, post once more
        log("inbound: cached conversation refused", instance, st, str(r)[:200], "-> re-resolving contact")
        q("delete from contacts where tenant_id=? and phone=?", t["id"], msg["phone"])
    if st >= 400:
        log("inbound FAILED", instance, msg["wa_id"], st, str(r)[:300])
    if msg.get("ad") and dev["ads_data"] and not msg["from_me"]:  # Click-to-WhatsApp ad: 'Ads Data' option
        ghl(t, "POST", f"/contacts/{cid}/notes", {"body": f"{ad_note(msg['ad'])}\nDispositivo: {dev['alias']}"})
        ghl(t, "POST", f"/contacts/{cid}/tags", {"tags": ["[whatsapp] - ads"]})
        log("ad referral", instance, cid, msg["ad"].get("ctwa"))
    log("outbound-from-phone" if msg["from_me"] else "inbound", instance, "->", st, r.get("messageId"))


def voice_call_body(t, dev, msg, body):
    """Inbound 1:1 voice note -> GHL type-Call message ('Voicemail' with an audio player, like call recordings) through
    the Call-type provider, or None. Needs that provider installed in the location (new installs tick it at consent);
    if GHL refuses, post_inbound falls back to the SMS-type post with the attachment."""
    if not (GHL_CALL_PROVIDER_ID and provider_mode(t) and body.get("attachments")) or msg["from_me"] \
            or is_group(msg["phone"]) or not (msg["mime"] or "").startswith("audio/"):
        return None
    return {"type": "Call", "conversationProviderId": GHL_CALL_PROVIDER_ID, "direction": "inbound",
            "message": body["message"].strip() or "🎙️ Nota de voz", "attachments": body["attachments"],
            "call": {"from": msg["phone"], "to": dev["number"] or "", "status": "voicemail"}}


def stale_cache(st):
    return st in (400, 404, 422)


def inbound_fallback(body, st):
    """4xx with the SMS-replacement provider -> same body via the Custom provider; else None."""
    if 400 <= st < 500 and GHL_SMS_PROVIDER_ID and GHL_PROVIDER_ID and body.get("conversationProviderId") == GHL_SMS_PROVIDER_ID:
        return {**body, "type": "Custom", "conversationProviderId": GHL_PROVIDER_ID}


def handle_call(instance, c):
    """Incoming WhatsApp call -> note on the GHL contact (never rejects the call). A note, not an inbound message:
    GHL refuses type Call without a Call-type provider, and an inbound message would fire customer_reply workflows."""
    dev = q("select * from devices where instance=?", instance)
    if not dev or c["phone"] == dev[0]["number"]:
        return  # unknown instance or our own outgoing call
    if stale(c["ts"]):
        return log("call dropped (older than 24h)", instance, c["id"], c["ts"])
    dev = dev[0]
    t = q("select * from tenants where id=?", dev["tenant_id"])[0]
    if held(t, c["phone"]) or not claim("call:" + c["id"]):
        return  # terminate after accept/reject: already logged
    with contact_lock(t["id"], c["phone"]):
        cid, _ = ensure_contact(t, dev, c["phone"], "")
    if not cid:
        return
    st, r = ghl(t, "POST", f"/contacts/{cid}/notes", {"body": f"{call_text(c)}\nDispositivo: {dev['alias']}"})
    log("call", instance, c["outcome"], "-> note", st, (r.get("note") or {}).get("id"))


AUDIO_EXT = (".ogg", ".oga", ".opus", ".mp3", ".m4a", ".aac", ".amr", ".wav", ".webm")  # .webm = GHL/browser voice recording


def wa_send_plan(num, text, atts):
    """GHL outbound -> [(evolution path, body)]. Audio goes as a PTT voice note (no caption in WhatsApp), so any text
    is sent first as its own message; otherwise the text rides as caption of the first attachment."""
    is_audio = lambda u: (mimetypes.guess_type(u)[0] or "").startswith("audio") or u.lower().endswith(AUDIO_EXT)
    paths = [urllib.parse.urlparse(u).path for u in atts]
    plan = [("sendText", {"number": num, "text": text})] if text and (not atts or is_audio(paths[0])) else []
    for i, (url, path) in enumerate(zip(atts, paths)):
        if is_audio(path):
            plan.append(("sendWhatsAppAudio", {"number": num, "audio": url}))
            continue
        mime = mimetypes.guess_type(path)[0] or "application/octet-stream"
        kind = "image" if mime.startswith("image") else "video" if mime.startswith("video") else "document"
        plan.append(("sendMedia", {"number": num, "mediatype": kind, "mimetype": mime, "media": url,
                                   "caption": text if i == 0 else "", "fileName": os.path.basename(path)}))
    return plan


# Anti-ban pacing: a GHL bulk campaign must not burst out of a QR-linked (Baileys) number.
SEND_GAP_S = float(os.environ.get("SEND_GAP_SECONDS", "4"))  # min seconds between messages on one device
SEND_JITTER_S = float(os.environ.get("SEND_JITTER_SECONDS", "4"))  # + random 0..jitter -> 4-8 s
SEND_MAX_HOUR = int(os.environ.get("SEND_MAX_PER_HOUR", "90"))  # per device; extra messages wait (stay 'pending' in GHL)
_pace, _pace_mu = {}, threading.Lock()


def pace_wait(hist, now, gap, cap):
    """Seconds to wait before the next send on a device. hist = its past send times, ascending."""
    recent = [x for x in hist if x > now - 3600]
    w = recent[-1] + gap - now if recent else 0
    if len(recent) >= cap:
        w = max(w, recent[-cap] + 3600 - now)
    return max(0.0, w)


def public_url(u, resolve=socket.getaddrinfo):
    """SSRF guard for attachment URLs Evolution will fetch: http(s) only, and every address the host resolves to must
    be public (no loopback/private/link-local such as 169.254.169.254, nor evo-postgres/evo-redis on the docker net).
    ponytail: Evolution resolves again at fetch time (DNS rebinding window); add a DOCKER-USER egress rule if it matters."""
    try:
        p = urllib.parse.urlparse(u)
        if p.scheme not in ("http", "https") or not p.hostname:
            return False
        addrs = {a[4][0] for a in resolve(p.hostname, p.port or (443 if p.scheme == "https" else 80), proto=socket.IPPROTO_TCP)}
        return bool(addrs) and all(ipaddress.ip_address(a.split("%")[0]).is_global for a in addrs)
    except (ValueError, OSError):
        return False


def send_wa(dev, phone, m):
    bad = [u for u in m.get("attachments") or [] if not public_url(u)]
    if bad:
        log("outbound attachment refused (not a public URL)", dev["instance"], [u[:80] for u in bad])
        return 400, {"error": "Adjunto no permitido: la URL no es pública"}
    with _pace_mu:
        lock, hist = _pace.setdefault(dev["instance"], (threading.Lock(), []))
    # ponytail: in-memory per-device lock (webhook threads wait on it); a restart drops waiting sends -> they stay
    # 'pending' in GHL. Persist a queue in sqlite if campaigns ever exceed SEND_MAX_PER_HOUR routinely.
    with lock:
        time.sleep(pace_wait(hist, time.time(), SEND_GAP_S + random.uniform(0, SEND_JITTER_S), SEND_MAX_HOUR))
        st, r, fail = 0, {}, None
        for path, body in wa_send_plan(to_wa_number(phone), m.get("body") or "", m.get("attachments") or []):
            st, r = evo("POST", f"/message/{path}/{dev['instance']}", body)
            if (r.get("key") or {}).get("id"):  # remember our own sends so their fromMe echo is not re-posted to GHL
                q("insert or ignore into seen(msg_id, at) values(?,?)", "wa:" + r["key"]["id"], time.time())
            if st not in (200, 201) and not fail:
                fail = (st, r)
        hist.append(time.time())
        del hist[:-SEND_MAX_HOUR]
    return fail or (st, r)


def new_tenant_sms_type():
    """Marketplace installs default to the SMS-replacement provider, so workflow 'Send SMS' and bulk SMS can use it."""
    return 1 if GHL_SMS_PROVIDER_ID else 0


SMS_DEFAULT_STEP = ("<div class=card><p><b>Último paso para que los workflows y envíos masivos salgan por WhatsApp:</b></p>"
                    "<p>En GHL ve a <b>Ajustes → Números de teléfono → Configuración avanzada → Proveedor de SMS</b> "
                    "y elige <b>" + html.escape(PROVIDER_NAME) + "</b> como proveedor SMS por defecto.</p></div>")


def provider_body(t):
    """sms_type tenants use the SMS-replacement provider: messages land as TYPE_CUSTOM_SMS, like other WhatsApp apps."""
    if t["sms_type"] and GHL_SMS_PROVIDER_ID:
        return {"type": "SMS", "conversationProviderId": GHL_SMS_PROVIDER_ID}
    return {"type": "Custom", "conversationProviderId": GHL_PROVIDER_ID}


def provider_mode(t):
    return bool(GHL_PROVIDER_ID and t["oauth_refresh"])


def verify_ghl(raw, sig_b64):
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    try:
        Ed25519PublicKey.from_public_bytes(GHL_PUBKEY).verify(base64.b64decode(sig_b64 or ""), raw)
        return True
    except Exception:
        return False


def push_status(t, wa_id, status):
    """Mirror a WhatsApp ack (sent/delivered/read/failed) onto the GHL message the bridge sent as wa_id."""
    row = q("select ghl_id, ghl_st from seen where msg_id=?", "wa:" + wa_id)
    new = row and row[0]["ghl_id"] and ack_step(row[0]["ghl_st"], status)
    if not new:
        return
    # ponytail: read-then-write without a lock; a same-millisecond pair of acks could push one stale status
    q("update seen set ghl_st=? where msg_id=?", new, "wa:" + wa_id)
    body = {"status": new}
    if new == "failed":
        body["error"] = {"code": "1", "type": "saas", "message": "WhatsApp no pudo entregar el mensaje"}
    st, r = ghl(t, "PUT", f"/conversations/messages/{row[0]['ghl_id']}/status", body)
    log("ack", wa_id, new, "->", st)


NO_WA = "Este número no tiene WhatsApp"


def send_error(st, r):
    """Evolution/bridge send failure -> reason shown on the failed message in GHL (Spanish, for the agent)."""
    msgs = ((r or {}).get("response") or {}).get("message") if isinstance(r, dict) else None
    if st == 400 and isinstance(msgs, list) and any(isinstance(m, dict) and m.get("exists") is False for m in msgs):
        return NO_WA
    if isinstance(r, dict) and str(r.get("error", "")).startswith("Adjunto no permitido"):
        return r["error"]
    return f"Evolution {st}" + (" (no responde)" if st == 0 else "")


OUT_TRIES, OUT_RETRY_S = 6, 10  # ~1 min: covers an Evolution restart / Baileys reconnect before GHL shows 'failed'


def deliver(dev, phone, m, mid, tries=OUT_TRIES, pause=OUT_RETRY_S, status=None, send=None):
    """Send with retries while the device is not open or Evolution answers 5xx/no answer -> (ok, st, r, err).
    4xx (bad number, bad media) is final. Runs in the webhook's own thread, so sleeping is fine.
    ponytail: in-memory; a bridge restart mid-retry leaves the message 'pending' in GHL (persist it if that bites)."""
    status, send = status or device_status, send or send_wa
    st, r, err = 0, {}, "Sin dispositivo de WhatsApp conectado"
    for i in range(tries):
        if status(dev) == "open":
            st, r = send(dev, phone, m)
            if st in (200, 201):
                return True, st, r, ""
            err = send_error(st, r)
            if 400 <= st < 500:
                break
        if i < tries - 1:
            log("outbound retry", mid, dev["instance"], i + 1, err)
            time.sleep(pause)
    return False, st, r, err


def handle_provider_outbound(p):
    """ProviderOutboundMessage: {locationId, contactId, messageId, type:'SMS', phone, message, attachments}."""
    t = q("select * from tenants where location_id=?", p.get("locationId", ""))
    if t:  # group contacts carry a fictional +1555 phone in GHL: the real target (jid) is in our contacts table
        g = q("select phone from contacts where tenant_id=? and contact_id=? and phone like '%@g.us'", t[0]["id"], p.get("contactId") or "")
        p = {**p, "phone": g[0]["phone"]} if g else p
    if not t or p.get("type") != "SMS" or not p.get("phone"):
        return
    t = t[0]
    log("provider webhook", p.get("messageId"), "location", t["location_id"])
    devs = q("select * from devices where tenant_id=? order by id", t["id"])
    row = q("select device_id from contacts where tenant_id=? and phone=?", t["id"], p["phone"])
    dev = next((d for d in devs if row and d["id"] == row[0]["device_id"]), main_device(devs))
    ok, err = False, "Sin dispositivo de WhatsApp conectado"
    try:  # whatever happens, GHL gets a final status (never stuck in 'pending')
        if dev:
            ok, st, r, err = deliver(dev, p["phone"], {"body": p.get("message"), "attachments": p.get("attachments")}, p.get("messageId"))
            wa_id = (r.get("key") or {}).get("id")
            if ok and wa_id:  # accepted by WhatsApp servers = 'sent'; delivered/read come later as messages.update acks
                q("update seen set ghl_id=? where msg_id=?", p["messageId"], "wa:" + wa_id)
                push_status(t, wa_id, "sent")
                return log("provider outbound", p.get("messageId"), "sent as", wa_id)
    except Exception as e:
        ok, err = False, f"Error interno del puente ({type(e).__name__})"
        log("provider outbound error", p.get("messageId"), repr(e))
    st, r = ghl(t, "PUT", f"/conversations/messages/{p['messageId']}/status",
                {"status": "delivered"} if ok else {"status": "failed", "error": {"code": "1", "type": "saas", "message": err}})
    log("provider outbound", p.get("messageId"), "sent" if ok else err, "status->", st)


def poll_types(t):
    """Message types the poller rescues, or None to skip the tenant. Provider mode gets composer sends by webhook, but
    workflow 'Send SMS' / bulk SMS go to the location's default SMS provider: with sms_type=0 that is not us, so those
    failed TYPE_SMS are still picked up here. sms_type=1 (we are the default SMS) and held tenants are never polled."""
    if t["hold_allow"] is not None or (provider_mode(t) and t["sms_type"]):
        return None
    return ("TYPE_SMS",) if provider_mode(t) else ("TYPE_WHATSAPP", "TYPE_SMS")


def poll_tenant(t, since):
    devs = q("select * from devices where tenant_id=? order by id", t["id"])
    types = poll_types(t)
    if not devs or not types:
        return
    st, r = ghl(t, "GET", f"/conversations/search?locationId={t['location_id']}&limit=30&sort=desc&sortBy=last_message_date")
    if st != 200:
        log("poll search", t["id"], st, str(r)[:200])
        return
    seen = {x["msg_id"] for x in q("select msg_id from seen where at>?", time.time() - 86400)}
    for c in r.get("conversations") or []:
        if c.get("lastMessageDate", 0) / 1000 < since or not c.get("phone"):
            continue
        st, mr = ghl(t, "GET", f"/conversations/{c['id']}/messages?limit=20")
        for m in pick_outbound((mr.get("messages") or {}).get("messages") or [], seen, since, types):
            row = q("select device_id from contacts where tenant_id=? and phone=?", t["id"], c["phone"])
            dev = next((d for d in devs if row and d["id"] == row[0]["device_id"]), main_device(devs))
            if device_status(dev) != "open":  # Evolution hangs on sends to a disconnected instance; retry next poll
                log("outbound", m["id"], "waiting: device", dev["instance"], "not connected")
                continue
            q("insert or ignore into seen(msg_id, at) values(?,?)", m["id"], time.time())  # mark first: never double-send
            s, res = send_wa(dev, c["phone"], m)
            log("outbound", m["id"], "via", dev["instance"], "->", s, (res.get("key") or {}).get("id") or str(res)[:150])


def poller():
    start = time.time() - 120  # only messages created after boot (minus 2 min); never replays history
    while True:
        since = max(start, time.time() - 600)
        for t in q("select * from tenants"):
            try:
                poll_tenant(t, since)
            except Exception as e:
                log("poll error", t["id"], repr(e))
        q("delete from seen where at<?", time.time() - 86400 * 2)
        for f in os.scandir(os.path.join(DATA, "media")):  # privacy policy: attachments deleted after 30 days
            if f.stat().st_mtime < time.time() - 86400 * 30:
                os.remove(f.path)
        time.sleep(POLL_S)

# ---------------------------------------------------------------- devices

def device_status(dev):
    st, r = evo("GET", f"/instance/connectionState/{dev['instance']}")
    if st == 0:
        return "Evolution no responde"
    state = (r.get("instance") or {}).get("state", "unknown")
    if state == "open" and not dev["number"]:
        st, r = evo("GET", f"/instance/fetchInstances?instanceName={dev['instance']}")
        jid = (r[0] if isinstance(r, list) and r else {}).get("ownerJid") or ""
        if jid:
            q("update devices set number=? where id=?", "+" + jid.split("@")[0], dev["id"])
    return state


TG_TOKEN, TG_CHAT = os.environ.get("TG_ALERT_TOKEN", ""), os.environ.get("TG_ALERT_CHAT", "")
DOWN_GRACE = 300  # Baileys drops and reconnects on its own within seconds; only a >5 min outage is worth a message


def watch_step(dev, state, now):
    """Device-down watchdog transition -> (db updates, alert text or None). Only devices that were open once are
    watched (a device still being linked is not 'down'); one alert per outage, one recovery message when it is back."""
    name = f"«{dev['alias'] or dev['instance']}» ({dev['instance']}, {dev['tenant_name']})"
    if state == "open":
        return {"last_open": now, "down_alerted": 0}, (f"✅ WhatsApp Connect: {name} vuelve a estar conectado." if dev["down_alerted"] else None)
    if dev["last_open"] and not dev["down_alerted"] and now - dev["last_open"] > DOWN_GRACE:
        mins = int((now - dev["last_open"]) // 60)
        return {"down_alerted": 1}, (f"⚠️ WhatsApp Connect: {name} lleva {mins} min sin conexión (estado: {state}). "
                                     "Los mensajes de GHL a ese número fallan hasta que se reconecte.")
    return {}, None


def tg_alert(text):
    """Plain Telegram Bot API POST to the operator (TG_ALERT_CHAT); True when sent (or alerts not configured, so we don't retry forever)."""
    if not (TG_TOKEN and TG_CHAT):
        log("ALERT (telegram not configured):", text)
        return True
    st, r = http("POST", f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage", {}, {"chat_id": TG_CHAT, "text": text})
    log("alert", st, text[:80])
    return st == 200


CONFLICT_N, CONFLICT_WIN, CONFLICT_COOLDOWN = 5, 600, 1800
_closes, _loop_alerted = {}, {}


def conflict_step(closes, data, now):
    """connection.update data -> (close timestamps in the window, alert reason or None). >5 closes in 10 min or
    statusReason 440 (Baileys connectionReplaced = 'conflict: replaced') means a duplicate socket in Evolution."""
    if (data or {}).get("state") != "close":
        return closes, None
    closes = [t for t in closes if now - t < CONFLICT_WIN] + [now]
    if str(data.get("statusReason")) == "440":
        return closes, "statusReason 440 (conflict: replaced)"
    return closes, (f"{len(closes)} cierres en 10 min" if len(closes) > CONFLICT_N else None)


def watch_conflict(instance, payload):
    """Alert only, never auto-restart: evolution-api is shared by every device. One alert per instance per 30 min."""
    if payload.get("event") not in ("connection.update", "CONNECTION_UPDATE"):
        return
    now = time.time()
    _closes[instance], why = conflict_step(_closes.get(instance, []), payload.get("data"), now)
    if why and now - _loop_alerted.get(instance, 0) > CONFLICT_COOLDOWN:
        _loop_alerted[instance] = now
        tg_alert(f"🔁 WhatsApp Connect: conflict loop on {instance} ({why}): duplicate socket, restart evolution-api "
                 "(docker restart del contenedor de Evolution; no desvincular el dispositivo).")


def device_watchdog():
    """Polls Evolution (not webhooks): also catches Evolution itself being down, when no connection.update arrives."""
    while True:
        for dev in q("select d.*, t.name tenant_name from devices d join tenants t on t.id=d.tenant_id"):
            try:
                try:
                    state = device_status(dev)
                except Exception as e:  # Evolution unreachable
                    state = f"Evolution no responde: {type(e).__name__}"
                upd, text = watch_step(dev, state, time.time())
                if upd and (not text or tg_alert(text)):  # alert failed -> retry next round
                    q("update devices set " + ",".join(f"{k}=?" for k in upd) + " where id=?", *upd.values(), dev["id"])
            except Exception as e:
                log("watchdog error", dev["instance"], repr(e))
        time.sleep(60)


def evo_create(inst, qrcode=True):
    return evo("POST", "/instance/create", {
        "instanceName": inst, "integration": "WHATSAPP-BAILEYS", "qrcode": qrcode,
        "webhook": {"url": f"{SELF_URL}/evo/{HOOK_TOKEN}", "byEvents": False, "base64": True,
                    "events": EVO_EVENTS}})


EVO_EVENTS = ["MESSAGES_UPSERT", "MESSAGES_UPDATE", "CONNECTION_UPDATE", "QRCODE_UPDATED", "CALL", "GROUP_PARTICIPANTS_UPDATE"]


def ensure_webhooks():
    """Existing instances were created without CALL / MESSAGES_UPDATE / GROUP_PARTICIPANTS_UPDATE: re-set their webhook once at boot (idempotent)."""
    for d in q("select instance from devices"):
        st, r = evo("POST", f"/webhook/set/{d['instance']}", {"webhook": {
            "enabled": True, "url": f"{SELF_URL}/evo/{HOOK_TOKEN}", "byEvents": False, "base64": True, "events": EVO_EVENTS}})
        log("webhook set", d["instance"], st)


PAY_LINK = os.environ.get("STRIPE_PAYMENT_LINK_URL", "")  # optional: shown to new installs awaiting activation
NEW_LIMIT = int(os.environ.get("NEW_TENANT_DEVICE_LIMIT", "0"))  # 0 = Marketplace installs wait for the admin to set a limit
PENDING_MSG = "Tu cuenta está pendiente de activación: en cuanto se confirme el pago podrás vincular tus WhatsApp."


def limit_error(t, n):
    """Why tenant t (with n devices) can't add one, or None. device_limit 0 = Marketplace install awaiting payment."""
    if (t["device_limit"] or 0) <= 0:
        return PENDING_MSG
    return "Has llegado al límite de dispositivos de tu plan." if n >= t["device_limit"] else None


def create_device(t, alias, lead):
    err = limit_error(t, q("select count(*) n from devices where tenant_id=?", t["id"])[0]["n"])
    if err:  # single gate for both panels
        return None, err
    inst = f"{PREFIX}-{t['id']}-{secrets.token_hex(3)}"
    st, r = evo_create(inst)
    if st not in (200, 201):
        return None, f"Evolution {st}: {str(r)[:200]}"
    q("insert into devices(tenant_id,instance,alias,lead_capture,created) values(?,?,?,?,?)",
      t["id"], inst, alias, 1 if lead else 0, time.time())
    return inst, None


def delete_instance(inst):
    """Logout + delete. Right after logout Evolution answers 400 for a moment, so retry the delete."""
    evo("DELETE", f"/instance/logout/{inst}")
    for _ in range(5):
        if evo("DELETE", f"/instance/delete/{inst}")[0] == 200:
            return True
        time.sleep(1.5)
    log("delete: evolution kept refusing", inst)
    return False


def recreate(dev, mode):
    """QR and pairing-code linking must not share an instance (a number set by pairing breaks QR scans),
    so switching mode = delete + create fresh. Callers guarantee the instance is not open."""
    evo("DELETE", f"/instance/delete/{dev['instance']}")
    for _ in range(8):  # name takes ~1 s to free up
        time.sleep(1)
        st, r = evo_create(dev["instance"], qrcode=(mode == "qr"))
        if st in (200, 201):
            q("update devices set mode=? where id=?", mode, dev["id"])
            return None
    return f"Evolution {st}: {str(r)[:150]}"


def pairing_code(dev, number):
    """8-char link code. Evolution only issues one if the socket starts with the number (qrcode:false),
    so: never if open; otherwise delete -> recreate qrcode:false -> connect?number=. Each call = new code."""
    num = to_wa_number(number)
    if not 8 <= len(num) <= 15:
        return None, "Número no válido: escríbelo con prefijo de país, p. ej. 15555550123."
    if device_status(dev) == "open":
        return None, "Este dispositivo ya está conectado."
    if not dev["instance"].startswith(PREFIX + "-"):
        return None, "Instancia no gestionada."
    err = recreate(dev, "pair")
    if err:
        return None, err
    st, r = evo("GET", f"/instance/connect/{dev['instance']}?number={num}")
    code = r.get("pairingCode")
    if code:
        _pair[dev["instance"]] = code
    return (code, None) if code else (None, f"Evolution no devolvió código ({st}). Prueba otra vez.")


def qr_png(instance):
    st, r = evo("GET", f"/instance/connect/{instance}")
    b = r.get("base64") or ""
    return base64.b64decode(b.split(",", 1)[1]) if b.startswith("data:image") else None

def health(deep=True):
    out = {"db": False}
    try:
        out["db"] = q("select 1")[0][0] == 1
    except Exception as e:
        log("health db", repr(e))
    if deep:
        try:
            out["evolution"] = evo("GET", "/", timeout=4)[0] == 200
        except Exception as e:  # http() only maps HTTPError; a hung/refused Evolution raises
            out["evolution"] = False
            log("health evolution", repr(e))
    return {"ok": all(out.values()), **out}

# ---------------------------------------------------------------- web UI

CSS = """body{font:15px/1.5 system-ui,sans-serif;max-width:860px;margin:0 auto;padding:16px;background:#f6f7f5;color:#111}
h1{font-size:22px}table{width:100%;border-collapse:collapse;background:#fff}td,th{padding:8px;border-bottom:1px solid #e3e3e3;text-align:left}
input,button{font:inherit;padding:7px 10px;border:1px solid #bbb;border-radius:6px}button{background:#111;color:#fff;cursor:pointer}
.card{background:#fff;padding:16px;border-radius:10px;margin:14px 0}.ok{color:#0a7a32}.bad{color:#b3261e}.muted{color:#666;font-size:13px}
form.inline{display:inline}nav{display:flex;justify-content:space-between;align-items:center}"""


LOGO_SVG = '<svg xmlns="http://www.w3.org/2000/svg" width="1024" height="1024" viewBox="0 0 1024 1024"> <defs><radialGradient id="bg" cx="0.42" cy="0.32" r="0.8"><stop offset="0" stop-color="#16244a"/><stop offset="1" stop-color="#0b1326"/></radialGradient></defs><rect width="1024" height="1024" fill="url(#bg)"/> <clipPath id="fc37"><path d="M465.92,515.64L465.92,-267.72L-212.49,907.32Z"/></clipPath><g clip-path="url(#fc37)" opacity="1"><path d="M465.92,254.52L692.06,646.20L239.78,646.20Z" stroke-width="78.34" stroke-linejoin="round" fill="#2b6cee" stroke="#2b6cee"/></g> <clipPath id="fc38"><path d="M465.92,515.64L465.92,-267.72L1144.33,907.32Z"/></clipPath><g clip-path="url(#fc38)" opacity="1"><path d="M465.92,254.52L692.06,646.20L239.78,646.20Z" stroke-width="78.34" stroke-linejoin="round" fill="#5d8ff6" stroke="#5d8ff6"/></g> <clipPath id="fc39"><path d="M465.92,515.64L-212.49,907.32L1144.33,907.32Z"/></clipPath><g clip-path="url(#fc39)" opacity="1"><path d="M465.92,254.52L692.06,646.20L239.78,646.20Z" stroke-width="78.34" stroke-linejoin="round" fill="#1d4fc4" stroke="#1d4fc4"/></g> <path d="M483.68,515.64L465.92,291.07L448.16,515.64Z" fill="#0b1326"/> <path d="M457.04,531.01L660.40,627.92L474.80,500.26Z" fill="#0b1326"/> <path d="M457.04,500.26L271.44,627.92L474.80,531.01Z" fill="#0b1326"/> <circle cx="465.92" cy="515.64" r="73.11" fill="#0b1326"/> <circle cx="465.92" cy="515.64" r="57.45" fill="#b2c5ff"/> <path d="M619.52,592.90H762.88A113.66,113.66 0 0 1 876.54,706.56V769.23A51.00,51.00 0 0 1 825.55,820.22H619.52A113.66,113.66 0 0 1 505.86,706.56A113.66,113.66 0 0 1 619.52,592.90Z" fill="#0b1326"/><path d="M619.52,619.52H762.88A87.04,87.04 0 0 1 849.92,706.56V769.23A24.37,24.37 0 0 1 825.55,793.60H619.52A87.04,87.04 0 0 1 532.48,706.56A87.04,87.04 0 0 1 619.52,619.52Z" fill="#ffffff"/><circle cx="645.94" cy="706.56" r="14.80" fill="#2b6cee"/><circle cx="691.20" cy="706.56" r="14.80" fill="#2b6cee"/><circle cx="736.46" cy="706.56" r="14.80" fill="#2b6cee"/> </svg>'  # approved Stratoma app icon (~/proyectos/stratoma-brand/app-icon.svg)
FAVICON = "data:image/svg+xml," + urllib.parse.quote('<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64"> <rect width="64" height="64" rx="14.40" fill="#0b1326"/> <clipPath id="fc19"><path d="M32.00,37.25L32.00,-37.75L-32.95,74.75Z"/></clipPath><g clip-path="url(#fc19)" opacity="1"><path d="M32.00,12.25L53.65,49.75L10.35,49.75Z" stroke-width="7.50" stroke-linejoin="round" fill="#2b6cee" stroke="#2b6cee"/></g> <clipPath id="fc20"><path d="M32.00,37.25L32.00,-37.75L96.95,74.75Z"/></clipPath><g clip-path="url(#fc20)" opacity="1"><path d="M32.00,12.25L53.65,49.75L10.35,49.75Z" stroke-width="7.50" stroke-linejoin="round" fill="#5d8ff6" stroke="#5d8ff6"/></g> <clipPath id="fc21"><path d="M32.00,37.25L-32.95,74.75L96.95,74.75Z"/></clipPath><g clip-path="url(#fc21)" opacity="1"><path d="M32.00,12.25L53.65,49.75L10.35,49.75Z" stroke-width="7.50" stroke-linejoin="round" fill="#1d4fc4" stroke="#1d4fc4"/></g> <path d="M33.70,37.25L32.00,15.75L30.30,37.25Z" fill="#0b1326"/> <path d="M31.15,38.72L50.62,48.00L32.85,35.78Z" fill="#0b1326"/> <path d="M31.15,35.78L13.38,48.00L32.85,38.72Z" fill="#0b1326"/> <circle cx="32.00" cy="37.25" r="7.00" fill="#0b1326"/> <circle cx="32.00" cy="37.25" r="5.50" fill="#b2c5ff"/> </svg>')  # stratoma-brand/favicon.svg


def page(title, body, user=None):
    nav = f"<nav><b style='display:flex;gap:8px;align-items:center'>{LOGO_SVG.replace('<svg ', '<svg width=26 height=26 ', 1)}{html.escape(APP_NAME)}</b><span>{html.escape(user or '')} " + \
          ("<form class=inline method=post action=/logout><button>Salir</button></form>" if user else "") + "</span></nav>"
    return f"<!doctype html><html lang=es><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>" \
           f"<title>{html.escape(title)} · {html.escape(APP_NAME)}</title><link rel=icon href=\"{FAVICON}\"><style>{CSS}</style>{nav}<h1>{html.escape(title)}</h1>{body}"


E = html.escape


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, code, body, ctype="text/html; charset=utf-8", headers=()):
        b = body if isinstance(body, bytes) else body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(b)))
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("X-Content-Type-Options", "nosniff")
        for k, v in headers:
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(b)

    def redirect(self, to, cookie=None):
        h = [("Location", to)] + ([("Set-Cookie", cookie)] if cookie else [])
        self.send(303, "", headers=h)

    def who(self):
        c = SimpleCookie(self.headers.get("Cookie", ""))
        return unsign(c["s"].value) if "s" in c else None

    def form(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n > 2_000_000:
            return {}
        raw = self.rfile.read(n)
        if "json" in (self.headers.get("Content-Type") or ""):
            return json.loads(raw or b"{}")
        return {k: v[0] for k, v in urllib.parse.parse_qs(raw.decode()).items()}

    def member(self):
        """Tenant session -> (tenant row, "admin"|"operator", username), or (None, None, None). The tenant's own login
        (t:<id>) is the first admin; invited panel users are u:<id>."""
        w = self.who() or ""
        if w.startswith("t:"):
            t = self.tenant()
            return (t, "admin", t["username"]) if t else (None, None, None)
        u = w.startswith("u:") and q("select * from users where id=?", int(w[2:]))
        t = u and q("select * from tenants where id=?", u[0]["tenant_id"])
        return (t[0], u[0]["role"], u[0]["username"]) if t else (None, None, None)

    def tenant(self):
        w = self.who()
        if w and w.startswith("t:"):
            r = q("select * from tenants where id=?", int(w[2:]))
            return r[0] if r else None

    # ---------------- GET
    def do_GET(self):
        p = urllib.parse.urlparse(self.path)
        path = p.path
        if path == "/health":  # deep: sqlite + Evolution. ?live = process + sqlite only (Docker HEALTHCHECK: an
            h = health(deep=p.query != "live")  # unhealthy bridge would be dropped by Traefik while Evolution is down)
            return self.send(200 if h["ok"] else 503, json.dumps(h), "application/json", [("Cache-Control", "no-store")])
        if path == "/app" or path.startswith("/api/"):
            return ui_api.handle(self, "GET", path)
        if path.startswith("/l/") and groups.handle(self, "GET", path):
            return
        if path == "/" or (path == "/login" and "classic" not in p.query):
            return self.redirect("/app")  # new panel; classic pages: /login?classic, /classic, /admin
        if path.startswith("/m/") and re.fullmatch(r"/m/[\w-]{20,}\.\w+", path):
            f = os.path.join(DATA, "media", path[3:])
            if os.path.exists(f):
                ct = mimetypes.guess_type(f)[0] or "application/octet-stream"
                h = [("Content-Security-Policy", "sandbox; default-src 'none'")]  # never runs script on our origin
                if ct.split("/")[0] not in ("image", "video", "audio"):
                    h.append(("Content-Disposition", "attachment"))
                return self.send(200, open(f, "rb").read(), ct, headers=h)
            return self.send(404, "not found")
        if path == "/oauth/callback":
            return self.oauth_callback(urllib.parse.parse_qs(p.query).get("code", [""])[0])
        if path == "/login":
            return self.send(200, page("Entrar", "<form class=card method=post action=/login>"
                                       "<p><input name=u placeholder=Usuario required autocomplete=username></p>"
                                       "<p><input name=p type=password placeholder=Contraseña required autocomplete=current-password></p>"
                                       "<button>Entrar</button></form>"))
        w = self.who()
        if not w:
            return self.redirect("/login")
        if w == "admin":
            return self.admin_page() if path in ("/classic", "/admin") else self.send(404, "not found")
        t = self.tenant()
        if not t:
            return self.redirect("/login", "s=; Max-Age=0; Path=/")
        m = re.fullmatch(r"/qr/(\d+)\.png", path)
        if m:
            d = q("select * from devices where id=? and tenant_id=?", int(m.group(1)), t["id"])
            png = d and qr_png(d[0]["instance"])
            return self.send(200, png, "image/png", [("Cache-Control", "no-store")]) if png else self.send(404, "sin QR")
        m = re.fullmatch(r"/connect/(\d+)", path)
        if m:
            d = q("select * from devices where id=? and tenant_id=?", int(m.group(1)), t["id"])
            if not d:
                return self.send(404, "not found")
            state = device_status(d[0])
            if state != "open" and d[0]["mode"] == "pair" and d[0]["instance"].startswith(PREFIX + "-"):
                err = recreate(d[0], "qr")  # coming from a pairing attempt: fresh instance without number
                if err:
                    return self.send(502, page("Error", f"<p class=bad>{E(err)}</p>", t["username"]))
            body = ("<p class=ok>Conectado ✔</p><a href=/>Volver</a>" if state == "open" else
                    f"<div class=card><p>WhatsApp → Ajustes → Dispositivos vinculados → Vincular dispositivo, y escanea:</p>"
                    f"<img src='/qr/{d[0]['id']}.png?{int(time.time())}' width=280 height=280 alt='Código QR'>"
                    f"<p class=muted>Estado: {E(state)}. Se refresca solo cada 15 s.</p>"
                    f"<p><a href=/pair/{d[0]['id']}>¿No puedes escanear? Vincular con código</a></p></div>"
                    f"<script>setTimeout(()=>location.reload(),15000)</script>")
            return self.send(200, page("Conectar " + d[0]["alias"], body, t["username"]))
        m = re.fullmatch(r"/pair/(\d+)/code", path)
        if m:  # polled by the page: connectionState only, never /connect (that would rotate the code)
            d = q("select * from devices where id=? and tenant_id=?", int(m.group(1)), t["id"])
            if not d:
                return self.send(404, "not found")
            return self.send(200, json.dumps({"state": device_status(d[0]), "code": _pair.get(d[0]["instance"])}),
                             "application/json", [("Cache-Control", "no-store")])
        m = re.fullmatch(r"/pair/(\d+)", path)
        if m:
            d = q("select * from devices where id=? and tenant_id=?", int(m.group(1)), t["id"])
            return self.pair_page(t, d[0]) if d else self.send(404, "not found")
        if path == "/classic":
            return self.tenant_page(t)
        self.send(404, "not found")

    def oauth_callback(self, code):
        if not (code and GHL_CLIENT_ID):
            return self.send(400, page("Error", "<p class=bad>Falta el código de instalación.</p>"))
        tok = oauth_token({"grant_type": "authorization_code", "code": code, "user_type": "Location",
                           "redirect_uri": PUBLIC_URL + "/oauth/callback"})
        loc = tok.get("locationId")
        if not (tok.get("access_token") and loc):
            return self.send(400, page("Error", "<p class=bad>GHL no aceptó la instalación. Vuelve a intentarlo desde el Marketplace.</p>"))
        row = q("select * from tenants where location_id=?", loc)
        creds = ""
        if not row:  # self-service install: create the tenant and show its panel login once
            user, pw = "loc-" + loc[:10].lower(), secrets.token_urlsafe(12)
            # pending payment: 0 devices until the admin sets the plan (POST /api/admin/tenants/<id>)
            q("insert into tenants(name,location_id,ghl_token,username,pw_hash,device_limit,plan,sms_type,created) values(?,?,?,?,?,?,?,?,?)",
              loc, loc, "", user, hash_pw(pw), NEW_LIMIT, "standard" if NEW_LIMIT else "pending", new_tenant_sms_type(), time.time())
            tg_alert(f"🆕 WhatsApp Connect: nueva instalación del Marketplace en la subcuenta {loc}. Queda pendiente de pago "
                     "(0 dispositivos) hasta que le pongas plan y límite en el panel de admin.")
            row = q("select * from tenants where location_id=?", loc)
            creds = f"<div class=card><p>Tu acceso al panel (guárdalo, solo se muestra una vez):</p><p>Usuario <b>{E(user)}</b><br>Contraseña <b>{E(pw)}</b></p></div>"
            creds += (f"<div class=card><p><b>{E(PENDING_MSG)}</b></p>"
                      + (f"<p><a href='{E(PAY_LINK)}' target=_blank rel=noopener>Activar el plan (pago seguro con Stripe)</a></p>" if PAY_LINK else "")
                      + "</div>")
        save_tokens(row[0]["id"], tok)
        log("oauth installed", loc)
        self.send(200, page("Instalado ✔", f"<p class=ok>App instalada en la subcuenta {E(loc)}.</p>{creds}{SMS_DEFAULT_STEP if GHL_SMS_PROVIDER_ID else ''}<p><a href=/login>Ir al panel</a></p>"))

    def pair_page(self, t, d, code=None, number="", err=""):
        state = device_status(d)
        if state == "open":
            return self.send(200, page("Conectar " + d["alias"], "<p class=ok>Conectado ✔</p><a href=/>Volver</a>", t["username"]))
        body = (f"<p class=bad>{E(err)}</p>" if err else "") + (
            f"<div class=card><p>En el móvil: WhatsApp → Dispositivos vinculados → Vincular dispositivo → "
            f"<b>Vincular con el número de teléfono</b>, y escribe:</p>"
            f"<p id=code style='font:700 44px/1.2 ui-monospace,monospace;letter-spacing:6px'>{E(code[:4])}-{E(code[4:])}</p>"
            f"<p class=muted id=st>WhatsApp cambia el código cada ~30 s: esta pantalla muestra siempre el vigente. "
            f"No pidas otro salvo que lleve más de 2 min sin conectar.</p></div>"
            f"<script>setInterval(async()=>{{try{{const r=await(await fetch('/pair/{d['id']}/code',{{cache:'no-store'}})).json();"
            f"if(r.state==='open'){{document.getElementById('code').textContent='Conectado ✔';document.getElementById('st').textContent='';return}}"
            f"if(r.code)document.getElementById('code').textContent=r.code.slice(0,4)+'-'+r.code.slice(4)}}catch(e){{}}}},3000)</script>"
            if code else "") + \
            f"<form class=card method=post action=/pair/{d['id']}><p>Número del WhatsApp a vincular, con prefijo de país:</p>" \
            f"<p><input name=number inputmode=tel required placeholder='15555550123' value='{E(number)}'> " \
            f"<button>{'Nuevo código' if code else 'Obtener código'}</button></p></form>" \
            f"<p><a href=/pair/{d['id']}>Comprobar si ya está conectado</a> · <a href=/connect/{d['id']}>Usar QR</a> · <a href=/>Volver</a></p>"
        self.send(200, page("Vincular con código · " + d["alias"], body, t["username"]))

    def tenant_page(self, t, err=""):
        devs = q("select * from devices where tenant_id=? order by id", t["id"])
        rows = ""
        for d in devs:
            st = device_status(d)
            cls = "ok" if st == "open" else "bad"
            rows += (f"<tr><td>{E(d['number'] or '—')}</td><td>{E(d['alias'])}</td><td class={cls}>{E(st)}"
                     + ("" if st == "open" else f" · <a href=/connect/{d['id']}>QR</a>") +
                     f"</td><td>{'sí' if d['lead_capture'] else 'no'}</td><td><form class=inline method=post action=/device/delete "
                     f"onsubmit=\"return confirm('¿Borrar dispositivo?')\"><input type=hidden name=id value={d['id']}><button>Borrar</button></form></td></tr>")
        full = len(devs) >= t["device_limit"]
        body = (f"<p class=muted>Subcuenta GHL {E(t['location_id'])} · plan {E(t['plan'])} · {len(devs)}/{t['device_limit']} dispositivos</p>"
                + (f"<p class=bad>{E(err)}</p>" if err else "") +
                "<table><tr><th>Número</th><th>Alias</th><th>Estado</th><th>Captar leads</th><th></th></tr>" + rows + "</table>"
                + (f"<p class=muted>{E(limit_error(t, len(devs)))}</p>" if full else
                   "<form class=card method=post action=/device/add><b>Añadir dispositivo</b><p><input name=alias placeholder='Alias (p. ej. Ventas)' required maxlength=60> "
                   "<label><input type=checkbox name=lead checked> Captar leads (crear contacto si no existe)</label></p><button>Añadir y mostrar QR</button></form>"))
        self.send(200, page(t["name"], body, t["username"]))

    def admin_page(self, msg=""):
        rows = "".join(f"<tr><td>{r['id']}</td><td>{E(r['name'])}</td><td>{E(r['location_id'])}</td><td>{E(r['username'])}</td>"
                       f"<td>{r['n']}/{r['device_limit']}</td><td>{E(r['plan'])}</td></tr>"
                       for r in q("select t.*, (select count(*) from devices d where d.tenant_id=t.id) n from tenants t order by id"))
        body = (f"<p class=ok>{E(msg)}</p>" if msg else "") + \
            "<table><tr><th>#</th><th>Cliente</th><th>Location</th><th>Usuario</th><th>Disp.</th><th>Plan</th></tr>" + rows + "</table>" \
            "<form class=card method=post action=/admin/tenant><b>Nuevo cliente</b>" \
            "<p><input name=name placeholder=Nombre required> <input name=location_id placeholder='Location ID GHL' required></p>" \
            "<p><input name=ghl_token placeholder='Private Integration Token (pit-…)' required size=40></p>" \
            "<p><input name=username placeholder=Usuario required> <input name=password type=password placeholder='Contraseña (≥10)' required minlength=10></p>" \
            "<p><input name=device_limit type=number value=5 min=1 max=50> <input name=plan value=standard></p><button>Crear</button></form>"
        self.send(200, page("Clientes", body, "admin"))

    # ---------------- POST
    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/api/"):
            return ui_api.handle(self, "POST", path)
        if path.startswith(("/ghl/action/", "/ghl/mkt/")):
            return groups.handle(self, "POST", path) or self.send(404, "not found")
        if path == f"/evo/{HOOK_TOKEN}" and HOOK_TOKEN:
            try:
                payload = self.form()
                handle_inbound(payload.get("instance", ""), payload)
            except Exception as e:
                log("inbound error", repr(e))
            return self.send(200, "ok", "text/plain")
        if path == "/ghl/outbound":
            n = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(n) if n < 2_000_000 else b""
            if not verify_ghl(raw, self.headers.get("X-GHL-Signature")):
                log("provider webhook rejected: bad signature")
                return self.send(401, "bad signature", "text/plain")
            try:
                threading.Thread(target=handle_provider_outbound, args=(json.loads(raw),), daemon=True).start()
            except Exception as e:
                log("provider webhook error", repr(e))
            return self.send(200, "ok", "text/plain")
        if path == "/login":
            ip = self.headers.get("X-Forwarded-For", self.client_address[0]).split(",")[0].strip()
            f = self.form()
            u, pw = str(f.get("u", ""))[:80], f.get("p", "")
            if throttled(ip) or throttled("user:" + u):
                return self.send(429, page("Entrar", "<p class=bad>Demasiados intentos. Espera 15 min.</p>"))
            who = None
            if ADMIN_PASS and hmac.compare_digest(u, ADMIN_USER) and hmac.compare_digest(pw, ADMIN_PASS):
                who = "admin"
            else:
                r = q("select * from tenants where username=?", u)
                if r and check_pw(pw, r[0]["pw_hash"]):
                    who = f"t:{r[0]['id']}"
                else:  # panel users invited by the tenant admin
                    r = q("select * from users where username=?", u)
                    if r and check_pw(pw, r[0]["pw_hash"]):
                        who = f"u:{r[0]['id']}"
            if not who:
                for k in (ip, "user:" + u):  # an attacker rotating IPs still hits the per-username limit
                    n, _ = _fails.get(k, (0, 0))
                    _fails[k] = (n + 1, time.time())
                return self.send(401, page("Entrar", "<p class=bad>Usuario o contraseña incorrectos.</p><a href=/login>Reintentar</a>"))
            _fails.pop(ip, None)
            _fails.pop("user:" + u, None)
            return self.redirect("/", f"s={sign(who)}; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age=43200")
        if path == "/logout":
            return self.redirect("/login", "s=; Max-Age=0; Path=/")
        w = self.who()
        if not w:
            return self.redirect("/login")
        f = self.form()
        if w == "admin" and path == "/admin/tenant":
            try:
                q("insert into tenants(name,location_id,ghl_token,username,pw_hash,device_limit,plan,created) values(?,?,?,?,?,?,?,?)",
                  f["name"][:80], f["location_id"].strip(), enc(f["ghl_token"].strip()), f["username"].strip(),
                  hash_pw(f["password"]) if len(f.get("password", "")) >= 10 else 1 / 0,
                  max(1, int(f.get("device_limit") or 5)), f.get("plan") or "standard", time.time())
                return self.admin_page("Cliente creado.")
            except Exception as e:
                return self.admin_page(f"Error: {type(e).__name__}")
        t = self.tenant()
        if not t:
            return self.redirect("/login")
        if path == "/device/add":
            inst, err = create_device(t, (f.get("alias") or "WhatsApp")[:60], f.get("lead") == "on")
            if err:
                return self.tenant_page(t, err)
            d = q("select id from devices where instance=?", inst)[0]
            return self.redirect(f"/connect/{d['id']}")
        m = re.fullmatch(r"/pair/(\d+)", path)
        if m:
            d = q("select * from devices where id=? and tenant_id=?", int(m.group(1)), t["id"])
            if not d:
                return self.send(404, "not found")
            code, err = pairing_code(d[0], f.get("number", ""))
            return self.pair_page(t, d[0], code, f.get("number", "")[:20], err or "")
        if path == "/device/delete":
            d = q("select * from devices where id=? and tenant_id=?", int(f.get("id") or 0), t["id"])
            if d and d[0]["instance"].startswith(PREFIX + "-"):
                delete_instance(d[0]["instance"])
                q("delete from devices where id=?", d[0]["id"])
            return self.redirect("/")
        self.send(404, "not found")

# ---------------------------------------------------------------- selfcheck


def selfcheck():
    global GHL_CALL_PROVIDER_ID, GHL_PROVIDER_ID
    assert media_ext("text/html", "x.html") == ".bin" and media_ext("image/svg+xml", "a.svg") == ".bin"
    assert media_ext("application/xml", "a.xhtml") == ".bin" and media_ext("", "") == ".bin"
    assert media_ext("image/jpeg", "") == ".jpg" and media_ext("audio/ogg; codecs=opus", "") == ".ogg"
    assert media_ext("image/jpeg", "x.png") == ".jpg" and mimetypes.guess_type("a.ogg")[0] == "audio/ogg"
    assert media_ext("application/octet-stream", "Contrato.PDF") == ".pdf"
    k = "in:selfcheck-%s" % secrets.token_hex(4)
    assert claim(k) and not claim(k)  # second delivery of the same wa_id is rejected
    q("delete from seen where msg_id=?", k)
    up = lambda key, msg, **kw: {"event": "messages.upsert", "instance": "wgb-1-x", "data": {"key": key, "message": msg, **kw}}
    r = parse_evo(up({"remoteJid": "15555550123@s.whatsapp.net", "fromMe": False, "id": "A"}, {"conversation": "hola"}, pushName="Ana"))
    assert r["phone"] == "+15555550123" and r["text"] == "hola" and r["name"] == "Ana" and r["media_b64"] is None
    r = parse_evo(up({"remoteJid": "15555550123@s.whatsapp.net", "fromMe": True, "id": "B"}, {"conversation": "x"},
                     pushName="Owner", messageTimestamp=1796376000))
    assert r["from_me"] and r["phone"] == "+15555550123" and r["name"] == "" and r["ts"] == 1796376000
    r = parse_evo(up({"remoteJid": "1203630@g.us", "participant": "15555550123@s.whatsapp.net", "id": "G"},
                     {"conversation": "fuga en el baño"}, pushName="Ana"))
    assert r["phone"] == "1203630@g.us" and r["name"] == "" and r["text"] == "Ana (+15555550123): fuga en el baño"
    r = parse_evo(up({"remoteJid": "1203630@g.us", "participant": "15555550123@s.whatsapp.net", "id": "G2"},
                     {"imageMessage": {"mimetype": "image/jpeg"}}, pushName="Ana", base64="eA=="))
    assert r["text"] == "Ana (+15555550123)" and r["mime"] == "image/jpeg"
    assert to_mp3(None) is None and to_mp3("/x/a.jpg") == "/x/a.jpg"
    r = parse_evo(up({"remoteJid": "1203630@g.us", "participant": "77@lid", "fromMe": True, "id": "H"}, {"conversation": "voy"}))
    assert r["from_me"] and r["text"] == "voy" and to_wa_number(r["phone"]) == "1203630@g.us"
    assert to_wa_number("+34 600-111") == "34600111"
    assert parse_evo(up({"remoteJid": "status@broadcast"}, {"conversation": "s"})) is None
    r = parse_evo(up({"remoteJid": "999@lid", "remoteJidAlt": "15555550111@s.whatsapp.net"}, {"extendedTextMessage": {"text": "lid"}}))
    assert r["phone"] == "+15555550111" and r["text"] == "lid"
    assert parse_evo(up({"remoteJid": "999@lid"}, {"conversation": "sin número"})) is None
    r = parse_evo(up({"remoteJid": "15555550123@s.whatsapp.net"}, {"imageMessage": {"caption": "foto", "mimetype": "image/jpeg"}}, base64="AAAA"))
    assert r["mime"] == "image/jpeg" and r["text"] == "foto" and r["media_b64"] == "AAAA"
    assert parse_evo(up({"remoteJid": "15555550123@s.whatsapp.net"}, {"reactionMessage": {"text": "👍"}}))["text"] == "👍 Reacción a un mensaje"
    assert parse_evo(up({"remoteJid": "15555550123@s.whatsapp.net"}, {"reactionMessage": {"text": ""}})) is None  # reaction removed
    assert parse_evo({"event": "connection.update", "data": {}}) is None
    pe = lambda msg, **kw: parse_evo(up({"remoteJid": "15555550100@s.whatsapp.net", "id": "W"}, msg, **kw))
    img = {"imageMessage": {"caption": "álbum", "mimetype": "image/jpeg"}}
    r = pe({"associatedChildMessage": {"message": img}, "messageContextInfo": {}}, base64="BBBB")
    assert r["mime"] == "image/jpeg" and r["text"] == "álbum" and r["media_b64"] == "BBBB"
    assert pe({"ptvMessage": {"mimetype": "video/mp4"}})["mime"] == "video/mp4"
    assert pe({"viewOnceMessageV2": {"message": img}})["mime"] == "image/jpeg"
    assert pe({"ephemeralMessage": {"message": {"conversation": "efímero"}}})["text"] == "efímero"
    assert pe({"ephemeralMessage": {"message": {"viewOnceMessage": {"message": img}}}})["mime"] == "image/jpeg"
    r = pe({"documentWithCaptionMessage": {"message": {"documentMessage": {"caption": "pie", "mimetype": "application/pdf", "fileName": "a.pdf"}}}})
    assert r["mime"] == "application/pdf" and r["text"] == "pie" and r["filename"] == "a.pdf"
    assert pe({"locationMessage": {"degreesLatitude": 40.4, "degreesLongitude": -3.7}})["text"] == "📍 https://maps.google.com/?q=40.4,-3.7"
    vc = "BEGIN:VCARD\nVERSION:3.0\nFN:Ana\nTEL;type=CELL;waid=15555550101:+1 555 555 0101\nEND:VCARD"
    assert pe({"contactMessage": {"displayName": "Ana", "vcard": vc}})["text"] == "👤 Ana +1 555 555 0101"
    assert pe({"contactsArrayMessage": {"contacts": [{"displayName": "A", "vcard": vc}, {"displayName": "B"}]}})["text"].count("👤") == 2
    assert pe({"pollCreationMessageV3": {"name": "¿?"}})["text"] == "[tipo de mensaje de WhatsApp no soportado]"
    ctx = lambda qm: {"contextInfo": {"stanzaId": "Q1", "quotedMessage": qm}}
    r = pe({"extendedTextMessage": {"text": "sí", **ctx({"conversation": "¿Te encaja la habitación\n de 600?"})}})
    assert r["text"] == "↪ «¿Te encaja la habitación de 600?»\nsí"
    r = pe({"imageMessage": {"caption": "esta", "mimetype": "image/jpeg", **ctx({"imageMessage": {"mimetype": "image/jpeg"}})}}, base64="AA")
    assert r["text"] == "↪ «[adjunto]»\nesta" and r["mime"] == "image/jpeg"
    assert pe({"extendedTextMessage": {"text": "ok", **ctx({"conversation": "x" * 100})}})["text"] == "↪ «" + "x" * 80 + "…»\nok"
    assert pe({"extendedTextMessage": {"text": "sin cita", "contextInfo": {"stanzaId": None}}})["text"] == "sin cita"
    assert pe({"albumMessage": {}, "messageContextInfo": {}}) is None and pe({"protocolMessage": {"type": 3}}) is None
    assert pe({"protocolMessage": {"type": 0}, "messageContextInfo": {}})["text"] == "🗑️ Mensaje eliminado en WhatsApp"
    assert pe({"protocolMessage": {"type": "REVOKE"}})["text"].startswith("🗑️")
    assert pe({"editedMessage": {"message": {"protocolMessage": {"type": 14}}}}) is None  # edit without content
    ev = pe({"reactionMessage": {"key": {"id": "ORIG"}, "text": "👍"}})["event"]
    assert ev == {"kind": "reaction", "emoji": "👍", "ref": "ORIG"} and pe({"conversation": "hola"})["event"] is None
    assert event_note(ev, "¿Te encaja\nenero?") == '👍 Reacción (WhatsApp) a: "¿Te encaja enero?"'
    assert event_note(ev, None) == "👍 Reacción (WhatsApp) a un mensaje"
    assert event_note({"kind": "edit", "new": "precio 600"}, "precio 650") == '✏️ Mensaje editado (WhatsApp): "precio 600" (antes: "precio 650")'
    assert event_note({"kind": "delete"}, "x" * 130) == '🗑️ Mensaje eliminado (WhatsApp): "' + "x" * 120 + '…"'
    assert event_note({"kind": "delete"}, None) == "🗑️ Mensaje eliminado (WhatsApp)"
    ed = {"protocolMessage": {"key": {"id": "X"}, "type": 14, "editedMessage": {"conversation": "precio 600"}}, "messageContextInfo": {}}
    assert pe(ed)["event"] == {"kind": "edit", "new": "precio 600", "ref": "X"}
    assert pe(ed)["text"] == "✏️ Mensaje editado: precio 600" and pe({"editedMessage": {"message": ed}})["text"].endswith("600")
    assert pe({"protocolMessage": {"type": 14, "editedMessage": {"imageMessage": {"caption": "nuevo pie"}}}})["text"] == "✏️ Mensaje editado: nuevo pie"
    assert qr_event_code({"event": "qrcode.updated", "data": {"qrcode": {"pairingCode": "VZC5293N"}}}) == "VZC5293N"
    assert qr_event_code({"event": "messages.upsert", "data": {}}) is None
    assert not verify_ghl(b"{}", base64.b64encode(b"x" * 64).decode()) and not verify_ghl(b"{}", None)
    now = "2026-12-04T10:00:00.000Z"
    msgs = [
        {"id": "1", "direction": "outbound", "messageType": "TYPE_WHATSAPP", "status": "failed", "body": "a", "dateAdded": now},
        {"id": "2", "direction": "outbound", "messageType": "TYPE_SMS", "status": "delivered", "body": "real sms", "dateAdded": now},
        {"id": "3", "direction": "inbound", "messageType": "TYPE_WHATSAPP", "status": "delivered", "body": "in", "dateAdded": now},
        {"id": "4", "direction": "outbound", "messageType": "TYPE_EMAIL", "status": "failed", "body": "mail", "dateAdded": now},
        {"id": "5", "direction": "outbound", "messageType": "TYPE_SMS", "status": "failed", "body": "old", "dateAdded": "2020-01-01T00:00:00Z"},
        {"id": "6", "direction": "outbound", "messageType": "TYPE_SMS", "status": "failed", "body": "b", "dateAdded": now},
    ]
    assert [m["id"] for m in pick_outbound(msgs, {"6"}, iso_ts(now) - 60)] == ["1"]
    assert [m["id"] for m in pick_outbound(msgs, set(), iso_ts(now) - 60)] == ["1", "6"]
    assert [m["id"] for m in pick_outbound(msgs, set(), iso_ts(now) - 60, ("TYPE_SMS",))] == ["6"]
    oa = "x" if GHL_PROVIDER_ID else ""
    assert poll_types({"hold_allow": None, "oauth_refresh": "", "sms_type": 0}) == ("TYPE_WHATSAPP", "TYPE_SMS")
    assert poll_types({"hold_allow": "", "oauth_refresh": "", "sms_type": 0}) is None
    if oa:  # provider mode: only failed default-SMS sends, and never when we are the default SMS provider
        assert poll_types({"hold_allow": None, "oauth_refresh": oa, "sms_type": 0}) == ("TYPE_SMS",)
        assert poll_types({"hold_allow": None, "oauth_refresh": oa, "sms_type": 1}) is None
    assert to_wa_number("+1 555-555 0123") == "15555550123"
    assert unsign(sign("t:1")) == "t:1" and unsign("t:2" + sign("t:1")[3:]) is None and unsign("x|1|y") is None
    h = hash_pw("correct horse")
    assert check_pw("correct horse", h) and not check_pw("wrong", h)
    assert not held({"hold_allow": None}, "+15555550123") and held({"hold_allow": ""}, "+15555550123")
    assert not held({"hold_allow": "+15555550110,+15555550123"}, "+15555550123")
    if GHL_SMS_PROVIDER_ID:
        assert provider_body({"sms_type": 1})["conversationProviderId"] == GHL_SMS_PROVIDER_ID
    assert provider_body({"sms_type": 0})["type"] == "Custom"
    if GHL_SMS_PROVIDER_ID and GHL_PROVIDER_ID:  # refused SMS-provider inbound falls back to Custom once
        b = {"type": "SMS", "conversationProviderId": GHL_SMS_PROVIDER_ID, "message": "x"}
        assert inbound_fallback(b, 401) == {"type": "Custom", "conversationProviderId": GHL_PROVIDER_ID, "message": "x"}
        assert inbound_fallback(b, 201) is None and inbound_fallback(b, 500) is None
        assert inbound_fallback({"type": "Custom", "conversationProviderId": GHL_PROVIDER_ID}, 401) is None
    assert new_tenant_sms_type() == (1 if GHL_SMS_PROVIDER_ID else 0)
    # voice note -> Call-type body only for inbound 1:1 audio with an attachment
    saved = GHL_CALL_PROVIDER_ID, GHL_PROVIDER_ID
    GHL_CALL_PROVIDER_ID, GHL_PROVIDER_ID = "CALLP", GHL_PROVIDER_ID or "P"
    vt, vd, vb = {"oauth_refresh": "x"}, {"number": "+15555550111"}, {"message": " ", "attachments": ["https://x/a.mp3"]}
    vm = {"phone": "+15555550123", "mime": "audio/ogg; codecs=opus", "from_me": False}
    vc = voice_call_body(vt, vd, vm, vb)
    assert vc["type"] == "Call" and vc["conversationProviderId"] == "CALLP" and vc["message"] == "🎙️ Nota de voz"
    assert vc["call"] == {"from": "+15555550123", "to": "+15555550111", "status": "voicemail"} and vc["attachments"] == vb["attachments"]
    assert voice_call_body(vt, vd, {**vm, "from_me": True}, vb) is None
    assert voice_call_body(vt, vd, {**vm, "mime": "image/jpeg"}, vb) is None
    assert voice_call_body(vt, vd, {**vm, "phone": "1203@g.us"}, vb) is None
    assert voice_call_body(vt, vd, vm, {"message": "x"}) is None
    GHL_CALL_PROVIDER_ID = ""
    assert voice_call_body(vt, vd, vm, vb) is None
    GHL_CALL_PROVIDER_ID, GHL_PROVIDER_ID = saved
    # device tags, lowercase like GHL stores them
    assert device_tags({"alias": "Main"}, False) == ["[device] - main"]
    assert device_tags({"alias": " Ana Sales - Captación "}, True) == ["[device] - ana sales - captación", "[whatsapp] - lead capture"]
    assert device_tags({"alias": ""}, False) == ["[device] - default"]
    # per-device options: ads data, message source, main device
    ad = {"externalAdReply": {"title": "Habitación Centro", "sourceUrl": "https://fb.me/x", "ctwaClid": "CL1", "sourceType": "ad"}}
    assert pe({"extendedTextMessage": {"text": "info", "contextInfo": ad}})["ad"] == {"title": "Habitación Centro", "url": "https://fb.me/x", "ctwa": "CL1"}
    assert pe({"conversation": "info"}, contextInfo=ad)["ad"]["ctwa"] == "CL1"  # Evolution's data.contextInfo copy
    assert pe({"conversation": "hola"})["ad"] is None and pe({"extendedTextMessage": {"text": "x", **ctx({"conversation": "y"})}})["ad"] is None
    assert ad_note({"title": "Habitación Centro", "url": "https://fb.me/x"}) == "📣 Vino de un anuncio: Habitación Centro · https://fb.me/x"
    assert ad_note({"title": None, "url": None}) == "📣 Vino de un anuncio: (sin título)"
    sd = {"alias": "default", "show_source_in": 1, "show_source_out": 0}
    assert with_source("hola", sd, False) == "[default] hola" and with_source("hola", sd, True) == "hola"
    assert with_source("ok", {**sd, "show_source_out": 1, "alias": ""}, True) == "[default] ok"
    assert main_device([]) is None and main_device([{"id": 1, "main": 0}, {"id": 2, "main": 0}])["id"] == 1
    assert main_device([{"id": 1, "main": 0}, {"id": 2, "main": 1}])["id"] == 2
    # calls: Baileys WACallEvent via Evolution `call` webhook
    cev = lambda **d: {"event": "call", "instance": "wgb-1-x", "data": {"id": "C1", "from": "15555550123@s.whatsapp.net",
                                                                        "chatId": "15555550123@s.whatsapp.net", "date": "2026-12-04T17:02:00.000Z", **d}}
    assert parse_call(cev(status="offer")) is None and parse_call(cev(status="ringing")) is None
    c = parse_call(cev(status="timeout"))
    assert c == {"id": "C1", "phone": "+15555550123", "outcome": "perdida", "video": False, "ts": 1796403720.0}
    assert call_text(c) == "📞 Llamada de WhatsApp entrante · 4/12/26, 18:02 · perdida"
    assert parse_call(cev(status="reject", isVideo=True))["outcome"] == "rechazada"
    assert call_text(parse_call(cev(status="accept", isVideo=True))).startswith("📞 Videollamada de WhatsApp entrante")
    assert parse_call(cev(status="terminate"))["outcome"] == "perdida"
    assert parse_call(cev(status="timeout", **{"from": "999@lid", "chatId": "999@lid", "callerPn": "15555550111@s.whatsapp.net"}))["phone"] == "+15555550111"
    assert parse_call(cev(status="timeout", **{"from": "999@lid", "chatId": "999@lid"})) is None
    assert parse_call(cev(status="timeout", isGroup=True)) is None
    assert parse_call({"event": "messages.upsert", "data": {"status": "timeout", "id": "x"}}) is None
    # device-down watchdog
    d = lambda **kw: {"alias": "Ventas", "instance": "wgb-1-x", "tenant_name": "T", "last_open": None, "down_alerted": 0, **kw}
    assert watch_step(d(), "connecting", 10_000) == ({}, None)  # never linked: not watched
    assert watch_step(d(), "open", 10_000) == ({"last_open": 10_000, "down_alerted": 0}, None)
    assert watch_step(d(last_open=9_900), "close", 10_000) == ({}, None)  # inside grace: Baileys reconnect
    upd, txt = watch_step(d(last_open=9_000), "close", 10_000)
    assert upd == {"down_alerted": 1} and "16 min" in txt and "«Ventas»" in txt
    assert watch_step(d(last_open=9_000, down_alerted=1), "close", 20_000) == ({}, None)  # one alert per outage
    upd, txt = watch_step(d(last_open=9_000, down_alerted=1), "open", 20_000)
    assert upd == {"last_open": 20_000, "down_alerted": 0} and txt.startswith("✅")
    ack = lambda st, fm=True: {"event": "messages.update", "data": {"keyId": "K1", "fromMe": fm, "status": st}}
    assert parse_ack(ack("DELIVERY_ACK")) == ("K1", "delivered") and parse_ack(ack("PLAYED")) == ("K1", "read")
    assert parse_ack(ack("ERROR")) == ("K1", "failed") and parse_ack(ack("SERVER_ACK")) is None
    assert parse_ack(ack("READ", fm=False)) is None and parse_ack(up({}, {})) is None  # their messages: no status
    assert ack_step(None, "sent") == "sent" and ack_step("sent", "delivered") == "delivered" and ack_step("sent", "read") == "read"
    assert ack_step("read", "delivered") is None and ack_step("read", "sent") is None and ack_step("delivered", "delivered") is None
    assert ack_step("sent", "failed") == "failed" and ack_step("delivered", "failed") is None and ack_step("failed", "read") is None
    pl = wa_send_plan("1555", "hola", ["https://x/a/rec.webm?x=1", "https://x/b/f.jpg"])
    assert [p for p, _ in pl] == ["sendText", "sendWhatsAppAudio", "sendMedia"] and pl[0][1]["text"] == "hola"
    assert pl[1][1] == {"number": "1555", "audio": "https://x/a/rec.webm?x=1"} and pl[2][1]["caption"] == ""
    pl = wa_send_plan("1555", "foto", ["https://x/f.png", "https://x/v.mp3"])
    assert [p for p, _ in pl] == ["sendMedia", "sendWhatsAppAudio"] and pl[0][1]["caption"] == "foto" and pl[0][1]["mediatype"] == "image"
    assert wa_send_plan("1555", "t", []) == [("sendText", {"number": "1555", "text": "t"})]
    assert [p for p, _ in wa_send_plan("1555", "", ["https://x/n.ogg"])] == ["sendWhatsAppAudio"]
    assert wa_send_plan("1555", "", ["https://x/v.mp4"])[0][1]["mediatype"] == "video"
    # anti-ban pacing per device
    assert pace_wait([], 1000, 5, 3) == 0 and pace_wait([990], 1000, 5, 3) == 0
    assert pace_wait([998], 1000, 5, 3) == 3  # min gap
    assert pace_wait([100, 200, 900], 4000, 5, 3) == 0  # 100 and 200 are outside the hour window
    assert pace_wait([100, 200, 900], 1000, 5, 3) == 2700  # 3 in the last hour = cap: wait for 100 to age out
    assert pace_wait([800, 900, 999], 1000, 5, 3) == 3400  # hourly cap hit: wait until the oldest of the last 3 ages out
    # conflict-loop detector
    cs, w = [], None
    for i in range(6):
        cs, w = conflict_step(cs, {"state": "close", "statusReason": 428}, 1000 + i)
    assert len(cs) == 6 and w == "6 cierres en 10 min"
    assert conflict_step([1000] * 5, {"state": "close"}, 1000 + 601) == ([1601], None)  # old closes aged out
    assert conflict_step([], {"state": "close", "statusReason": 440}, 5)[1].startswith("statusReason 440")
    assert conflict_step([1, 2, 3, 4, 5, 6], {"state": "open"}, 7) == ([1, 2, 3, 4, 5, 6], None)
    assert conflict_step([], None, 7) == ([], None)
    # oauth refresh: concurrent callers refresh once; invalid_grant alerts once per tenant per day
    g, calls, alerts = globals(), [], []
    real = g["oauth_token"], g["tg_alert"]
    loc = "selfcheck-" + secrets.token_hex(4)
    q("insert into tenants(name,location_id,username,oauth_access,oauth_refresh,oauth_exp) values(?,?,?,?,?,0)", "SC", loc, loc, "old", "r1")
    tid = q("select id from tenants where location_id=?", loc)[0]["id"]
    try:
        g["tg_alert"] = lambda text: alerts.append(text) or True
        g["oauth_token"] = lambda f: calls.append(f) or time.sleep(0.2) or {"access_token": "new", "refresh_token": "r2", "expires_in": 86399}
        ths = [threading.Thread(target=bearer, args=(q("select * from tenants where id=?", tid)[0],)) for _ in range(5)]
        [x.start() for x in ths]
        [x.join() for x in ths]
        assert len(calls) == 1 and bearer(q("select * from tenants where id=?", tid)[0]) == "new"
        q("update tenants set oauth_exp=0 where id=?", tid)
        g["oauth_token"] = lambda f: {"_status": 400}
        tt = q("select * from tenants where id=?", tid)[0]
        assert bearer(tt) == "new" and bearer(tt) == "new" and len(alerts) == 1 and "reinstalar" in alerts[0]
    finally:
        g["oauth_token"], g["tg_alert"] = real
        _oauth_alerted.pop(tid, None)
        q("delete from tenants where id=?", tid)
    h = health(deep=False)
    assert h == {"ok": True, "db": True}
    assert "evolution" in health(deep=True)  # deep check reports Evolution (unreachable in the build env -> ok False)
    fake = lambda ips: (lambda h, port, proto=0: [(2, 1, 6, "", (ip, port)) for ip in ips])
    assert public_url("https://static-assets.internal.usercontent.site/a.jpg", fake(["34.1.2.3"]))
    assert not public_url("http://169.254.169.254/latest/meta-data", fake(["169.254.169.254"]))
    assert not public_url("http://evo-postgres:5432/", fake(["172.20.0.5"])) and not public_url("https://x.io/", fake(["34.1.2.3", "10.0.0.1"]))
    assert not public_url("file:///etc/passwd") and not public_url("gopher://x/") and not public_url("http://[::1]/", fake(["::1"]))
    assert send_wa({"instance": "wgb-1-x"}, "+1555", {"attachments": ["http://127.0.0.1:8080/instance/fetchInstances"]})[0] == 400
    assert dec(enc("pit-abc")) == "pit-abc" and enc("pit-abc").startswith("enc:")
    e1 = enc("pit-abc")
    assert enc(e1) == e1 and dec("plain") == "plain" and enc("") == "" and enc(None) is None and "pit-abc" not in e1
    assert http("GET", "http://127.0.0.1:9/", {}, timeout=2)[0] == 0  # refused: (0, error), never raises
    assert http("GET", "http://10.255.255.1/", {}, timeout=1)[0] == 0  # timeout
    nowa = {"status": 400, "error": "Bad Request", "response": {"message": [{"jid": "15555550142@s.whatsapp.net", "exists": False}]}}
    assert send_error(400, nowa) == NO_WA and send_error(500, {}) == "Evolution 500" and send_error(0, {}).endswith("(no responde)")
    assert send_error(400, {"error": "Adjunto no permitido: la URL no es pública"}).startswith("Adjunto")
    assert deliver({"instance": "wgb-1-x"}, "+1555", {}, "M", tries=3, pause=0, status=lambda d: "open", send=lambda *a: (400, nowa))[3] == NO_WA
    # stale contact cache: a refused cached conversation is forgotten, re-resolved and posted once more
    g, posts = globals(), []
    real = g["ensure_contact"], g["ghl"]
    q("insert or replace into contacts values(?,?,?,?,?)", -99, "+15555550199", "OLDC", "OLDCONV", 1)
    try:
        g["ensure_contact"] = lambda t, dev, ph, nm: (lambda r: (r[0]["contact_id"], r[0]["conversation_id"]) if r else ("NEWC", "NEWCONV"))(
            q("select * from contacts where tenant_id=? and phone=?", -99, ph))
        g["ghl"] = lambda t, m, path, body=None: posts.append(body["conversationId"]) or ((404, {"msg": "not found"}) if len(posts) == 1 else (201, {"messageId": "X"}))
        tt, mm = {"id": -99, "oauth_refresh": "", "sms_type": 0}, {"phone": "+15555550199", "name": "", "text": "hola", "media_b64": None, "mime": None, "from_me": False, "wa_id": "W"}
        dv = {"id": 1, "alias": "default", "transcriptions": 0, "show_source_in": 0, "show_source_out": 0, "ads_data": 1}
        post_inbound("wgb-1-x", tt, dv, mm)
        assert posts == ["OLDCONV", "NEWCONV"] and not q("select 1 from contacts where tenant_id=-99")
        posts.clear()
        post_inbound("wgb-1-x", tt, dv, mm)  # fresh (not cached) + 4xx: no loop, one POST
        assert posts == ["NEWCONV"]
    finally:
        g["ensure_contact"], g["ghl"] = real
        q("delete from contacts where tenant_id=-99")
    mb, ct = multipart({"conversationId": "C1"}, "fileAttachment", "a.png", "image/png", b"\x89PNG")
    bnd = ct.split("boundary=")[1]
    assert mb.startswith(f"--{bnd}\r\n".encode()) and mb.endswith(f"--{bnd}--\r\n".encode()) and b'filename="a.png"' in mb and b"\x89PNG\r\n" in mb
    assert limit_error({"device_limit": 0}, 0) == PENDING_MSG and limit_error({"device_limit": None}, 0) == PENDING_MSG
    assert limit_error({"device_limit": 2}, 1) is None and "límite" in limit_error({"device_limit": 2}, 2)
    assert create_device({"id": -1, "device_limit": 0}, "x", True) == (None, PENDING_MSG)  # never reaches Evolution
    assert contact_lock(1, "+1") is contact_lock(1, "+1") and contact_lock(1, "+1") is not contact_lock(2, "+1")
    # outbound retries: device momentarily not open / Evolution 5xx retried, 4xx final
    states, sends = iter(["close", "connecting", "open", "open"]), []
    snd = lambda dev, ph, m: sends.append(1) or ((503, {}) if len(sends) == 1 else (201, {"key": {"id": "K"}}))
    r = deliver({"instance": "wgb-1-x"}, "+1555", {}, "M", tries=6, pause=0, status=lambda d: next(states), send=snd)
    assert r[0] and r[1] == 201 and len(sends) == 2
    r = deliver({"instance": "wgb-1-x"}, "+1555", {}, "M", tries=3, pause=0, status=lambda d: "close", send=snd)
    assert r == (False, 0, {}, "Sin dispositivo de WhatsApp conectado")
    sends.clear()
    r = deliver({"instance": "wgb-1-x"}, "+1555", {}, "M", tries=3, pause=0, status=lambda d: "open", send=lambda *a: sends.append(1) or (400, {}))
    assert r[:2] == (False, 400) and len(sends) == 1
    now = 1_800_000_000
    assert not stale(now - 600, now) and not stale(now - 3600 * 6, now) and not stale(0, now)  # late deliveries survive
    assert stale(now - 86400 - 1, now)
    r = parse_evo(up({"remoteJid": "120363000@g.us", "participant": "15555550123@s.whatsapp.net", "fromMe": False, "id": "G1"},
                     {"conversation": "hola grupo"}, pushName="Ana"))
    assert r["text"] == "Ana (+15555550123): hola grupo" and r["body"] == "hola grupo" and r["author"] == "Ana" and r["author_phone"] == "+15555550123"
    groups.selfcheck()
    print("selfcheck OK")


if __name__ == "__main__":
    if sys.argv[1:] == ["selfcheck"]:
        SECRET = SECRET or "test"
        if not TOKEN_KEY:
            from cryptography.fernet import Fernet
            TOKEN_KEY = Fernet.generate_key().decode()
        selfcheck()
        sys.exit(0)
    assert SECRET and HOOK_TOKEN and ADMIN_PASS and EVO_KEY and TOKEN_KEY, \
        "missing SECRET_KEY / WEBHOOK_TOKEN / ADMIN_PASSWORD / EVOLUTION_API_KEY / TOKEN_KEY"
    encrypt_tokens_at_rest()
    threading.Thread(target=poller, daemon=True).start()
    threading.Thread(target=ensure_webhooks, daemon=True).start()
    threading.Thread(target=device_watchdog, daemon=True).start()
    threading.Thread(target=groups.backfill_launch_contacts, daemon=True).start()
    threading.Thread(target=groups.scheduler, daemon=True).start()
    log("listening :8000")
    ThreadingHTTPServer(("0.0.0.0", 8000), H).serve_forever()
