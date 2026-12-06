# whatsapp-ghl-bridge

Connect regular WhatsApp numbers (linked by QR code or pairing code, no Meta Business API) to **GoHighLevel conversations**.
Messages people send you land in the GHL inbox; replies typed in GHL (by agents or workflows) go out through your WhatsApp.

Self-hosted, multi-tenant (one GHL sub-account = one tenant), Python standard library + `cryptography`, one SQLite file.
WhatsApp runs on [Evolution API](https://github.com/EvolutionAPI/evolution-api) (Baileys).

## Features

- **Link by QR or pairing code** from a small web panel (`/app`), several numbers per sub-account.
- **GHL custom conversation provider**: WhatsApp gets its own channel in the composer, and/or an SMS-type provider you can
  set as the sub-account's default SMS provider so workflows and bulk SMS go out over WhatsApp.
- **Contacts**: finds the existing contact by phone, optionally creates new ones (lead capture), tags them
  `[device] - <alias>` so you know which number they wrote to, optional assigned user per device.
- **Groups as contacts** (opt-in per tenant): one GHL contact per WhatsApp group, messages signed with the author,
  replies from GHL go back to the group.
- **Media**: images, video, documents, stickers. Voice notes are converted to **mp3** so GHL plays them inline;
  optional transcription with Gemini.
- **Calls as notes**: incoming WhatsApp calls are logged as a contact note (missed / rejected / answered). Calls are never rejected.
- **Edits, deletes and reactions as notes**, so they never trigger `customer_reply` workflows.
- **Messages typed on the phone** can be recorded in GHL too (outbound capture).
- **Click-to-WhatsApp ads**: ad title/link saved as a note + `[whatsapp] - ads` tag.
- **Anti-ban pacing**: per device, one message at a time, 4-8 s apart, max 90/hour (configurable). A GHL bulk campaign
  never bursts out of a QR-linked number.
- **Per-device options**: lead capture, main device, assigned user, ads data, transcriptions, outbound capture,
  `[alias]` prefix on incoming/outgoing messages.
- **Device watchdog**: optional Telegram alert when a linked number stays disconnected for more than 5 minutes.
- **Privacy**: GHL tokens encrypted at rest (Fernet), Evolution stores only messages (no chats/contacts/history),
  local attachment copies deleted after 30 days.

The panel UI is in Spanish (PRs for i18n welcome).

## Architecture

```mermaid
flowchart LR
    Phone["WhatsApp app<br/>(your phone)"] <-- "linked device<br/>(QR / pairing code)" --> Evo["Evolution API<br/>(Baileys)"]
    Evo --- PG[("Postgres")]
    Evo --- RD[("Redis<br/>signal keys")]
    Evo -- "webhook /evo/&lt;token&gt;<br/>messages, calls, acks" --> Bridge["whatsapp-ghl-bridge<br/>(app.py, SQLite)"]
    Bridge -- "sendText / sendMedia" --> Evo
    Bridge -- "inbound messages, contacts,<br/>notes, status updates" --> GHL["GoHighLevel API"]
    GHL -- "provider webhook /ghl/outbound<br/>(Ed25519 signed)" --> Bridge
    GHL -- "OAuth install /oauth/callback" --> Bridge
    User["Sub-account user"] -- "/app panel" --> Bridge
```

- **Inbound**: Evolution webhook -> find/create GHL contact -> `POST /conversations/messages/inbound`.
- **Outbound**: GHL calls the conversation provider's delivery URL (`/ghl/outbound`), the bridge sends through the
  contact's WhatsApp device (paced) and reports `delivered` / `read` / `failed` back to GHL.
  Tenants installed with a Private Integration Token instead of the Marketplace app are served by polling.

## Setup

### 1. Create the GHL Marketplace app

1. In [marketplace.gohighlevel.com](https://marketplace.gohighlevel.com) create an app (distribution: Sub-account).
2. **Scopes**: `contacts.readonly`, `contacts.write`, `conversations.readonly`, `conversations.write`,
   `conversations/message.readonly`, `conversations/message.write` (optional: `users.readonly` for the "assigned user" picker).
3. **Redirect URL**: `https://<your-domain>/oauth/callback`.
4. **Client keys**: copy the client id and secret into `GHL_CLIENT_ID` / `GHL_CLIENT_SECRET`.
5. **Conversation providers** (app settings -> Conversation Providers), delivery URL `https://<your-domain>/ghl/outbound`:
   - a **Custom** provider -> its id goes in `GHL_PROVIDER_ID` (own WhatsApp channel in the composer), and/or
   - an **SMS** provider with "custom conversation provider" checked -> `GHL_SMS_PROVIDER_ID` (can be made the default SMS
     provider of a sub-account; put its display name in `GHL_PROVIDER_NAME`).

### 2. Configure and run

```bash
git clone https://github.com/DoubleN96/whatsapp-ghl-bridge && cd whatsapp-ghl-bridge
cp .env.example .env        # fill in every value (generators are in the comments)
docker compose up -d --build
```

Put the bridge (port `8000`) behind your reverse proxy with TLS on `PUBLIC_URL`. Evolution, Postgres and Redis are not exposed.

### 3. Install and link

1. Open your app's install link and pick a sub-account. The bridge creates the tenant and shows the panel login **once**.
2. As admin (`ADMIN_USER` / `ADMIN_PASSWORD`) open `/app` and set the tenant's device limit
   (or set `NEW_TENANT_DEVICE_LIMIT` so installs are active right away).
3. The sub-account user opens `/app`, adds a device and scans the QR (WhatsApp -> Linked devices) or types the pairing code.
4. Optional: WhatsApp groups -> `docker compose exec bridge python -c "import app;app.q('update tenants set groups=1 where id=1')"`.

No Marketplace app? As admin open `/login?classic` and create a tenant with the sub-account's Location ID and a
Private Integration Token (`pit-...`).

### Self-tests

```bash
pip install cryptography && python app.py selfcheck   # also runs during docker build
```

## Known issue: WhatsApp Business accounts

Linking a **WhatsApp Business** number could fail (the QR scan or pairing code is accepted on the phone, then the link
drops), while personal WhatsApp numbers linked fine. Presenting the companion device as a desktop client fixed it for us:

```env
CONFIG_SESSION_PHONE_CLIENT=Mac OS
CONFIG_SESSION_PHONE_NAME=Desktop
```

These are Evolution API settings (already the defaults in `docker-compose.yml`). Background:
[WhiskeySockets/Baileys#2935](https://github.com/WhiskeySockets/Baileys/issues/2935).

## Operational notes

- Each linked number is one Baileys socket (~50 MB) in the Evolution container; raise its `mem_limit` before ~15 numbers.
- Back up the `bridge-data`, `evo-pg`, `evo-redis` and `evo-instances` volumes. Redis holds the WhatsApp signal keys:
  losing it means re-linking every number. Keep `TOKEN_KEY` outside the backups.
- Never call Evolution's `/instance/logout` or `/instance/delete` on a number you want to keep: both unlink the device.
- The bridge only touches Evolution instances it created (named `wgb-*`), so it can share an Evolution server.
- Outbound queue is in memory: messages waiting for pacing are lost on restart (they stay `pending` in GHL).

## Disclaimer

This project uses an unofficial WhatsApp client (Baileys). It is not affiliated with WhatsApp, Meta or HighLevel.
Using unofficial clients may violate WhatsApp's terms and numbers can be banned; send only to people who expect your messages.

## License

[MIT](LICENSE)

---

Built by [Stratoma AI](https://stratomai.com).
