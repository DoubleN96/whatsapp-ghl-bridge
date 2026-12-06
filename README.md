# whatsapp-ghl-bridge

Connect regular WhatsApp numbers (linked by QR code or pairing code, no Meta Business API) to **GoHighLevel conversations**.
Messages people send you land in the GHL inbox; replies typed in GHL (by agents or workflows) go out through your WhatsApp.

[![Watch the 50-second demo](docs/media/thumb-horizontal-1920x1080.png)](docs/media/wa-connect-promo-horizontal-1920x1080.mp4)

Demo video: [horizontal 1920x1080](docs/media/wa-connect-promo-horizontal-1920x1080.mp4) ·
[vertical 1080x1920](docs/media/wa-connect-promo-vertical-1080x1920.mp4) (Reels / Shorts / TikTok).

Self-hosted, multi-tenant (one GHL sub-account = one tenant), Python standard library + `cryptography` + `faster-whisper`,
one SQLite file. WhatsApp runs on [Evolution API](https://github.com/EvolutionAPI/evolution-api) (Baileys).

> **Don't want to host it?** Hosted plan: **19,99 €/mes IVA incluido** → [wa-ghl.stratomai.com](https://wa-ghl.stratomai.com)

## Features

- **WhatsApp chats and WhatsApp groups** in GHL Conversations. Groups (opt-in per tenant) become one GHL contact each,
  every message signed with its author, and replies from GHL go back to the group. GHL refuses provider messages to a
  contact without a phone, so group contacts carry a fictional `+1555…` number (never a real line).
- **Groups from GHL workflows** (`groups.py`): a per-tenant Webhook-action URL (`/ghl/action/<tenant>/<key>/<send|create|add|remove|announce|launch>`)
  and **launch links** `/l/<tenant>/<slug>` that fill announcement-only groups in order and create the next one when full.
- **Join/leave alerts**: Evolution `GROUP_PARTICIPANTS_UPDATE` -> note on the group contact (`👋 Entró: …` / `🚪 Salió: …`,
  no workflows fired), launch counts updated at once, and a POST with `event` = `join`|`leave` + the person's phone to the
  tenant's group hook only (e.g. a GHL Inbound Webhook trigger; never the message trigger) so workflows can tag the person.
- **Groups panel**: known groups with members, joins/leaves in the last 7 days, launch link, member CSV export and the
  workflow action URL. Group metadata is fetched per known group only, lazily, cached 10 min (never `fetchAllGroups`,
  which made WhatsApp answer `rate-overlimit`).
- **Launch groups as CRM contacts from minute one** (tags `whatsapp-grupo` + `lanzamiento:<slug>`), backfilled at boot.
- **Team admins for launches**: a per-tenant list of team numbers is added and promoted to admin in each new launch group
  (and on demand for existing ones); numbers that can't be added (privacy, not on WhatsApp) are reported in the panel.
- **Panel users per sub-account**: `admin` and `operator` roles (operators view groups and schedule sends, no settings),
  login throttled per IP and per username.
- **Scheduled broadcasts**: text + optional image to all groups of a launch or one group at a Madrid date/time, stored in
  sqlite (survives restarts), sent with the anti-ban pacing and recorded in each group's GHL conversation.
- **Link by QR or pairing code** from a web panel (`/app`, light/dark, mobile-first), several numbers per sub-account.
- **GHL custom conversation provider**: WhatsApp gets its own channel in the composer, and/or an SMS-type provider you can
  set as the sub-account's default SMS provider so workflows and bulk SMS go out over WhatsApp.
- **Photos, videos, documents and stickers** (animated/lottie stickers unwrapped), re-hosted in GHL's own storage.
- **Voice notes**: converted to **mp3** (ffmpeg) so GHL plays them inline, **transcribed locally with Whisper**
  ([faster-whisper](https://github.com/SYSTRAN/faster-whisper), CPU, audio never leaves your server) and, with a
  Call-type provider (`GHL_CALL_PROVIDER_ID`), shown as a GHL **Voicemail** bubble with an audio player (also in the
  mobile app). The transcript follows as a normal inbound message, so `customer_reply` workflows still fire.
- **Calls as notes**: incoming WhatsApp calls are logged as a contact note (missed / rejected / answered). Calls are never rejected.
- **Reactions, edits and deletes as notes**, so they never trigger `customer_reply` workflows.
- **Contacts**: finds the existing contact by phone, optionally creates new ones (lead capture), tags them
  `[device] - <alias>` so you know which number they wrote to.
- **Messages typed on the phone** can be recorded in GHL too (outbound capture).
- **Click-to-WhatsApp ads**: ad title/link saved as a note + `[whatsapp] - ads` tag.
- **Anti-ban pacing**: per device, one message at a time, 4-8 s apart, max 90/hour (configurable). A GHL bulk campaign
  never bursts out of a QR-linked number.
- **Per-device options**: lead capture, main device, assigned user for new leads, ads data, voice-note transcriptions,
  outbound capture, `[alias]` prefix on incoming/outgoing messages.
- **Device watchdog**: optional Telegram alert when a linked number stays disconnected for more than 5 minutes.
- **Privacy**: GHL tokens encrypted at rest (Fernet), Evolution stores only messages (no chats/contacts/history),
  local attachment copies deleted after 30 days.

The panel UI is in Spanish (PRs for i18n welcome).

## Screenshots

Panel (demo data):

| Onboarding | Your numbers | Per-device options |
|---|---|---|
| ![Onboarding](docs/media/screens/01-onboarding-desktop-light.png) | ![Numbers](docs/media/screens/02-numbers-desktop-light.png) | ![Settings](docs/media/screens/03-settings-desktop-light.png) |
| **Link by QR** | **Link by pairing code** | **Connected** |
| ![QR](docs/media/screens/04-connect-qr-desktop-light.png) | ![Pairing code](docs/media/screens/05-connect-code-desktop-light.png) | ![Connected](docs/media/screens/06-connected-desktop-light.png) |

Dark mode and mobile:

| | | | |
|---|---|---|---|
| ![](docs/media/screens/02-numbers-desktop-dark.png) | ![](docs/media/screens/02-numbers-mobile-light.png) | ![](docs/media/screens/03-settings-mobile-dark.png) | ![](docs/media/screens/05-connect-code-mobile-dark.png) |

Inside GHL (blurred): a WhatsApp group as a contact, photos and voice notes with a player, and the **WhatsApp App**
channel in the composer next to Meta's official «WhatsApp»:

![GHL conversation](docs/media/screens/ghl-inbox-voice-notes.png)

All screenshots (desktop/mobile, light/dark) are in [`docs/media/screens`](docs/media/screens).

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
     provider of a sub-account; put its display name in `GHL_PROVIDER_NAME`), and optionally
   - a **Call** provider -> `GHL_CALL_PROVIDER_ID`: inbound voice notes show as a «Voicemail» bubble with an audio player.
     Without it they arrive as an SMS-type message with the mp3 attached. A provider added after a sub-account installed the
     app only becomes active there after re-authorizing the app in that sub-account.

   **Name your providers / their alias e.g. «WhatsApp App»** (or «WhatsApp App · voice note» for the Call one). Plain
   «WhatsApp» is Meta's official WhatsApp channel in GHL, and agents will mix up the two in the composer picker.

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
pip install cryptography faster-whisper && python app.py selfcheck   # also runs during docker build
```

## Tip: linking WhatsApp Business accounts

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
- Voice-note transcription runs Whisper on the bridge's CPU (`WHISPER_MODEL`, default `small`, int8, one note at a time);
  the model is downloaded on first use into the data volume. Give the bridge at least 1.5 GB of RAM (set in `docker-compose.yml`).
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

Built by Stratoma AI.
