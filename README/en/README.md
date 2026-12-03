# max2tg

A bridge between [MAX](https://max.ru) messenger and [Telegram](https://telegram.org). Connects to MAX via WebSocket on behalf of your account and forwards messages to specified Telegram chats or topics in real time.

## Features

- **Message forwarding** — text, photos, audio, voice messages, videos, and files. Each message is displayed with the original sender's name.
- **Native media in both directions** — MAX voice messages are sent to Telegram as transcribable voice messages; Telegram photos, videos, and voice messages are uploaded to MAX as native attachments. Documents, regular audio, and GIFs are sent as files.
- **Telegram albums** — a media group is forwarded as one MAX message with its shared caption.

> If MAX rejects a native photo or video upload, the bridge automatically retries it as a regular file and logs the reason.
- **Two-way edit sync** — text and captions are updated between MAX and Telegram; media remains attached when a caption changes.
- **Deletion handling** — deleted MAX messages are either removed from Telegram or marked with a `[Deleted ...]` label (configurable). A linked MAX message can be deleted manually from Telegram with `/maxdelete`.
- **System events** — joining a chat, adding and removing members, chat creation.
- **History sync** — on startup and after reconnection, missed messages are fetched and forwarded.
- **Routing** — each MAX chat can be directed to a separate Telegram chat or topic.
- **Auto-reconnect** — on connection loss, the bot reconnects with exponential backoff.
- **Debug notifications** — optionally sends personal Telegram messages on disconnect and reconnect.
- **Logging** — each run writes a separate log file.
- **Streaming media transfer** — media is streamed in both directions without temporary files. MAX → Telegram saving can optionally be enabled in the settings.
- **Download cleanup** — downloaded media can be deleted automatically by age or by a folder size limit.
- **Docker** — a ready-made image and `docker-compose.yml` for quick deployment.

## Requirements

- A MAX account
- A Telegram bot token (get one from [@BotFather](https://t.me/BotFather))
- Go 1.21+ (only needed when building from source; not required for pre-built binaries)
- Very low resource usage: typically under 48 MB RAM and under 3% of a single CPU core

## Installation

### Option 1: Download a pre-built binary (recommended)

Go to the [releases page](https://github.com/cryzfix/max2tg/releases/latest) and download the binary for your OS:

- `max2tg-linux-amd64` — Linux (x86-64)
- `max2tg-linux-arm64` — Linux (ARM64)
- `max2tg-windows-amd64.exe` — Windows

### Option 2: Build from source

```bash
git clone https://github.com/cryzfix/max2tg
cd max2tg
go build -o max2tg .
```

On Windows via PowerShell:

```powershell
.\build.ps1
```

## Getting MAX credentials

You need two values: a **token** and a **device ID**. Both are stored in your browser's local storage after logging in.

1. Open [web.max.ru](https://web.max.ru) and sign in to your account.
2. Press `F12` (or `Ctrl+Shift+I`) to open DevTools.
3. Go to the **Application** tab (Chrome/Edge) or **Storage** tab (Firefox).
4. Open **Local Storage** → `https://web.max.ru`.
5. Find the key `__oneme_auth` — inside it, find the `token` field. This is your `MAX_TOKEN`.
6. Find the key `__oneme_device_id`. This is your `MAX_DEVICE_ID`.

> **Important:** the token is tied to your browser session. If you log out of MAX in the browser, the token becomes invalid and you will need to get a new one.

## Setup

### Step 1: First run

On first run, the program creates the configuration files and exits.

**Linux:**

```bash
chmod +x max2tg-linux-amd64
./max2tg-linux-amd64
```

**Windows:** run from the command line rather than double-clicking — otherwise the window closes immediately and you won't see any output:

```cmd
cd C:\path\to\max2tg
max2tg-windows-amd64.exe
```

After the first run you will see:

```
Created default config at data/config.yml
Created .env file at data/.env, please fill in your credentials
```

### Step 2: Fill in `data/.env`

Open `data/.env` in any text editor and fill in the values:

```env
MAX_TOKEN=your_token_from_local_storage
MAX_DEVICE_ID=your_device_id_from_local_storage
TG_TOKEN=your_telegram_bot_token
TG_DEBUG_USER_ID=your_telegram_user_id
```

`TG_DEBUG_USER_ID` is optional for debug notifications. If set, the bot will send you personal messages on disconnect, reconnect, when MAX rejects an expired or invalid session token (`login.token`), and if MAX is unavailable at startup. Startup-failure notifications are sent once per outage; after MAX becomes available again, the bot sends a recovery notification. The token notification is also sent once per failure episode and resumes after a successful MAX authorization. Open a private chat with the bot and send `/start` first, otherwise Telegram rejects personal messages. This user is also the only one allowed to run `/maxdelete`. You can find your ID via [@userinfobot](https://t.me/userinfobot).

When MAX rejects a session, the bot rereads `MAX_TOKEN` and `MAX_DEVICE_ID` from the `.env` file before each authorization retry. Update the file to restore the session without restarting. If `TG_DEBUG_USER_ID` is set, the bot sends a recovery notification.

### Native Telegram voice messages

Telegram `Voice` is forwarded as a native MAX voice note through the configured web token: the bridge opens a binary web session, requests an `uploadAudio` slot, uploads the OGG, and sends an `AUDIO` attachment with duration and waveform.

Install `ffmpeg` and `ffprobe` for an accurate waveform and duration. If MAX temporarily rejects the native upload, the original OGG is automatically sent as a file.

### Manually deleting a MAX message

The Telegram Bot API doesn't send regular message-deletion events to bots, so reverse deletion is manual. Reply to a previously forwarded message with:

```text
/maxdelete
```

The bridge deletes only the linked MAX message. The command is available only to the user whose ID is set in `TG_DEBUG_USER_ID`; without a reply or for a message without a stored link, it does nothing. The Telegram message itself is not deleted.

### Step 3: Create a Telegram bot

1. Open [@BotFather](https://t.me/BotFather) in Telegram.
2. Send `/newbot` and follow the instructions.
3. Copy the token into the `TG_TOKEN` field in your `.env` file.
4. Add the bot to the target Telegram group or channel.
5. Grant the bot administrator rights.

### Step 4: Configure routes in `data/config.yml`

The `chats` section maps each MAX chat to a Telegram destination. At least one route is required.

```yaml
chats:
  # Route MAX chat 123456789 to a Telegram group/channel (no topic)
  - max_chat_id: 123456789
    telegram_chat_id: -1001234567890
    telegram_topic_id: 0

  # Route MAX chat 987654321 to topic #5 of a group
  - max_chat_id: 987654321
    telegram_chat_id: -1009876543210
    telegram_topic_id: 5
```

**How to find `max_chat_id`:** open the chat on [web.max.ru](https://web.max.ru) — the ID will be in the URL.

**How to find `telegram_chat_id`:** add [@getidsbot](https://t.me/getidsbot) to the group, or use a third-party Telegram client. Group and channel IDs are negative numbers like `-1001234567890`.

### Step 5: Run

**Linux:**

```bash
./max2tg-linux-amd64
```

**Windows:**

```cmd
cd C:\path\to\max2tg
max2tg-windows-amd64.exe
```

On a successful start you will see:

```
[16.04.2026 12:00:00] Starting max2tg 1.2.0...
[16.04.2026 12:00:00] Application is up to date (1.2.0)
[16.04.2026 12:00:01] Connected to WebSocket
[16.04.2026 12:00:01] Connected as Ivan (ID: 12345678)
```

Press `Ctrl+C` in the terminal to stop.

## Deploying on a VPS / server

Running max2tg on a Linux server keeps it online 24/7. Below is a minimal `systemd` setup.

### 1. Upload the binary to the server

```bash
scp max2tg-linux-amd64 user@your-server:/opt/max2tg/max2tg-linux-amd64
ssh user@your-server
chmod +x /opt/max2tg/max2tg-linux-amd64
```

### 2. Run once to generate the configuration files

```bash
cd /opt/max2tg
./max2tg-linux-amd64
```

Then fill in `/opt/max2tg/data/.env` and `/opt/max2tg/data/config.yml` as described above.

### 3. Create a systemd service

Create the file `/etc/systemd/system/max2tg.service`:

```ini
[Unit]
Description=max2tg
Wants=network-online.target
After=network-online.target
# Keep retrying during a prolonged DNS/network outage.
StartLimitIntervalSec=0

[Service]
Type=simple
User=your_linux_username
WorkingDirectory=/opt/max2tg
ExecStart=/opt/max2tg/max2tg-linux-amd64
# Defense in depth: also restart after an unexpected exit with status 0.
Restart=always
RestartSec=15

[Install]
WantedBy=multi-user.target
```

### 4. Enable and start the service

```bash
sudo systemctl daemon-reload
sudo systemctl enable max2tg
sudo systemctl start max2tg
```

### Commands

```bash
# Check status
sudo systemctl status max2tg

# Stream logs in real time
sudo journalctl -u max2tg -f

# Restart after a config change
sudo systemctl restart max2tg

# Stop
sudo systemctl stop max2tg
```

Log files are also written to `data/logs/` — each run gets its own file.

## Running on Windows as a service

To keep the bot running after closing the terminal, register it as a Windows service via [NSSM](https://nssm.cc):

```cmd
nssm install max2tg C:\path\to\max2tg\max2tg-windows-amd64.exe
nssm start max2tg
```

## Configuration

All settings are stored in `data/config.yml`. Tokens (`MAX_TOKEN`, `MAX_DEVICE_ID`, `TG_TOKEN`, `TG_DEBUG_USER_ID`) go in `data/.env`.

```yaml
# Paths to data
env_path: "data/.env"
db_path: "data/database.db"
log_path: "data/logs"
download_path: "data/downloads"

# If false — media is streamed to Telegram and is not saved to disk
# If true — media from MAX is additionally saved to disk in download_path
save_media: false

# Automatic cleanup of the download folder (0 — disabled)
# Files older than this are deleted (e.g. 24h — one day, 168h — one week)
download_max_age: 0s
# Maximum size of the download folder in MB — when exceeded, the oldest files are deleted first
download_max_size_mb: 0
# How often to check the download folder
download_cleanup_interval: 1h0m0s

# Timezone for timestamps in logs and messages (IANA format)
# Examples: Europe/Moscow, America/New_York, Europe/Berlin, UTC
timezone: "Europe/Moscow"

# How many recent messages to check during history sync
sync_history_depth: 30

# If true — deleted messages are marked [Deleted ...] instead of being removed
save_deleted: true

# If true — messages exceeding Telegram limits are truncated instead of skipped
# Caption limit: 1024 chars, message limit: 4096 chars
truncate_long_messages: true

# Telegram Bot API address; change only for a self-hosted Bot API server
telegram_api_url: "https://api.telegram.org"

# Maximum media sizes sent to Telegram. Media over the file limit is skipped with a size note.
# Public Bot API limits: 50 MB for files and 10 MB for photos; larger photos are sent as files.
telegram_file_size_limit_mb: 50
telegram_photo_size_limit_mb: 10

# Retry settings for Telegram API requests
max_retries: 5
base_retry_delay: 1s

# Retry settings for downloading media from MAX
media_download_max_retries: 5
media_download_retry_delay: 1s

# How long to wait for a WebSocket ping response before reconnecting
ping_timeout: 1m30s

# MAX authorization retry interval
auth_retry_interval: 5m

# MAX read marks after confirmed Telegram delivery
read_messages: false
read_messages_delay: 2s

# Extra MAX web-client requests
client_emulation: false
```

### Saving media to disk

By default (`save_media: false`) media from MAX is streamed directly to Telegram without being saved to disk. Telegram → MAX media is always streamed directly and never creates temporary files. The download folder stays empty and RAM usage does not grow with the full media size.

If you want to keep copies of all media, enable saving:

```yaml
save_media: true
```

All downloaded media will then be stored in `download_path` (`images/`, `videos/`, `files/`, `audio/`).

### Telegram Bot API and media limits

The default public Bot API accepts files up to 50 MB and photos up to 10 MB. A larger photo that fits the file limit is sent as a document; media above the file limit is not downloaded and the forwarded message contains its size instead. For a self-hosted Bot API server, set `telegram_api_url` and increase the limits to match that server.

### Download cleanup

With `save_media: true`, saved media is not deleted by default. To keep it from piling up on disk, you can enable automatic cleanup — by file age, by total folder size, or both at once.

```yaml
# Delete files older than a week
download_max_age: 168h

# Keep the download folder under 1 GB
download_max_size_mb: 1024

# Check the folder once an hour
download_cleanup_interval: 1h
```

Files downloaded less than 10 minutes ago are never deleted, so media that is being sent to Telegram right now is not removed.

### Read marks

With `read_messages` enabled, the bridge sends a MAX read mark after Telegram returns message IDs for every part it sends. If an attachment cannot be downloaded, exceeds the size limit, or Telegram fails to confirm one of the parts, the bridge skips the read mark for that message. The bridge skips marks for your own MAX messages.

### MAX web client emulation

With `client_emulation` enabled, the bridge requests chat lists, folders, banners, stickers, reactions, stories, and contact presence after login and reconnection. During history sync it switches the subscription to the current chat. The option is off by default and is independent of `read_messages`.

### Message format

The look of every message the bot sends to Telegram is configured in the `message_format` section. Templates use the [Go text/template](https://pkg.go.dev/text/template) syntax and the result is sent to Telegram with HTML markup, so you can use `<b>`, `<i>`, `<u>`, `<s>`, `<code>`, `<blockquote>` and `<a href="...">` links. The defaults reproduce the format of previous versions. If a field is missing or empty, its default value is used.

```yaml
message_format:
  # Date and time format (Go layout: 02 — day, 01 — month, 2006 — year, 15 — hours, 04 — minutes, 05 — seconds)
  time_format: "02.01.2006 15:04:05"

  # Separators of user lists in system events ("Ivan, Peter and Anna")
  list_separator: ', '
  list_last_separator: ' и '

  # Regular message
  message: |-
    👤 • {{.Sender}}
    🕐 • {{.Time}}{{if .Edited}}
    ✏️ • [Редактировано {{.EditTime}}]{{end}}{{range .Notes}}
    • {{.}}{{end}}{{if .Forwarded}}
    • [Пересланное сообщение от {{.ForwardedFrom}}]{{end}}{{if .Deleted}}
    🗑️ • [Удалено {{.DeleteTime}}]{{end}}

    {{.Text}}

  # System event
  event: |-
    🕐 • {{.Time}}

    {{.Text}}

  # Texts of system events
  events:
    join: '{{.User}} присоединился(-ась) к чату'
    add: '{{.Actor}} добавил(-а) {{.Users}} в чат'
    remove: '{{.Actor}} удалил(-а) {{.Users}} из чата'
    leave: '{{.Actor}} покинул(-а) чат'
    create: '{{.Actor}} создал(-а) новый чат'

  # Note about a file that exceeds the Telegram size limit
  file_too_large: '[Файл слишком много весит ({{.Size}})]'

  # Title of automatically created topics
  topic_title: '{{.Title}}'

  # Debug messages (sent without markup)
  debug:
    disconnected: 'Disconnected: {{.Reason}}'
    reconnected: 'Reconnected!'
    session_expired: 'MAX authorization failed{{if .Error}} ({{.Error}}){{end}}. Update MAX_TOKEN in the .env file to restore the session automatically.'
    session_restored: 'MAX session restored!'
```

**Variables of the `message` template:**

| Variable | Description |
|---|---|
| `{{.Sender}}` | sender's name |
| `{{.SenderID}}` | sender's ID in MAX |
| `{{.ChatTitle}}` | MAX chat title (for private chats — the other person's name) |
| `{{.ChatID}}` | chat ID in MAX |
| `{{.MessageID}}` | message ID in MAX |
| `{{.Time}}` | sending time in the `time_format` format |
| `{{.Timestamp}}` | sending time as Unix time (seconds) |
| `{{.Edited}}` / `{{.EditTime}}` | whether the message was edited and when |
| `{{.Deleted}}` / `{{.DeleteTime}}` | whether the message was deleted and when (with `save_deleted: true`) |
| `{{.Forwarded}}` / `{{.ForwardedFrom}}` | whether the message is forwarded and from whom |
| `{{.Text}}` | message text (for forwarded messages — the text of the forwarded message) |
| `{{.MessageText}}` | the message's own text |
| `{{.ForwardedText}}` | text of the forwarded message |
| `{{.Reply}}` | whether the message is a reply |
| `{{.Attachments}}` | number of attachments |
| `{{.Notes}}` | list of notes (e.g. about files that are too large) |

The `event` template has `{{.Time}}`, `{{.Timestamp}}`, `{{.ChatTitle}}`, `{{.ChatID}}` and `{{.Text}}` — the event text from the `events` section. The `events` templates have `{{.Actor}}` (who performed the action), `{{.User}}` (the first participant), `{{.Users}}` (all participants joined with the separators) and `{{.Count}}` (number of participants). `file_too_large` has `{{.Size}}` and `{{.Bytes}}`, `topic_title` has `{{.Title}}` and `{{.ChatID}}`, `debug.disconnected` has `{{.Reason}}`, `debug.session_expired` has `{{.Error}}`.

Besides the standard text/template features (`if`, `else`, `range`, `eq`, `printf` and so on), the functions `upper`, `lower`, `trim`, `replace "old" "new" .Text`, `join ", " .Notes` and `formatTime "15:04" .Timestamp` are available.

Example of a compact format with the chat title and time without date:

```yaml
message_format:
  message: |-
    <b>{{.Sender}}</b> in "{{.ChatTitle}}" · {{formatTime "15:04" .Timestamp}}{{if .Edited}} · edited{{end}}{{if .Deleted}} · <s>deleted</s>{{end}}{{if .Forwarded}}
    <i>Forwarded from {{.ForwardedFrom}}</i>{{end}}{{range .Notes}}
    {{.}}{{end}}

    {{.Text}}
```

If a template contains a syntax error, the bot reports it at startup and does not start.

### MAX and browser versions

On startup, `user_agent.auto_update` checks the MAX web version and refreshes the Yandex Browser and Chromium versions in a Yandex Browser user agent. The Chromium major version is estimated from the Chrome stable channel. The check uses the configured MAX proxy. If a lookup fails, the affected values stay as configured. Updates apply in memory for the current run.

```yaml
user_agent:
  auto_update: true
```

Set `auto_update: false` to skip the checks. If you have configured `sec_ch_ua`, the browser update refreshes its version values for the WebSocket handshake.

### Proxy configuration

Only **SOCKS5** proxies are supported. The `username` and `password` fields are optional — only fill them in if your proxy requires authentication. Each block covers one connection: set `max: true` for MAX or `telegram: true` for Telegram.

```yaml
proxy:
  # Proxy for MAX
  - max: false
    host: "proxy.example.com"
    port: 1080
    username: "proxyuser"   # optional
    password: "proxypass"   # optional

  # Proxy for Telegram
  - telegram: false
    host: "proxy.example.com"
    port: 1080
    username: "proxyuser"   # optional
    password: "proxypass"   # optional
```

To enable a proxy, change `false` to `true` in the relevant block.

The `user_agent`, `video_headers`, and `audio_headers` sections are pre-filled with working defaults and generally do not need to be changed.

## Project structure

```
├── src/
│   ├── client.go          — MAX client
│   ├── config.go          — config loading and validation
│   ├── connection.go      — WebSocket connection and reconnection
│   ├── database.go        — SQLite: message ID mapping storage
│   ├── enums.go           — constants and types
│   ├── errors.go          — error types
│   ├── logger.go          — logging
│   ├── models.go          — data structures
│   ├── parser.go          — WebSocket API response parsing
│   ├── proxy.go           — proxy support
│   ├── request_builder.go — WebSocket request builder
│   ├── safemap.go         — thread-safe maps
│   ├── sender.go          — Telegram API requests
│   ├── tzdata.go          — embedded timezone data
│   ├── utils.go           — media file downloading
│   └── version.go         — version checking
└── main.go                — entry point, event handlers
```
