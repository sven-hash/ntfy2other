# ntfy2other

Forward live [ntfy](https://docs.ntfy.sh/subscribe/api/) notifications to Telegram channels, groups and individual forum topics. Runs as one process with outbound HTTPS connections. No public web server required.

## Fast start

Forward one ntfy topic to a public Telegram channel with Docker Compose. For a private channel, group or forum topic, [find the destination ID](#find-destinations) and use it in place of the channel username.

**1. Prepare the project** with Docker running.

```sh
git clone https://github.com/sven-hash/ntfy2other.git
cd ntfy2other
mkdir -p data
cp -n .env.example .env
cp -n config/config.example.json config/config.json
```

On Linux, the container runs as UID 1000 and needs write access to `data/`. If your user has a different UID, run `sudo chown 1000:1000 data`.

**2. Connect Telegram.** Create a bot with [@BotFather](https://t.me/BotFather) and add it as a channel administrator with **Post Messages** enabled. Paste the bot token into `TELEGRAM_BOT_TOKEN` in `.env`.

**3. Set the route.** Replace the contents of `config/config.json` with the following example. Change `your-ntfy-topic` to your topic on ntfy.sh and `@your_channel` to your channel username.

```json
{
  "routes": {
    "your-ntfy-topic": [{ "chat_id": "@your_channel" }]
  }
}
```

**4. Start the relay and verify delivery.**

```sh
docker compose up -d --build
docker compose logs -f ntfy2other
```

Wait for `connected to ntfy`, then press Ctrl-C to leave the logs. The relay keeps running. If you control the topic, replace the topic name below and send a test. Otherwise, wait for the next notification.

```sh
curl -fsS -d "Relay test" https://ntfy.sh/your-ntfy-topic
```

Check that the message appears in your Telegram channel. You can now [edit routes while the relay runs](#live-configuration).

## Docker Compose

**Upgrading an existing installation** — create `./data` before running `docker compose up -d --build`. On Linux, if the directory belongs to a different user, run `sudo chown 1000:1000 ./data` and `sudo chmod 700 ./data` for this dedicated directory. Keep your existing configuration and tokens. The first run starts at the current time because earlier releases kept no durable cursor.

Set `NTFY_TOKEN` only for protected topics. Compose requires the project `.env` file. Set values there directly. Exported shell variables do not override literal values in this file. Compose passes the entire project `.env` file to the relay, so keep unrelated secrets elsewhere.

To find IDs, send a command in the target topic or post in the channel, then run

```sh
docker compose run --rm --build ntfy2other -discover
```

Edit `config/config.json` using [the route examples](#configure-routes). Compose runs the relay as UID 1000 and GID 1000. Give that user read and execute access to the directory and read access to the file. Validate and start the relay with

```sh
docker compose run --rm --build ntfy2other -check
docker compose up -d --build
docker compose logs -f
```

Press Ctrl-C to leave the logs. The relay keeps running and restarts automatically unless stopped. After updating the application, run `docker compose up -d --build` once. To stop and remove the container, run `docker compose down`.

### Live configuration

Save edits to `config/config.json`. The relay watches the parent directory for file changes, including saves that replace the file. It logs `configuration applied` when routes change. No Docker command is needed. Running `docker compose up -d` again is fine. Destination changes apply to the next notification. Changing a server or topic list reconnects the affected subscription. Already queued messages keep the original destinations and bot aliases, even if a route is removed.

[fsnotify](https://github.com/fsnotify/fsnotify) uses inotify on Linux (including Linux containers) and kqueue on native macOS. A once-per-minute check catches missed notifications on shared filesystems such as Docker Desktop bind mounts.

If validation fails, the relay logs the error and keeps the previous routes. If there are no valid routes yet, it waits for a valid file. The relay checks syntax, route structure and referenced environment variables before applying edits. Telegram permissions and ntfy access are checked by the services at runtime.

Compose mounts `./config` read-only at `/settings` and `./data` read-write at `/data`. Changes to environment variables, including tokens, require `docker compose up -d` so Compose can recreate the container.

## Logging

Set `LOG_LEVEL=info` in `.env` for Compose, or export `LOG_LEVEL` in your shell for standalone use. The default is `info`. After changing the value, run `docker compose up -d` or restart the standalone process. Follow the logs with `docker compose logs -f ntfy2other`.

Each level includes all rows above it.

| Level | Events |
| --- | --- |
| `error` | Invalid configuration, startup errors and failed deliveries |
| `warn` | Reconnects, Telegram retries, watcher issues and malformed events |
| `info` | Configuration changes, connections and successful deliveries |
| `debug` | Destination count, message parts and whether a thread is targeted |

Job numbers identify individual queued parts. A success is logged once all parts reach that destination. Delivery logs omit tokens, topic names, chat and thread IDs, and notification contents. The separate `-discover` command still prints IDs. Invalid log levels cause a startup error.

## Standalone setup

Build on Linux or macOS with Go 1.22 or newer, CGO enabled and a C compiler. SQLite is bundled in the Go driver. Go fetches the dependencies listed in `go.mod` during the first build.

```sh
go build -o ntfy2other .
cp -n config/config.example.json config/config.json
```

Create a bot with [@BotFather](https://t.me/BotFather) using `/newbot`. Give the bot permission to post as an administrator in channels and permission to send messages in groups. For a forum topic, add it to the parent supergroup.

Set the token in the shell where you will run the relay. For zsh on macOS, enter it at the hidden prompt.

```zsh
read -rs 'TELEGRAM_BOT_TOKEN?Bot token: ' && echo
export TELEGRAM_BOT_TOKEN
```

For protected ntfy topics, set `NTFY_TOKEN` the same way with an ntfy access token that can read the topics. Keep both tokens private. Anyone can publish to an unprotected public topic, so use access controls for trusted alerts.

## Find destinations

Use `@channel_username` for a public channel. For numeric IDs, post in the channel or send `/id@YourBotUsername` in the desired group or forum topic, then run

```sh
./ntfy2other -discover
```

The command prints JSON destinations from pending [Telegram updates](https://core.telegram.org/bots/api#getupdates). It does not reply in chat. Use a dedicated bot if another app consumes updates or has a webhook registered. Discovery only sees pending messages, up to the first 100. Forwarding works independently of discovery.

## Configure routes

Edit `config/config.json`. Replace the example names and IDs. Remove any unused destinations. Keep chat IDs quoted and thread IDs numeric.

```json
{
  "server": "https://ntfy.sh",
  "routes": {
    "my-alerts": [
      { "chat_id": "@your_channel" },
      { "chat_id": "-1001234567890" }
    ],
    "my-builds": [
      { "chat_id": "-1009876543210", "message_thread_id": 42 }
    ]
  }
}
```

Each key is an ntfy topic. Every entry in its list receives a copy. Set [message_thread_id](https://core.telegram.org/bots/api#sendmessage) to target a forum topic within the specified group. Omit it for ordinary groups, the default thread or channel posts. A channel's linked discussion group has its own chat ID.

### Multiple servers and bots

Keep the single-server format above or use a `servers` array. Each HTTPS server gets its own stream, retry timer and persistent per-topic cursors. The same topic name on two servers can have different routes.

```json
{
  "servers": [
    {
      "server": "https://ntfy.sh",
      "routes": {
        "alerts": [
          { "chat_id": "@your_channel" },
          { "chat_id": "-1001234567890", "bot": "OPS" }
        ]
      }
    },
    {
      "server": "https://ntfy.example.org",
      "token": "OFFICE",
      "routes": {
        "alerts": [
          { "chat_id": "-1009876543210", "message_thread_id": 42, "bot": "OPS" }
        ]
      }
    }
  ]
}
```

Set the following in `.env` for Compose or export them for standalone use. Replace the placeholders with real credentials.

```dotenv
TELEGRAM_BOT_TOKEN=default-bot-token
TELEGRAM_BOT_TOKEN_OPS=operations-bot-token
NTFY_TOKEN_OFFICE=office-ntfy-token
```

- A destination without `bot` uses `TELEGRAM_BOT_TOKEN`. You can omit the default token if every destination names a bot. Named bots also work with a single server.
- Use uppercase aliases starting with a letter, followed by letters, digits or underscores. Keep tokens out of JSON. To discover IDs with the second bot, run `docker compose run --rm ntfy2other -discover -bot OPS`.
- In the array, omitting `token` selects anonymous access. The original single-server format still uses `NTFY_TOKEN` by default. When migrating a protected server to the array, give it a named token.
- After changing credentials run `docker compose up -d`. Changes to routes using existing credentials reload automatically.

### Docker healthcheck

Run `docker compose ps` to see health. Every 30 seconds Compose runs `/ntfy2other -healthcheck` against a loopback-only endpoint inside the container. The probe checks a database write, a heartbeat from every delivery worker within the last minute, a valid configuration and recent open, keepalive or message events on all streams. A disconnected stream, two minutes without events or an invalid edit fails the probe. The last valid routes continue running after a bad edit.

After a 30-second startup grace period, three consecutive failures mark the container unhealthy. The check does not post to Telegram or verify posting permissions. The relay reconnects independently. The health status alone does not trigger a container restart.

## Run and verify

```sh
./ntfy2other -check
./ntfy2other
```

The offline check validates the file and named credentials. You can check the single-server example without setting a default bot token. After the connection log appears, publish a test from another terminal using your own configured topic.

```sh
curl -fsS -H 'Title: Relay test' -d 'Hello from ntfy' https://ntfy.sh/REPLACE_WITH_YOUR_TOPIC
```

For a protected topic include a bearer token with publish permission. Confirm delivery in each selected destination. Route edits reload automatically. Stop with Ctrl-C. Use `-config path/to/file.json` for a different file.

## Delivery behavior

- Plain text includes the source topic, title, body, click URL and attachment URL when present. Files are linked. Long messages are split. Telegram link previews are enabled by default for eligible URLs.
- The relay saves each event, all its delivery parts and the subscription cursor in one SQLite transaction. If that fails, the stream reconnects from committed progress. Single-topic streams resume by message ID. Combined streams replay from just before the earliest topic timestamp. Only cached events can be recovered from ntfy.
- A unique server, topic and message ID prevents duplicate queue entries during replay. Identical text with different IDs is treated as separate notifications. Delivery is tracked per bot alias, chat, thread and part. A crash or timeout after Telegram accepts a send but before local confirmation can still cause a duplicate.
- Workers send in order per bot, chat and thread. Network failures, timeouts, HTTP 429 and server failures retry after 5, 15, 30, 60, 300 and then 900 seconds, respecting longer Telegram retry delays. Pending parts survive restarts and have no retry limit. Permanent client errors mark the remaining parts of that delivery failed and let later messages proceed.
- Telegram HTTP 400 can indicate an invalid chat or thread ID. For 403 check bot membership and posting permissions. For ntfy 401 or 403 check topic read access.

## Queue management

Run these against the running container. For standalone use, replace `docker compose exec ntfy2other /ntfy2other` with `./ntfy2other` from the same directory as the relay.

```sh
docker compose exec ntfy2other /ntfy2other -stats
docker compose exec ntfy2other /ntfy2other -failed
docker compose exec ntfy2other /ntfy2other -retry-failed
```

Statistics count message parts. Server counts refresh every 15 seconds. The failed list includes chat IDs and bot aliases, but omits message bodies. After fixing the cause, `-retry-failed` requeues **all** failed parts for their original destinations. Workers pick them up within 15 seconds when idle. Editing a route cannot correct a destination already in the queue.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `DB_PATH` | `/data/ntfy2other.db` in Docker, `data/ntfy2other.db` standalone | SQLite file on local writable storage |
| `DELIVERY_WORKERS` | `4` | Concurrent workers, from 1 to 64 |
| `RETRY_MAX_DELAY` | `15m` | Cap for automatic backoff, excluding Telegram's requested wait |
| `DEDUP_RETENTION_DAYS` | `7` | Retain completed message identifiers for replay protection |
| `FAILED_RETENTION_DAYS` | `30` | Keep failed parts available for manual retry |

One relay process owns each database. Schema initialization and interrupted delivery recovery happen on startup. Cleanup runs at startup and hourly. Successful parts have their body cleared on confirmation. Pending and failed parts include plaintext notification contents and destination IDs. Bot credentials come from the environment. Protect the data directory, monitor disk space during long outages and back up the whole directory with the relay stopped. Removing the database loses pending deliveries, recovery cursors and deduplication history.

Run `go test ./...` for offline tests and `go vet ./...` for static checks.
