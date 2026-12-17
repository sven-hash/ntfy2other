# ntfy2other

Forward live [ntfy](https://docs.ntfy.sh/subscribe/api/) notifications to Telegram channels, groups and individual forum topics. Runs as one process with outbound HTTPS connections. No public web server required.

## Docker Compose

With Docker running and Compose 2.24 or newer, create your local files once.

```sh
cp -n .env.example .env
cp -n config/config.example.json config/config.json
```

Create a bot with [@BotFather](https://t.me/BotFather), grant it posting permissions and put its token in `.env` as `TELEGRAM_BOT_TOKEN`. Set `NTFY_TOKEN` only for protected topics. For the default tokens and log level, shell variables take precedence over `.env`. Compose passes the entire project `.env` file to the relay, so keep unrelated secrets elsewhere.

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

Save edits to `config/config.json`. The relay watches the parent directory for file changes, including saves that replace the file. It logs `configuration applied` when routes change. No Docker command is needed. Running `docker compose up -d` again is fine. Destination changes apply to the next notification. Changing the server or ntfy topic list reconnects the subscription after the current delivery finishes.

[fsnotify](https://github.com/fsnotify/fsnotify) uses inotify on Linux (including Linux containers) and kqueue on native macOS. A once-per-minute check catches missed notifications on shared filesystems such as Docker Desktop bind mounts.

If validation fails, the relay logs the error and keeps the previous routes. If there are no valid routes yet, it waits for a valid file. The relay checks syntax, route structure and referenced environment variables before applying edits. Telegram permissions and ntfy access are checked by the services at runtime.

Compose mounts only the local `./config` directory at `/settings` read-only. Changes to environment variables, including tokens, require `docker compose up -d` so Compose can recreate the container.

## Logging

Set `LOG_LEVEL=info` in `.env` for Compose, or export `LOG_LEVEL` in your shell for standalone use. The default is `info`. After changing the value, run `docker compose up -d` or restart the standalone process. Follow the logs with `docker compose logs -f ntfy2other`.

Each level includes all rows above it.

| Level | Events |
| --- | --- |
| `error` | Invalid configuration, startup errors and failed deliveries |
| `warn` | Reconnects, Telegram retries, watcher issues and malformed events |
| `info` | Configuration changes, connections and successful deliveries |
| `debug` | Destination count, message parts and whether a thread is targeted |

Destination numbers start at 1 within each route. A success is logged once all parts reach that destination. Delivery logs omit tokens, topic names, chat and thread IDs, and notification contents. The separate `-discover` command still prints IDs. Invalid log levels cause a startup error.

## Standalone setup

Build with Go 1.22 or newer. Go fetches the dependencies listed in `go.mod` during the first build.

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

Keep the single-server format above or use a `servers` array. Each HTTPS server gets its own stream, retry timer and in-memory cursor. The same topic name on two servers can have different routes.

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

Run `docker compose ps` to see health. Every 30 seconds Compose runs `/ntfy2other -healthcheck` against a loopback-only endpoint inside the container. A valid configuration and a recent open, keepalive or message event on every stream are required. A disconnected stream, two minutes without events or an invalid edit fails the probe. The last valid routes continue running after a bad edit.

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
- The relay starts from the current time. During reconnects it requests cached events since the last processed ID. Restarting clears this cursor. Uncached or expired notifications can be missed.
- Sends are sequential within each server. Network errors, rate limits and server failures get up to three retries. A slow destination can delay others. A failed delivery is logged and skipped, and an ambiguous timeout can produce duplicates. There is no persistent queue.
- Telegram HTTP 400 can indicate an invalid chat or thread ID. For 403 check bot membership and posting permissions. For ntfy 401 or 403 check topic read access.

Run `go test ./...` for offline tests and `go vet ./...` for static checks.
