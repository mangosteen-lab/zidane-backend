# Zidane Server

Zidane Server is the agent control plane. It authenticates users by email, isolates every
user's resources, registers agents, routes real-time messages, and manages agent
configuration. It never
runs prompts or LLMs; every prompt is executed by the Pi SDK embedded in `zidane-agent`.

MongoDB is the durable source of truth. Redis is deliberately disposable and is used
only for rate-limit counters, online presence, and cross-replica command routing. Agent
archive bytes live under `ZIDANE_DATA_DIR`; their metadata and checksums live in MongoDB.

LLM login is agent-owned. The server relays Pi authentication prompts and retains only
twenty-minute flow status. OAuth tokens stay on the agent; API keys are decrypted from an
authorized Zidane Secret only long enough to send them over the authenticated agent
channel.

Skills and agent-level config/secrets are also agent-owned. Their REST endpoints are
synchronous relays to the connected agent and do not create server-side copies. The
server persists reusable account config maps and encrypted account secrets in MongoDB;
multi-select import decrypts or reads them only long enough to create independent local
copies on the selected agent.

An account secret is a named key/value map, the same shape as a config map, with every
value encrypted separately. An account also owns reusable skills, each a named
`SKILL.md`. All three carry a visibility — all agents, a chosen list, or none — which is
enforced on import, on desired-state sync, and on any use as an agent's LLM or knowledge
credential. `POST /api/v1/agents/{id}/account-sync` re-applies the visible resources to
the copies that agent already imported and removes the ones it may no longer see.

## Development

Python 3.12, MongoDB 7, Redis 7, and [uv](https://docs.astral.sh/uv/) are required.

```bash
cp .env.example .env
make install
make dev
```

Use `make start` for the foreground non-reloading server. It listens on `0.0.0.0:17001`
by default, loads `.env` when present, and accepts overrides such as
`make start HOST=127.0.0.1 PORT=18001 ENV_FILE=/path/to/server.env`.

The OpenAPI UI is available at `http://127.0.0.1:17001/docs`. Run the checks with:

```bash
make check
```

Tests use a unique MongoDB database and Redis database 15 and remove both afterward.

## Discord chat

Each Zidane user can connect a separate Discord bot to each agent they own. The same
Discord user ID can be used for multiple bots. Each bot has one allowed Discord sender
and one agent. A DM uses a dedicated conversation in that agent's web chat, and replies
in that conversation also appear in Discord. The allowed Discord account can prompt the
agent as its Zidane owner, so use your own Discord user ID.

1. Create an app in the [Discord Developer Portal](https://discord.com/developers/applications).
   Copy its token from **Bot**. Under **Installation**, enable **Guild Install** and the
   `bot` scope with no extra server permissions. Use the install link to add the bot to
   a server you share with it. The bot connects outbound and uses Discord's standard DM
   access, so you can leave privileged intents disabled and the interactions endpoint blank.
2. Enable **Developer Mode** in Discord under **User Settings → Advanced**. Right-click
   your Discord profile and select **Copy User ID**.
3. In Zidane, open **Agents → your agent → Discord**. Enter the bot token and your
   Discord user ID, then select **Connect bot**. Zidane verifies the bot and encrypts the
   token using the backend's master key. To replace or rotate a token, enter the new one
   in the same panel and select **Update binding**.
4. When the binding shows **Connected**, open the bot's profile from the shared server
   and DM it while the agent is online. A 👀 reaction means Zidane accepted your prompt.
   Send `!new` when you want your next DM to
   start a fresh Zidane conversation. Previous conversations and their replies
   remain available in Zidane's web chat. Send `!threads` to list your ten most
   recent Discord conversations and `!resume <id>` to continue one. You can also
   resume an older Discord conversation using its full thread ID from the web chat URL.
5. Repeat with a second Discord application to connect your next agent.

### Mirror web chat to your DM

Turn on **Also post web chat to my Discord DM** in the agent's Discord settings to
receive what the agent says in Zidane web chat as DMs too: replies in conversations
started in the browser, scheduled-run reports, connector alerts and refused replies.
Each one names its conversation and ends with `!resume <id>`; send that to continue the
conversation from Discord. Mirroring starts when you turn it on and does not replay
history. Room messages are not mirrored, and conversations Discord already carries are
not posted twice.

### Chat in a Discord channel

1. On the Discord application's **Bot** page, enable **Message Content Intent** so
   Zidane can read follow-ups inside a thread. In the server text channel, give the bot
   **View Channel**, **Create Public Threads**, and **Send Messages in Threads** permissions.
   Give it **Add Reactions** and **Read Message History** for 👀 acknowledgments.
2. In the Zidane agent's **Discord** settings, enter the server text channel's ID and
   select **Save channel**. In Discord Developer Mode, right-click the channel and choose
   **Copy Channel ID**. Clear the field and save to disable channel chat.
3. In that channel, send `@YourBot your question`. The bot creates a public thread
   attached to your message and posts the agent's reply there. Continue in the thread
   without mentioning the bot. Each new mention in the parent channel opens a separate
   Zidane conversation. Only the configured Discord user can prompt the agent, and
   replies in public threads are visible to people who can see the channel.

DMs keep their own separate conversations and commands.

If you used the previous environment-based setup, reconnect the same bot and Discord
user to the same agent in the web console to resume its existing conversation. The old
`ZIDANE_DISCORD_*` environment variables can be removed.

Bindings are stored in MongoDB. In a multi-replica deployment, one backend process
holds the Discord connections at a time. Replies can be recorded by any replica.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `ZIDANE_MONGO_URI` | `mongodb://127.0.0.1:17017` | MongoDB connection string |
| `ZIDANE_MONGO_DB` | `zidane` | Durable database name |
| `ZIDANE_REDIS_URL` | `redis://127.0.0.1:17079/0` | Ephemeral Redis connection |
| `ZIDANE_DATA_DIR` | `/var/lib/zidane` | Archive and local key directory |
| `ZIDANE_MASTER_KEY` | generated local key | Shared Fernet key for encrypted secrets; required for replicas and production |
| `ZIDANE_PUBLIC_URL` | `http://127.0.0.1:17001` | URL agents use for archive transfer |
| `ZIDANE_CORS_ORIGINS` | local web origins | Comma-separated browser origins |
| `ZIDANE_SERVER_ID` | generated | Stable unique ID for each server replica |
| `ZIDANE_AGENT_SESSION_TTL_SECONDS` | `604800` | Rotating agent session lifetime |
| `ZIDANE_HEARTBEAT_INTERVAL_SECONDS` | `15` | Ping interval |
| `ZIDANE_HEARTBEAT_TIMEOUT_SECONDS` | `45` | Agent offline threshold |
| `ZIDANE_AGENT_REQUEST_TIMEOUT_SECONDS` | `15` | Synchronous agent RPC timeout |
| `ZIDANE_EVENT_RETENTION_SECONDS` | `2592000` | Metrics, logs, and event retention |
| `ZIDANE_AUTH_RATE_LIMIT_PER_MINUTE` | `20` | Per-client authentication limit |

For production, keep MongoDB persistent and backed up, use a shared
`ZIDANE_MASTER_KEY`, and allow Redis to be rebuilt. See [operations](../docs/operations.md)
and [architecture](../docs/architecture.md).
