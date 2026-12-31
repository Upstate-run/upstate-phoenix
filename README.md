# upstate_phoenix

Phoenix app health for [Upstate](https://upstate.cloud): boot facts, pending migrations, database health and Oban jobs. Counts only.

The package adds one Plug that answers `GET /upstate/health`. Upstate's host observer reads it from inside your server, over your private Docker network, every minute. Nothing else is installed, and nothing is sent anywhere by the package itself unless you opt in to error reporting (below).

It is the Phoenix counterpart of the [`upstate-rails`](https://github.com/Upstate-run/upstate-rails) gem and answers the same schema 1 response, so Upstate needs nothing new on the server side.

## What is sent

- App version (the first set of `UPSTATE_REVISION`, `APP_VERSION`, `KAMAL_VERSION`, `REVISION`, else `unknown`), Phoenix, Elixir and OTP versions, the environment (`prod`), and when the VM booted.
- The reporter name and version (`upstate_phoenix`, `0.7.0`).
- With every settings check, about every five minutes and even when Error reporting is off: the process type, the app version and when the VM booted. Upstate uses them to confirm a deploy. A node sends them once it has run for a minute, if it has a `role` or has served a request. A release command such as `eval` sends none.
- Whether every configured Ecto repo answers, and whether any of them has migrations that have not run.
- Database health for the first repo (PostgreSQL only): its size in bytes (`pg_database_size`, this database only, not WAL or other databases), connections in use and `max_connections`, the oldest open transaction's age and the number of sessions idle in transaction (as visible to the app's role), `age(datfrozenxid)` (wraparound headroom), replication lag where this connection can see it, and the 5 largest tables with their total size and estimated live and dead rows. Table names are sent; row data never is.
- BEAM runtime: run queue length, schedulers online, scheduler utilization (0 to 1, the average since the previous report; `null` on the first report after boot), total memory in bytes, and process count and limit. Numbers only.
- Ecto pool for the first repo: configured `pool_size`, and the 95th percentile of the time queries waited for a pooled connection (from the last 256 queries, `null` until there are queries). The checked-out connection count is not available from DBConnection, so `busy` is always `null`.
- Job runs: per minute, the top 25 Oban workers by total time as the worker module name, with run and failure counts and run-time buckets, from `[:oban, :job, :stop | :exception]` telemetry. Cancelled and snoozed runs are not counted. Never job arguments, queue names, errors or metadata. Kept in memory, at most 200 names per minute.
- Request numbers (only when Upstate asks for them, see [Request numbers](#request-numbers)).
- Slowest actions: per minute, the top 25 actions by total time as `Controller#action` (a LiveView route uses the LiveView module), with request and error counts, response-time buckets and database time summed from Ecto query telemetry in the request process. Names come from your router, never paths or SQL. Kept in memory, at most 200 names per minute.
- Performance detail (only when Upstate asks for it, see below): per minute and per action or worker, the milliseconds spent in the database, views, outbound HTTP and elsewhere; the slowest request of each minute as a span tree (at most 8 spans, 16 KB) with SQL text normalised to `?` (some statements are sent without query text) and HTTP spans naming only method and host (`[ip]` when the host is an IP address); and N+1 hints as a fingerprint, the normalised statement, repeat count, distinct bind count, total milliseconds and the first line of your own code that ran it (a path relative to your app and a line number; only when the repo sets `stacktrace: true`, which makes Ecto send the stack). Query values and binds are never sent.
- Oban queues and workers: per queue its depth, oldest waiting age and this node's configured concurrency (top 50 by depth, configured queues included), the queue names this node runs, and per worker module over the last 5 minutes the processed and failed counts and the average and maximum run time of completed jobs (top 50). Queue and worker names are sent, capped at 120 and 200 characters; job arguments, errors and meta are never read.
- Oban job numbers: queue depth (available, plus scheduled jobs whose time has come), age of the oldest of those, jobs completed and failed in the last 5 minutes, and when a job last ran.
- Oban cron (only on a node that runs `Oban.Cron` / `Oban.Plugins.Cron`): for each `crontab` entry the worker module name and the schedule expression, and for its recent runs (last 24 hours, newest 10 finished runs per entry plus any still running) an id, when it started or finished and whether it succeeded, failed or is running. Upstate turns these into check-in suggestions; nothing is monitored until you accept. `@reboot` entries are skipped. The entry's `args` are never read. The Pruner's `max_age` is also sent: Oban's default of 60 seconds removes finished jobs before Upstate can read them, so keep `max_age` at 300 or more or Upstate warns and holds back missed-run alerts. Oban Lite and Dolphin (SQLite, MySQL) offer nothing.

## What is never sent

No params, URLs or paths, SQL, row data, IP addresses, raw user agents, headers, cookies, job arguments, migration names, logs, or traces. Exception classes, messages and stack frames are sent only if you opt in to error reporting (see below), scrubbed. The Rails-only sections of the schema (`rails`, `ruby`, `puma`, `active_record_pool`, `cache`) are left out.

## Install

```elixir
# mix.exs
def deps do
  [
    {:upstate_phoenix, "~> 0.2"}
  ]
end
```

```elixir
# lib/my_app_web/endpoint.ex, above `plug Plug.Telemetry`
plug UpstatePhoenix.Plug, otp_app: :my_app
```

Placing it above `Plug.Telemetry` keeps the once-a-minute poll out of your request logs. Every other path passes straight through.

The endpoint is off until `UPSTATE_HEALTH_TOKEN` is set. Without it, `/upstate/health` returns 404. With a missing or wrong token it returns 401. Tokens are compared as SHA-256 digests in constant time.

### force_ssl

The observer calls the container's private IP over plain HTTP, so `force_ssl` would answer with a redirect. Exclude the path:

```elixir
# config/prod.exs (Plug 1.19+)
config :my_app, MyAppWeb.Endpoint,
  force_ssl: [
    rewrite_on: [:x_forwarded_proto],
    exclude: [hosts: ["localhost", "127.0.0.1"], paths: ["/up", "/upstate/health"]]
  ]
```

Phoenix compiles `force_ssl` into its endpoint. Set this in `config/prod.exs` and rebuild the release; changing only `runtime.exs` does not update the compiled SSL plug.

On Plug older than 1.19, whose `:exclude` takes only hosts, use `exclude: {UpstatePhoenix, :private_host?, []}` to skip the redirect for private-IP hosts.

## Configuration

Everything has a default. Options can go on the plug call or in config, plug options first:

```elixir
# config/config.exs
config :upstate_phoenix,
  repos: [MyApp.Repo],         # default: the otp_app's :ecto_repos
  oban: Oban,                  # the Oban instance name, or false for no job system
  environment: "prod"          # default: the Mix env the package was compiled in
```

- `repos` entries can also be `{MyApp.Repo, migrations_paths: ["priv/repo/migrations"]}` when migrations live somewhere other than Ecto's default.
- The token is read from `UPSTATE_HEALTH_TOKEN` at request time. You can also set `config :upstate_phoenix, token: ...` in `config/runtime.exs`.

## Error reporting (opt-in)

Off until you turn it on in Upstate. Your app captures, queues and sends no errors while Error reporting is off in Upstate. To use it:

1. Upgrade to `upstate_phoenix` 0.9.1 or later and set `UPSTATE_HEALTH_TOKEN`.
2. In Upstate, turn on **Error reporting** for the environment (project Settings, owner or admin).

Within about five minutes your app starts sending. It asks Upstate in the background (`GET /ingest/v1/app-reports/settings`, with the health token) after boot and then about every five minutes, so turning it off in Upstate stops capture within the same time. Nothing waits on that request.

Just after boot the app does not yet know whether error reporting is on. It holds up to 20 errors (64 KB) in memory, with secrets already masked, and sends them when Upstate says it is on. They are thrown away if it says off, or if there is no answer within 30 seconds. An app that stops during that time loses them, including one that fails to boot.

To keep error reporting off in an app whatever Upstate says, set `config :upstate_phoenix, errors: false` (or `UPSTATE_ERRORS=0`): nothing is captured and the app never asks. `errors: true` (or `UPSTATE_ERRORS=1`) still forces it on, and such an app asks Upstate only for the performance level; Upstate still accepts reports only while Error reporting is on for the environment.

Optional settings:

```elixir
# config/runtime.exs
config :upstate_phoenix,
  otp_app: :my_app,                 # marks your own stack frames as in-app
  filter_parameters: ["ssn", "iban"], # added to config :phoenix, :filter_parameters
  role: "job"                       # optional: "web" or "job"; a "job" node also sends its job runs. Set it on workers
  # url: "https://upstate.cloud"    # default
```

Unhandled exceptions from Phoenix requests (status 500 and up) and Oban jobs are sent to `POST /ingest/v1/app-reports` from your server, as gzip JSON with the health token as the bearer, every 10 seconds or 50 items.

**Sent:** exception class; message scrubbed and cut to 1,024 bytes; up to 40 stack frames (relative path or `gem:<app>`, line, function, in-app flag); time; app version and container hostname; route template, HTTP method, status, user-agent class, `Controller#action`, request id; for a job the worker module, queue wait, job id (`oban-<id>`), attempt and maximum, and later whether that job recovered or was discarded; and on a worker-only node the per-minute job-run counts and duration buckets.

**Never sent:** request bodies, headers, cookies, query strings, parameter values, user ids or emails, job arguments, queue names, local variables, environment variables, source lines or raw user agents.

**Scrubbing** happens in your app before anything is queued: values of keys in `filter_parameters` (Phoenix's and this package's, plus built-in credential words), URL credentials, bearer and basic authorization values, JWTs, API key prefixes, email addresses, card-like numbers, and hex or base64 runs of 20 or more characters become `[FILTERED]`. Upstate scrubs again on arrival. Scrubbing is best effort: do not put secrets in exception messages.

The reporter never raises into your app or blocks a request or job. It keeps at most 500 unsent items in memory and queues 200 new errors per minute per VM. Identical errors (same class, message and top in-app frames) waiting to be sent are folded into one item with a `count`, and over the per-minute limit a repeat of an error already waiting still raises that count, so repeats stay accurate; only a new error over the limit is dropped. `mix upstate.verify` shows the app switch (auto, on or off) and sends nothing.

## Request numbers

Without kamal-proxy (not a Kamal deploy), and with Error reporting on, the app sends per-minute request counts, server errors and response-time buckets, in total and by route pattern (`GET /posts/:id`). No paths, parameters or query strings. Switch it off with `config :upstate_phoenix, requests: false` or `UPSTATE_REQUESTS=0`.

## Performance detail

Signals environments can turn on a time breakdown (database, view, HTTP, other) for every action and Oban worker, slow-request samples and N+1 hints under Settings, Monitoring. The app learns the setting from the same answer that carries the error-reporting switch (`GET /ingest/v1/app-reports/settings`), so it needs the health token and no app setting, and Error reporting must be on for the environment. The sampling level, also set there, picks which windows send a sample: the slowest few an hour, every endpoint above its p95 (the default), or every endpoint.

Samples and hints are computed in your app. The slowest request of each minute is kept as at most 8 spans, SQL is sent with literals and placeholders replaced by `?` and scrubbed, and N+1 hints carry a fingerprint, the normalised statement, counts and the call site (`lib/my_app/blog.ex:42`, relative, never a value). To keep it off whatever Upstate says, set `config :upstate_phoenix, performance: false` (or `UPSTATE_PERFORMANCE=0`). The cost is a few extra telemetry handlers per request while it is on; `bench/overhead.exs` measures it against your Postgres.

## Follow a request

Signals projects can follow one request across apps, jobs, queries and calls to your own services by its request ID. It starts when Upstate turns it on; see `UpstatePhoenix.Trace` for forcing a trace from code, Oban workers and calls to your other services. `config :upstate_phoenix, trace_more_query_text: true` shows more query text in traces. Turning this on shows more query text. Literal values are still replaced.

## Queues and inbox tables

Oban jobs and calls to your own services already stay in the same request. If you hand work off another way, such as a row in an inbox table or a message on your own queue, store the request with the work and pick it up where the work is processed. Without it, the processing shows up as a separate trace.

```elixir
# Where the work is written (inside a traced request)
Repo.insert!(%Dispatch{payload: payload, trace: UpstatePhoenix.Trace.context()})

# Where the work is processed
UpstatePhoenix.Trace.continue(dispatch.trace, "ProcessDispatch", fn ->
  process(dispatch)
end)
```

`context/0` returns a small map you can keep in a JSON column; it is empty when the request is not traced. `continue/3` returns whatever your function returns, and runs it as before when there is nothing to continue. The step counts as one trace step like any other, and queries, calls and jobs inside it join the original request.

## Kamal secrets

1. In Upstate, open the environment page and generate a health token. It is shown once.
2. Add it to `.kamal/secrets`:

   ```sh
   UPSTATE_HEALTH_TOKEN=<the token>
   ```

3. List it in `config/deploy.yml`:

   ```yaml
   env:
     secret:
       - UPSTATE_HEALTH_TOKEN
   ```

4. `kamal deploy`.

## Verify

From the server (the observer uses the container's private IP and app port):

```sh
curl -i -H "Authorization: Bearer $UPSTATE_HEALTH_TOKEN" http://<container ip>:4000/upstate/health
```

You should get `200` and JSON with `"schema": 1`. A `503` means a database is not answering (the JSON says so). A section that fails reports `null` and the rest still answers.

### Local check

```sh
mix upstate.verify
```

Read-only. It sends nothing to Upstate and writes nothing and changes no credentials, and does not query your database or Oban (a fresh `mix` run has not started them; Upstate's observer reads them from the running app). It shows whether the reporter is on or disabled, that a token is present (its value is never printed), the reporter, Phoenix, Elixir and OTP versions, and that the plug rejects a wrong token, accepts the configured one and answers with schema 1. It exits non-zero when something needs fixing and says what to do. It runs only when you invoke it, never on install.

In a release container `mix` is not available, so run the same check with `eval` (it needs only the loaded configuration; it does not start the endpoint, repos or Oban):

```sh
kamal app exec --reuse 'bin/<app> eval "UpstatePhoenix.Verify.main()"'
```

It prints the report and exits 1 when something needs fixing. With no token in a dev or test environment it prints a `note` ("expected outside production") with this command and exits 0; without a token in production it is a `FAIL`.

A passing local check does not prove Upstate is receiving data. After a deploy, run `upstate doctor` to see Configured, Connected and Fresh evidence from Upstate itself.

## Example response

```json
{
  "schema": 1,
  "version": "4f2c1e7",
  "reporter": {"name": "upstate_phoenix", "version": "0.7.0"},
  "phoenix": {"version": "1.8.1", "elixir": "1.18.4", "otp": "27", "environment": "prod"},
  "booted_at": "2026-10-29T12:00:00Z",
  "beam": {"run_queue": 0, "schedulers_online": 4, "scheduler_utilization": 0.12,
           "memory_bytes": 212860928, "process_count": 480, "process_limit": 1048576},
  "ecto_pool": {"size": 10, "queue_time_ms_p95": 0.4, "busy": null},
  "database": {"ok": true, "pending_migrations": false, "size_bytes": 1342177280,
               "connections": {"in_use": 12, "max": 100}, "oldest_transaction_age_seconds": 0,
               "idle_in_transaction": 0, "xid_age": 48211934,
               "largest_tables": [{"name": "public.events", "total_bytes": 812646400,
                                   "live_rows": 4210000, "dead_rows": 1200}]},
  "jobs": {"adapter": "oban", "queue_depth": 0, "oldest_queued_age_seconds": null, "workers": null,
           "processed_last_5m": 42, "failed_last_5m": 0, "recent_processing_at": "2026-10-29T12:41:07Z",
           "queues": [{"name": "default", "depth": 0, "oldest_queued_age_seconds": null, "concurrency": 10}],
           "served_queues": {"all": false, "names": ["default"]},
           "classes": [{"name": "MyApp.Mailer", "processed_last_5m": 42, "failed_last_5m": 0,
                        "duration_ms_avg": 220, "duration_ms_max": 1900}]}
}
```

## Good to know

- Job numbers come from one aggregate query on `oban_jobs` through the running Oban instance's repo and prefix, so any web container reports the shared queue and job-only containers need no scraping.
- `failed_last_5m` counts jobs discarded in the last 5 minutes plus retryable jobs whose failed attempt started in that window.
- The counts only see rows still in `oban_jobs`. `Oban.Plugins.Pruner` defaults to keeping jobs for 60 seconds; keep them at least 5 minutes (`max_age: 300` or more) or processed and failed counts will be low.
- `workers` is always `null`: Oban has no per-node heartbeat table outside Oban Pro.
- Oban on PostgreSQL is supported (Basic and Pro Smart engines). SQLite and MySQL engines report the adapter `"unsupported"` with no numbers. No Oban, or `oban: false`, reports `"none"`.
- The migration check reads `schema_migrations` without taking Ecto's migration lock and never creates the table, so it is safe while a migration runs.
- Database calls time out after 1 to 1.5 seconds, inside the observer's 3-second budget.
- Database health runs concurrently with the migration check: one transaction with a 250ms statement timeout and a savepoint per query, so a failing query (a timeout or missing permission) drops only its own fields. Everything is left out (never an error) on non-PostgreSQL adapters. Row counts are PostgreSQL's estimates from the last analyze or vacuum. On a replica, the lag reads the time since the last replayed transaction, so an idle primary shows growing lag.
- Requires Elixir 1.15+ and Plug 1.14+. Ecto SQL and Oban are optional and used only when your app has them. JSON uses Elixir's built-in `JSON` (1.18+) or Jason.

## Development

```sh
mix deps.get
PGUSER=postgres PGPASSWORD=postgres mix test
```

Tests create and migrate the `upstate_phoenix_test` database (override with `UPSTATE_PHOENIX_TEST_DB`, `PGHOST`).

## License

MIT.

Health collection has a two-second total budget for database and Oban sections, collected concurrently. Migration reads have a separate 500ms budget, including connection checkout; missing evidence is reported as null. Cancelled jobs contribute their last attempt timestamp but not processed/failed counts.

An explicit `migrations_paths: []` disables Ecto migration inspection and reports
`pending_migrations: null`, retaining the database reachability check. Use this when
another application (such as Rails) owns the schema.
