# 0.16.0

- Upstate now shows whether a failed Oban job succeeded on a later attempt or gave up.
- Job errors now include the job's id. Job arguments are still never sent.

# 0.15.0

- Each node now tells Upstate its process type, your app version and when it started, with the settings check it already makes, so Upstate can confirm a deploy even while a process is idle. Set `role` or `UPSTATE_ROLE` to name your workers.
- A process is named to Upstate only once it has run for a minute, and never from a release command such as `eval`, so a short command no longer counts as part of your app.

# 0.14.0

- Apps that do not run behind kamal-proxy now send request counts, server errors and response times per route pattern, shown in Upstate as reported by the app. Needs Error reporting on. Switch it off with `requests: false` or `UPSTATE_REQUESTS=0`.

# 0.13.4

- Upstate is told which process is reporting (web, worker), so an app without containers counts one component for each. A node is `web` once it has served a request. Set `role` or `UPSTATE_ROLE` on workers; a worker without one is not counted.

# 0.13.3

- In an umbrella project, file paths now start with `apps/NAME/`, so links from an error to its source work. Existing error groups stay as they are.
- Errors from the first seconds after boot are no longer lost. A small number are held in memory until Upstate answers whether error reporting is on, then sent, or thrown away if it is off or unknown after 30 seconds.

# 0.13.2

- Repeated queries (N+1) now say where they run: the first line of your own code, as a path relative to your app and a line number.

# 0.13.1

- A request with `?upstate_follow=<code>` is traced like one with the `x-upstate-trace` header, so a link can follow one request. Phoenix logs show it as `[FILTERED]`.

# 0.13.0

- Connected LiveViews now report. Errors, timings and traces cover a LiveView's connected mount, `handle_params` and `handle_event`, and a component's `handle_event`.

# 0.12.11

- Traced requests report their response status. A request picked by random sampling that ends in 404 is no longer traced, so scanner probes do not use trace samples; forced and inherited traces are still sent.

# 0.12.10

- The app version is read from `UPSTATE_REVISION`, `APP_VERSION`, `KAMAL_VERSION` or `REVISION` (first one set), so apps on Hatchbox and other hosts report a release.

# 0.12.9

- Errors from different endpoints are no longer merged.

# 0.12.8

- New option to show more query text in traces.

# 0.12.6

- Database query text now shows in traces for more queries.

# 0.12.5

- Database query text now shows in traces for more queries.

# 0.12.4

- Minor fix to query text in traces.

# 0.12.3

- Database query text now shows in traces for more apps.

# 0.12.2

- A traced request now keeps up to 1,000 steps in each app, up from 50.

# 0.12.1

- Requests are now traced even when your app does not set an `x-request-id` header.

# 0.12.0

- A request can now be followed across work you hand off outside HTTP and Oban, such as an inbox table or your own queue: store `UpstatePhoenix.Trace.context()` with the work and wrap the code that picks it up in `UpstatePhoenix.Trace.continue/3`.

# 0.11.1

- Slow-request samples carry the request ID, so Upstate can open the full request from a sample.

# 0.11.0

- Follow a request across your apps, jobs, queries and outbound calls by its request ID, once Upstate turns it on for the project. See `UpstatePhoenix.Trace`.

# 0.10.1

- Tightened how query text is reduced to its shape: when a statement can't be reduced safely, its sample shows no query text. Outbound HTTP calls to an IP address show `[ip]`. Apps that force error reporting on can now use performance detail.

# 0.10.0

- Add performance detail for Signals: where a request's or job's time went, slow-request samples and N+1 hints. It is off until Upstate asks for it. Choose its sampling level for the environment under Settings, Monitoring; within about five minutes the app starts sending it with the error-report batches. It needs Error reporting on for the environment, because the batch is rejected while it is off. Upgrading alone changes nothing, and an app that does not ask Upstate (`errors: true`, `errors: false`, no token) sends nothing.
- Time breakdown: for every Phoenix action and Oban worker, per minute, the time spent in the database (Ecto query, decode and pool queue time), in views (`[:phoenix, :controller, :render]`, minus the database and HTTP time inside it), in outbound HTTP (`[:finch, :request, :stop]`, which Req uses too) and everywhere else. Work in other processes (a `Task`, for example) is not attributed.
- Slow-request samples: for each action or worker the slowest request of each minute, as a span tree of at most 8 spans (the longest ones) and at most 16 KB, picked by the environment's sampling level: the slowest few endpoints an hour, every endpoint above its p95 (the default), or every endpoint. SQL text is sent with every literal and bind removed and scrubbed; HTTP spans carry only the method and host. Bind values never leave the app.
- N+1 hints: a request or job that runs the same statement 5 or more times with different binds is sent as a fingerprint, the statement with every literal and bind replaced by `?` (scrubbed, at most 512 bytes), a repeat count, the number of distinct binds and the total milliseconds, three per request at most. The binds are never sent.
- `config :upstate_phoenix, performance: false` (or `UPSTATE_PERFORMANCE=0`) keeps performance detail off whatever Upstate says. Nothing is measured beyond what `actions` already holds.
- Bounds: 200 names per minute, 150 held samples, 100 held hints, 20 minutes in memory, 48 KiB per batch for the performance section (at most 200 endpoint rows, 100 job rows, 20 samples and 30 hints). What does not fit is dropped; a batch is never rejected for it.

# 0.9.2

- Reports the full container hostname. Before, a hostname such as `5.78.97.255-a1b2c3d4e5f6` was cut at the first dot and sent as `5`. Matching error reports to a Kamal container also needs observer 0.1.21, which reports each container's hostname; until then errors keep the app version the reporter sends.

# 0.9.1

- Error reports need one switch, in Upstate. Upgrade, set `UPSTATE_HEALTH_TOKEN`, and turn on **Error reporting** for the environment in Upstate. Within about five minutes the app starts sending; no app setting is needed. Your app captures, queues and sends nothing while Error reporting is off in Upstate.
- When `errors` and `UPSTATE_ERRORS` are unset (auto), the app asks `GET /ingest/v1/app-reports/settings` with the health token, in a supervised task after boot and then about every five minutes (plus or minus 10%), and never blocks boot, a request or a job. A failed check keeps the last answer and retries; a 401, 403 or 404 (for example from an older Upstate) leaves reporting off and asks again after 15 minutes. A report answered 403 `reporting_disabled` stops capture until the next check. Turning Error reporting off in Upstate discards anything still queued.
- `config :upstate_phoenix, errors: false` or `UPSTATE_ERRORS=0` keeps it off: nothing is captured and the app never asks. `errors: true` or `UPSTATE_ERRORS=1` still forces it on without asking, as in 0.9.0.
- `mix upstate.verify` shows the app switch (auto, on or off) in the `error reporting` check. In auto it says the app asks Upstate. It sends and asks nothing.
- Fix the slowest-actions error count: an action counts as an error only when its response is 5xx. An exception Phoenix answers with a 4xx (for example `Ecto.NoResultsError` or `Phoenix.Router.NoRouteError`, both 404) is no longer counted, so the Health tab no longer shows a server error that never happened. Other exceptions, exits and throws still count.

# 0.9.0

- Add opt-in error reporting. Off by default: nothing is queued or sent unless you set `config :upstate_phoenix, errors: true` (or `UPSTATE_ERRORS=1`) and `UPSTATE_HEALTH_TOKEN` is present. Upstate accepts reports only while the environment's Error reporting setting is on (otherwise it answers 403 and the reporter pauses 10 minutes), so turn that on first. Upgrading alone changes nothing.
- When on, unhandled exceptions from `[:phoenix, :router_dispatch, :exception]` (status 500 and up, exits and throws) and from Oban jobs (`[:oban, :job, :exception]`, and jobs that finish in `failure` or `discard`) are scrubbed and pushed to `POST /ingest/v1/app-reports` as gzip JSON, schema 1, with the health token as the bearer. A batch goes every 10 seconds or at 50 items. Sent: the exception class, the message scrubbed and cut to 1,024 bytes, up to 40 stack frames (path relative to the app root or `gem:<app>`, line, function, in-app flag), the time, the app version and the container's hostname, and the route template, HTTP method, status, user-agent class (`browser`, `mobile`, `bot`, `api_client`), `Controller#action`, request id, or for a job the worker module and the wait before the run. Never request bodies, headers, cookies, query strings, parameter values, job arguments, queue names or local variables.
- Scrubbing (`UpstatePhoenix.Scrubber`) masks the values of keys in `config :phoenix, :filter_parameters` and `config :upstate_phoenix, :filter_parameters` plus built-in credential words, URL credentials, bearer and basic authorization values, JWTs, well-known API key prefixes, email addresses, card-like numbers and long hex or base64 runs.
- The reporter never raises into your app or blocks a request or job: a bounded queue (500 items, oldest dropped and counted), at most 200 items per minute per VM, one request at a time in a supervised task. It honours the server: 429 and 503 wait `Retry-After` with doubling backoff up to 10 minutes, 401 and an unsupported schema stop reporting until the VM restarts, 403 pauses 10 minutes, 413 splits the batch.
- A worker-only node (`config :upstate_phoenix, role: "job"`, or a VM that has served no Phoenix action) also sends each closed minute of its `job_runs` once, so a separate worker container reaches the deploy verdict. Web containers keep reporting `job_runs` through the polled health endpoint.
- `mix upstate.verify` gains an `error reporting` check: a note while off, ok when on with a token, a failure when on without a token or if the scrubber does not mask a sample secret. It sends nothing.
- New config keys: `errors`, `url` (default `https://upstate.cloud`), `role`, `otp_app` (for the in-app flag), `filter_parameters`. `:inets`, `:ssl` and `:public_key` are now dependency applications (the reporter uses `:httpc`).
- Fix `database.oldest_transaction_age_seconds` being left out when another session's transaction began after the reporter's own: the age is now never negative.
- An in-flight error report is stopped with the reporter instead of outliving it, and a report reads its configuration when it is launched.
- Identical errors waiting to be sent (same kind, class, scrubbed message and top in-app frames, within the same hour) are folded into one item with `errors[].count`, instead of one item each. Over the 200-per-minute cap a repeat of an error already waiting still raises its count; only a new error over the cap is counted in `dropped.errors`, which Upstate treats as informational.
- Job names are validated to the contract (1 to 200 characters of letters, digits, `_`, `:`, `#`, `/`, `.` and `-`, no spaces) before they are reported, in `job_runs` and in an error's `worker`: other characters become `_`, and a run with no usable name is skipped and counted (`UpstatePhoenix.JobRuns.skipped_names/0`), so a batch is never rejected for a job name.
- Every error report carries a `batch_id` (a UUID). A retry after a 503, a 429 or a transport error resends the same body under the same id, so a request whose 202 was lost is not counted or billed twice; the next batch is held back until it is delivered. A half made by a 413 split gets its own new id.
- Fix the scrubber leaving a sensitive value unredacted when it sat inside escaped JSON (for example `{\"password\":\"a b c\"}` inside a message): the whole value is now masked in escaped and plain JSON, including values with spaces and escaped quotes.
