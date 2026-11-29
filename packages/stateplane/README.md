# stateplane

Stateplane is 21n's shared state service for all your agents. Each owner gets spaces; a space holds versioned
collections of records, evidence (sources, uploads, claims and links), hybrid search with cited context bundles,
and bounded analysis jobs, all behind one versioned v1 contract served over HTTP, this command line and remote MCP.
A transactional Postgres authority holds the state; search hits are reread and reauthorized there before they
are returned.
Stateplane is under active construction; the service runs from the
[21nCo/stateplane](https://github.com/21nCo/stateplane) repository.

## Install

```sh
npx stateplane help                  # run it without installing
npm install --global stateplane      # or install the stateplane command
```

`stateplane` is the Stateplane command line: its `stateplane` command runs `@stateplane/cli`, which this package pins to
its own version. Requires Node.js 22.13 or newer. Both packages install a `stateplane` command, so install only one of
them globally: if you installed `@stateplane/cli` globally before, run `npm uninstall --global @stateplane/cli` first.

## Usage

<!-- region:commands -->
Configure an HTTPS endpoint (plain HTTP is accepted only for loopback development), sign in with a bearer session
token or API key on stdin, pick a space, then work with its collections and records:

```sh
stateplane config endpoint --url https://stateplane.example.invalid/
stateplane auth login --token-stdin --store file < /private/path/token
stateplane spaces list
stateplane spaces create --space sp_123e4567-e89b-42d3-a456-426614174000
stateplane spaces select --space sp_123e4567-e89b-42d3-a456-426614174000
stateplane collections list
stateplane records create --collection entries --key item-1 \
  --data '{"label":"Item 1","state":"open"}' --idempotency-key req-a --expected-schema-version 1
stateplane records query --collection entries --limit 25 --predicates '[]'
stateplane batches ingest --collection entries --operation-key import-1 --file ./items.ndjson
stateplane sources ingest-text --collection evidence --idempotency-key note-1 --file ./note.md --mime-type text/markdown
stateplane retrieval search --data '{"query":"harbor beacon","kinds":["record","claim"],"limit":5}'
stateplane analysis aggregate --collection entries --data '{"groupBy":[{"field":"state"}],"metrics":[{"op":"count"}]}'
```

Every command prints one JSON value on stdout on success, and one JSON error on stderr with a nonzero exit on failure.
It never prints a bearer token, request body or provider error. Space-scoped commands use the selected space unless
given `--space`. Commands that take a JSON payload take exactly one of `--data` and `--file`.

| Group | Commands |
| --- | --- |
| `config` | `endpoint --url`, `show` |
| `auth` | `login --token-stdin [--store keychain\|file]`, `import --token-stdin` (store without validating), `logout` |
| `spaces` | `list`, `create --space sp_<UUID>`, `select`, `get`, `update --lifecycle`, `delete`, `erasure` |
| `collections` | `list`, `get`, `define`, `revise --version` |
| `records` | `get`, `key`, `projection`, `query`, `count`, `create`, `replace`, `patch`, `delete` |
| `batches` | `ingest --operation-key --file [--retry-failed]`, `status`, `cancel` |
| `events` | `list` |
| `sources` | `ingest-text`, `ingest-reference`, `get`, `content --output`, `extract`, `extraction`, `correct`, `delete` |
| `uploads` | `create`, `send`, `finalize`, `revoke` |
| `claims` | `create`, `revise`, `review --status`, `get`, `list`, `delete` |
| `links` | `create`, `get`, `list`, `delete` |
| `retrieval` | `search`, `bundle` (a cited, budgeted context bundle), `status` |
| `analysis` | `aggregate`, `submit --kind`, `status --job`, `page --job --page`, `cancel --job` |

`stateplane help` prints the usage. Record writes and source, claim and link creation take `--idempotency-key` (batch
ingests take `--operation-key`); record replace, patch and delete take `--expected-revision`, and every record write
takes `--expected-schema-version`. Paged lists return a `cursor` to pass back with `--cursor` until it is `null`.
<!-- endregion:commands -->

## Configuration

- **Endpoint.** `stateplane config endpoint --url <https URL>` saves the host. Changing the endpoint clears the selected
  space and the stored credential; `stateplane config show` prints the endpoint, selected space and token store, never
  the token.
- **Credentials.** `auth login --token-stdin` checks the token with `GET /v1/auth/session` before saving it;
  `auth import --token-stdin --store file` saves it without checking, for offline bootstrap. `--store keychain` (the
  default on Linux, through Secret Service and `secret-tool`) or `--store file` (the default on macOS and Windows: a
  mode-0600 file in the private config directory, or a file restricted by ACL on Windows). `auth logout` removes every
  stored credential. Keep tokens out of command arguments.
- **Environment.** `STATEPLANE_TOKEN` supplies a token for one process; it overrides the stored credential and is never
  written to the config. `STATEPLANE_CONFIG_DIR` moves the config directory (default `$XDG_CONFIG_HOME/stateplane`, or
  `~/.config/stateplane`).

## Documentation

- [HTTP and CLI v1](https://github.com/21nCo/stateplane/blob/main/docs/http-cli.md): every command, recovery rules,
  paging and the error codes
- [The v1 logical contract](https://github.com/21nCo/stateplane/blob/main/contracts/v1.md)
- [Evidence storage](https://github.com/21nCo/stateplane/blob/main/docs/evidence-storage.md),
  [retrieval and context bundles](https://github.com/21nCo/stateplane/blob/main/docs/retrieval-projections.md),
  [aggregations](https://github.com/21nCo/stateplane/blob/main/docs/analysis-aggregations.md) and
  [analysis jobs](https://github.com/21nCo/stateplane/blob/main/docs/analysis-jobs.md)
- [Remote MCP](https://github.com/21nCo/stateplane/blob/main/docs/mcp.md) and the
  [owner UI](https://github.com/21nCo/stateplane/blob/main/docs/ui.md)

## Packages

| Package | What it is |
| --- | --- |
| `stateplane` | The front door: the `stateplane` command |
| `@stateplane/cli` | The command line it runs, at the same version; its root also exports `runCli` and `StateplaneHttpClient` for scripts |
