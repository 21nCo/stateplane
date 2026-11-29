# @stateplane/cli

The Stateplane command line. Stateplane is 21n's shared state service for all your agents: a generic owned-state
service with a versioned v1 logical contract, built in [21nCo/stateplane](https://github.com/21nCo/stateplane). The
`stateplane` package runs this CLI as `npx stateplane`, at the same version; its README is the full product README.

```sh
npx stateplane help              # through the stateplane package, which runs this one
npm install --global @stateplane/cli
```

Tokens are kept in the OS keychain (Linux) or a private file; `STATEPLANE_TOKEN` supplies one for a single process.
The package root also exports `runCli` and `StateplaneHttpClient` for scripts. It has no runtime dependencies.
Requires Node.js 22.13 or newer. Docs: [HTTP and CLI v1](https://github.com/21nCo/stateplane/blob/main/docs/http-cli.md).

## Commands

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
