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
npm install stateplane               # or add it to a project: npx stateplane then runs that copy
npm install --global stateplane      # or put the stateplane command on your PATH
```

This package is the Stateplane command line: its `stateplane` command runs the CLI at exactly this package's version.
Requires Node.js 22.13 or newer.

The examples below call `stateplane`, as a global install provides it. With a project install, or none, run each
one as `npx stateplane ...`.

## Usage

<!-- region:commands -->
Configure an HTTPS endpoint (plain HTTP is accepted only for loopback development), sign in with an owner session
token on stdin, create and select a space (with a new `sp_<UUID>` ID you keep), define a collection, then write and
read its records:

```sh
stateplane config endpoint --url https://stateplane.example.invalid/
stateplane auth login --token-stdin --store file < /private/path/token
space="$(node -p '"sp_" + crypto.randomUUID()')"
stateplane spaces create --space "$space"
stateplane spaces select --space "$space"
stateplane collections define --collection entries --file ./entries.json
stateplane records create --collection entries --key item-1 \
  --data '{"label":"Item 1","state":"open"}' --idempotency-key req-a
stateplane records query --collection entries --limit 25 --predicates '[]'
stateplane retrieval search --data '{"query":"harbor beacon","kinds":["record","claim"],"limit":5}'
stateplane analysis aggregate --collection entries --data '{"metrics":[{"op":"count"}]}'
```

`entries.json` is the collection's first version: a closed JSON Schema (Draft 2020-12) and its index declarations.
A declared index starts pending; filtering, sorting and grouping by it wait until it is ready (see the docs):

```json
{"slug":"entries","version":1,"schema":{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
 "properties":{"label":{"type":"string"},"state":{"type":"string"}},"required":["label"],"additionalProperties":false},
 "unique":[],"filterable":["label","state"],"sortable":[]}
```

Listing and creating spaces need an owner session. An agent API key reaches only the spaces and collections its
grants cover: select its space with `spaces select --space <ID>` and work in those collections.

Every command prints one JSON value on stdout on success, and one JSON error on stderr with a nonzero exit on failure.
It never prints a bearer token, request body or provider error. Space-scoped commands use the selected space unless
given `--space`. A command with a JSON payload takes it through `--data` or `--file`, never both (`analysis submit` may
take neither); `batches ingest --file` instead reads an NDJSON batch, one record request per line (see the docs).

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
| `claims` | `create`, `revise`, `review --status`, `get`, `list [--after]`, `delete` |
| `links` | `create`, `get`, `list [--after]`, `delete` |
| `retrieval` | `search`, `bundle` (a cited, budgeted context bundle), `status` |
| `analysis` | `aggregate`, `submit --kind`, `status --job`, `page --job --page`, `cancel --job` |

`stateplane help` prints the usage. Record writes and source, claim and link creation take `--idempotency-key` (batch
ingests take `--operation-key`); record replace, patch and delete take `--expected-revision`, and every record write
accepts an optional `--expected-schema-version`; when it is given, a new write is refused unless it equals the
collection's current schema version. To recover a record write whose outcome is unknown, repeat the identical request with the same
credential, selected space and idempotency key: a different credential cannot recover the original receipt and may
write again. Other writes have their own recovery rules; see the docs.

Paging differs by command. `spaces list` and `collections list` return `{items,cursor}`: pass `cursor` back with
`--cursor` until it is `null`. `records query` returns `nextCursor` for `--cursor`. `events list` also returns
`nextCursor`, a position to poll from: poll without `--cursor` until it is not `null`, then keep passing the latest one
(an empty poll returns the same position). `claims list` and `links list`
return `next`, passed back with `--after`.
<!-- endregion:commands -->

## Configuration

- **Endpoint.** `stateplane config endpoint --url <https URL>` saves the host. Changing the endpoint clears the selected
  space and the stored credential; `stateplane config show` prints the endpoint, selected space and token store, never
  the token.
- **Credentials.** `auth login --token-stdin` checks the token with `GET /v1/auth/session` before saving it;
  `auth import --token-stdin --store file` saves it without checking, for offline bootstrap. `--store keychain` (the
  default and only on Linux, through Secret Service and `secret-tool`; elsewhere it fails with `KEYCHAIN_UNAVAILABLE`)
  or `--store file` (the default on macOS and Windows: a mode-0600 file in the private config directory, or a file
  restricted by ACL on Windows). On Linux without Secret Service, pass `--store file` explicitly. `auth logout` removes every
  stored credential. Keep tokens out of command arguments.
- **Environment.** `STATEPLANE_TOKEN` supplies a token for one process; it overrides the stored credential and is never
  written to the config. `STATEPLANE_CONFIG_DIR` moves the config directory (default `$XDG_CONFIG_HOME/stateplane`, or
  `~/.config/stateplane`).

## Documentation

- [HTTP and CLI v1](https://github.com/21nCo/stateplane/blob/main/docs/http-cli.md): install, configuration,
  credentials, worked examples, paging and recovery rules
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

Both packages install a `stateplane` command, so install only one of them globally: if you installed `@stateplane/cli`
globally before, run `npm uninstall --global @stateplane/cli` first.

## Licence

MIT. See [LICENSE](https://github.com/21nCo/stateplane/blob/HEAD/packages/stateplane/LICENSE). The Stateplane application and server are licensed separately under the AGPL-3.0; see the [repository README](https://github.com/21nCo/stateplane#licence).
