# @stateplane/cli

The Stateplane command line. Stateplane is 21n's shared state service for all your agents: a generic owned-state
service with a versioned v1 logical contract, built in [21nCo/stateplane](https://github.com/21nCo/stateplane). The
`stateplane` package runs this CLI as `npx stateplane`, at the same version; its README is the full product README.

```sh
npx stateplane help              # through the stateplane package, which runs this one
npm install --global @stateplane/cli
```

Tokens are kept in the OS keychain (Linux only, through Secret Service) or a private file; `STATEPLANE_TOKEN` supplies one for a single process.
The package root also exports `runCli` and `StateplaneHttpClient` for scripts. It has no runtime dependencies.
Requires Node.js 22.13 or newer. Docs: [HTTP and CLI v1](https://github.com/21nCo/stateplane/blob/main/docs/http-cli.md).

## Commands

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

## Licence

MIT. See [LICENSE](https://github.com/21nCo/stateplane/blob/HEAD/packages/cli/LICENSE). The Stateplane application and server are licensed separately under the AGPL-3.0; see the [repository README](https://github.com/21nCo/stateplane#licence).
