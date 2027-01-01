<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://cdn.21n.org/stateplane/social/v1/github/banner-dark.png">
  <img src="https://cdn.21n.org/stateplane/social/v1/github/banner-light.png" alt="Stateplane: Shared state for all your agents" width="100%">
</picture>

# Stateplane foundation

STA-4's [regional topology, provider budget and provisioning runbook](docs/regional-topology.md) define isolated development and production cells and a disposable Cloudflare-to-Postgres qualification path. Generated configs live under ignored `.data/`; no production route or database is inferred from a local build.

Stateplane is a generic owned-state service under construction. [The v1 logical contract](contracts/v1.md) is normative; this checkout supplies a Cloudflare/SvelteKit foundation, package boundaries, a fixed read-model schema, qualification probes, the [transactional Postgres authority](docs/postgres-authority.md), [owned-space identity and regional policy services](docs/owned-spaces.md), [HTTP/CLI v1 transport](docs/http-cli.md), [remote MCP](docs/mcp.md), the [owner UI](docs/ui.md) and the [durable outbox](docs/durable-outbox.md). The `/api/health` route reports `scaffold`, not operational state readiness.

## Fresh checkout

Use Node 22.13+ (below 25), pnpm 11.9.0, and Docker with Compose. These versions follow the verified local Skillplane workspace conventions; this repository has its own lockfile, database volume, R2 binding, and secrets. Do not copy Skillplane environment files or resource IDs.

```sh
corepack enable
pnpm install --frozen-lockfile
pnpm check
pnpm db:up
pnpm db:migrate
pnpm exec playwright install chromium
pnpm test:e2e
```

`pnpm check` runs lint and boundary checks, typecheck, the STA-2 contract fixture suite, focused published package tests, builds, isolated packed-package consumer, and both Worker dry-runs. The package probe bundles production packages into a Worker; the Node-only McpFn testing package is excluded. CI installs Chromium with system dependencies. Use `pnpm db:down` after local testing; it retains the disposable database volume and local credential for the next run.

Local Worker/R2 development: `pnpm dev:worker`. Wrangler persists its local emulated R2 state in `.data/wrangler/app`. The local binding is `ORIGINALS` and its bucket name is `stateplane-originals-local`; no Cloudflare account or shared R2 resource is used by `wrangler dev`. `pnpm --filter @stateplane/app dev` runs Vite without Worker bindings for UI work. A remote Cloudflare Preview, Hyperdrive, and a real regional R2 bucket are later acceptance boundaries, not results of local development.

The pinned Wrangler supports Worker Previews. Its `previews` block binds `ORIGINALS` to `stateplane-originals-preview`, separate from the local bucket. The exact-head reviewer must provision an isolated R2 bucket with that name before `wrangler preview`, inspect the Preview binding and UI/health response, then delete the Preview and bucket. A Worker dry-run is only a bundle check.

The isolated Postgres service binds only `127.0.0.1:55432` and uses the `stateplane` database. `pnpm db:up` publishes a random local password atomically in ignored `.data/local-db-password` (mode 0600); Compose reads it through a local file mount and `pnpm db:migrate` reads the same file. Keep it while the Compose volume exists, or remove the volume and password together before a fresh bootstrap. For a disposable external database, export `DATABASE_URL` in your private process environment before `pnpm db:migrate`. If storing it in `.env.local`, load it explicitly with `set -a; . ./.env.local; set +a`; the migration command does not read env files itself. External URLs require `sslmode=verify-full` and a trusted server certificate; set `PGSSLROOTCERT` to a private CA file when needed. URL query options are limited to `sslmode` and `application_name` so they cannot override the effective host or TLS policy. `.env.local` and `.env.*.local` are ignored. Migrations run under a transaction and advisory lock; applied files must be an unchanged prefix of the numerically sorted directory, so late insertion, removal, and edits fail before new SQL runs. Migration 001 installs pgvector, 002 installs authority tables, 003 protects accepted facts, 004 adds exact UTC instant ordering, 005 removes the redundant time index, 006 gives scoped outbox claims due-time ordering, 007–008 add transient receipt reservations, and 009 consolidates their bounded lock probes into one invoker-rights routine; hosted acceptance must use a pgvector-capable image. For an upgrade with a populated outbox and pending 005 or 006, stop and drain claim workers and writers before running the migrator with `STATEPLANE_POPULATED_INDEX_UPGRADE=drained`; the default refuses the upgrade after excluding in-flight writers. See [the authority migration notes](docs/postgres-authority.md) for the lock evidence and recovery procedure. Run `pnpm test:postgres`, `pnpm db:index-race-smoke` and `pnpm db:restore-smoke` against the disposable local database to verify transactions, the concurrent migration guard and a populated restore. The port and connection timeout are local bootstrap choices, not service limits or recovery promises.

## Package ownership

The application-level Drive search option `ignoreCase` folds ASCII letters A–Z only in both literal and regex mode.

| Path | Responsibility |
| --- | --- |
| `packages/contracts` | Public generic IDs, capabilities and envelopes; browser-safe |
| `packages/application` | Service ports and policy boundary |
| `packages/postgres`, `migrations` | Transactional record authority, space directory, cell grants and erasure SQL |
| `packages/auth` | AuthFn bearer/cookie verification and agent-key lifecycle; space grants remain Stateplane-owned |
| `packages/storage`, `packages/retrieval`, `packages/workers` | Originals, the embedding and candidate ports, registry, chunker and rank fusion, and durable projection work ports |
| `packages/api`, `packages/mcp`, `packages/cli` | Transport boundaries that must call the same services |
| `packages/read-model` | Fixed read-only DataFn resource declaration |
| `packages/testing`, `test` | Generic fixtures, package qualification and consumer checks |
| `app` | SvelteKit owner UI over the shared `/v1` handler and Cloudflare HTTP entry point |

`scripts/check-boundaries.mjs` enforces the package dependency graph and keeps browser sources from importing server packages. The packed external consumer checks exports and TypeScript declarations independently of pnpm workspace links. Space, identity and routing services now have package implementations; the HTTP adapter, installable CLI and [remote MCP endpoint](docs/mcp.md) expose their implemented authority operations through the same services. Durable projection delivery is implemented in [the outbox](docs/durable-outbox.md); the [evidence storage schema](docs/evidence-storage.md) exists with source, original, upload, text extraction, claim, link, deletion and retention services, which HTTP, the CLI and MCP [expose](docs/evidence-storage.md#transports-sta-37) through the same services; the [retrieval projection storage](docs/retrieval-projections.md) exists, evidence writes enqueue projection work, and the jobs Worker chunks and projects configured record, source and claim content into it, embedding through an interchangeable port once a qualified provider is configured (its registry is empty until then, so vector generations stay pending and degraded); an application-level [hybrid search](docs/retrieval-projections.md#hybrid-search-sta-46) rereads and reauthorizes every hit at authority, and application-level [context bundles](docs/retrieval-projections.md#context-bundles-sta-47) quote those hits as cited, budgeted, untrusted excerpts; HTTP, the CLI and MCP [expose](docs/retrieval-projections.md#transports-sta-49) search, bundles and owner-only projection status through the same services, and their relevance, filter recall, latency, plans and load are [measured](docs/retrieval-projections.md#relevance-evaluation-and-measurements-sta-49), not guaranteed; bounded [interactive aggregations](docs/analysis-aggregations.md) and [snapshot export and aggregate jobs](docs/analysis-jobs.md) run on analytical capacity apart from interactive reads, with [measured limits](docs/analysis-measurements.md#limits), and HTTP, the CLI and MCP [expose](docs/analysis-jobs.md#transports-sta-61) them through the same services; an owner [exports a whole space](docs/portability-export.md) as of one boundary in an open, versioned format whose manifest digest verifies every part (format schema and migration 052 now; application service and jobs Worker with STA-77; transports follow). See [package qualification](docs/package-qualification.md) for version evidence and upstream dependencies.

Cloudflare's [SvelteKit Worker guide](https://developers.cloudflare.com/workers/framework-guides/web-apps/sveltekit/) documents the adapter and generated Worker entry; its [Wrangler bundling guide](https://developers.cloudflare.com/workers/wrangler/bundling/) documents `deploy --dry-run` as a bundle inspection step. A successful dry-run does not establish deployed behavior.

## Publishing to npm

Two packages are public: `@stateplane/cli` (`packages/cli`) and `stateplane` (`packages/stateplane`), the front door whose `stateplane` command runs the CLI. Both are released together at one version; `test/release-targets.test.js` fails when the versions differ. Release by pushing a tag `<slug>-v<version>` (slugs in `release-packages.json`), CLI first, then the front door once the CLI's run has published:

```sh
git tag stateplane-cli-v0.1.2 && git push origin stateplane-cli-v0.1.2
git tag stateplane-v0.1.2 && git push origin stateplane-v0.1.2
```

The `stateplane` package's README, its npm page, is Stateplane's full README (what it is, install, CLI usage, configuration and docs), with `@stateplane/cli` listed only in a short Packages section near the end; its command section matches the CLI README's word for word, and `test/front-door-readme.test.js` checks that and that it names every command the CLI accepts. A README change reaches npm only with a release of both packages.

0.1.1 is the first release on npm: the release build of 0.1.0 failed in CI and was never published. The **Publish tagged package** workflow (`.github/workflows/publish-tag.yml`) checks that the tag matches the package's exact version, builds the package and the workspace packages it needs, packs it with pnpm, installs the tarball in a clean project and runs `stateplane help`, then publishes it from a separate job through npm trusted publishing (GitHub Actions OIDC). It has no npm token. The `stateplane` run first checks that `@stateplane/cli` is on npm at the same version. Each package's trusted publisher on npmjs.com is GitHub Actions, organization `21nCo`, repository `stateplane`, workflow `publish-tag.yml`, no environment, with **Allow npm publish** on. npm expires a new trusted publisher that has not completed a publish within 2 days, so push the tag soon after adding it. npm can only attach a trusted publisher to a package that already exists: a package's first release needs a maintainer to claim the name with a `0.0.0` placeholder (a `package.json` with only `name` and `version`, `npm publish --access public` with 2FA) and deprecate that placeholder after the release. Never hand-publish a real version. Prerelease versions publish under the `next` dist-tag. A failed run can be retried with the workflow's manual dispatch on the existing tag (`gh workflow run publish-tag.yml --ref <tag> -f release_tag=<tag>`).

## Licence

- **Application and server** (everything in this repository except the packages listed below): [GNU AGPL-3.0](LICENSE). Copyright (c) 2026 21n, except third-party files, which keep their own licences and notices.
- **The packages listed under [MIT packages](#mit-packages):** MIT, each with its own `LICENSE` file.
- **Commercial licence:** if the AGPL does not suit how you want to use or host Stateplane, a commercial licence is available on request. Write to hello@21n.co.

### MIT packages

- `stateplane` and `@stateplane/cli` (`packages/stateplane`, `packages/cli`): the CLI, published to npm.
- `@stateplane/contracts` (`packages/contracts`): a workspace package bundled into the CLI (not published on its own).
