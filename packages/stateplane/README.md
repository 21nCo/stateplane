# stateplane

Stateplane is 21n's shared state service for all your agents: a generic owned-state service with a versioned v1
logical contract, a transactional Postgres authority, owned-space identity and regional policy, an HTTP/CLI v1
transport, remote MCP, an owner UI and a durable outbox. It is under active construction; the service runs from the
[21nCo/stateplane](https://github.com/21nCo/stateplane) repository.

This package is Stateplane's front door on npm: its `stateplane` command runs the Stateplane command line,
[`@stateplane/cli`](https://www.npmjs.com/package/@stateplane/cli), which it pins to its own version.

```sh
npx stateplane help
npx stateplane config endpoint --url https://stateplane.example.invalid/
```

`stateplane` and `@stateplane/cli` are released together, always at one version. The package has no library export;
scripts that call the CLI's client import `@stateplane/cli`. Requires Node.js 22.13 or newer. Docs:
[HTTP and CLI v1](https://github.com/21nCo/stateplane/blob/main/docs/http-cli.md).

## Versions

0.1.1 is the first release on npm: the release build of 0.1.0 failed in CI and was never published.
