# @stateplane/cli

The Stateplane command line. Stateplane is 21n's shared state service for all your agents: a generic owned-state
service with a versioned v1 logical contract, built in [21nCo/stateplane](https://github.com/21nCo/stateplane).

The `stateplane` command talks to a Stateplane HTTP v1 host and covers `config`, `auth`, `spaces`, `collections`,
`records`, `batches`, `events`, `sources`, `uploads`, `claims`, `links`, `retrieval` and `analysis`. It prints one
JSON value on success and one JSON error on stderr on failure, and never prints a token. Tokens are kept in the OS
keychain (Linux) or a private file.

```sh
npx stateplane help              # through the stateplane package, which runs this one
npm install --global @stateplane/cli
stateplane config endpoint --url https://stateplane.example.invalid/
```

The package root also exports `runCli` and `StateplaneHttpClient` for scripts. It has no runtime dependencies.
Requires Node.js 22.13 or newer. Docs: [HTTP and CLI v1](https://github.com/21nCo/stateplane/blob/main/docs/http-cli.md).

## Versions

0.1.1 is the first release on npm: the release build of 0.1.0 failed in CI and was never published.
