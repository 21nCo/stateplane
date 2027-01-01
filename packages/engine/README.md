# @stateplane/engine

This MIT package holds the record rules and the storage contract they run on.
Hosts supply an `EngineStore`, a verified credential and its current space admission.
The engine owns validation and decisions. Every adapter must pass the asynchronous
scenarios in `@stateplane/testing` against its actual authority.

Start with [the port](src/port.ts) and [the data types](src/types.ts).
A transaction covers one space and every collection needed by the operation.
The engine authorizes the requested scopes, reserves the receipt identity and
checks for replay before reading the current version. For a new record change
it calls `compareAndSet`, `reserveKeys` and `appendFacts` in that transaction.
Only after the outer commit succeeds may it read the resulting receipt.
An uncertain commit requires recovery using the same identity and payload.

Claims preserve attributed revisions. Accepting a claim records a review only.
Hosts supply placement, credential freshness, delivery and blob storage. The
storage contract has no dependency on a specific database, transport or job runner.
