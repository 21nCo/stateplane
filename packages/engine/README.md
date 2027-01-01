# @stateplane/engine

This package holds the record rules and the storage contract they run on.

**Status: no service calls this package yet.** The running service decides with the
rules in [`@stateplane/postgres`](../postgres), so change a rule there to change what callers get.
Where the two disagree, Postgres is right. One difference is on purpose: a record or a claim at the
largest safe revision (2^53 - 1) takes no further revision here and fails with `CONFLICT`. A claim can
still be deleted, because that needs no new revision.

Hosts supply an `EngineStore`, a verified credential and its current space admission, and
the engine validates and decides. Before a store is used it must pass every scenario in
`conformanceScenarios` of `@stateplane/testing` against its actual authority. So far
only the in-memory store runs them. They use one collection and its owner, so they do not show
that a retry whose receipt belongs to another collection needs the grant there as well. A store
has to test that itself.

The repository has a second model in memory, [`test/reference.js`](../../test/reference.js):
it checks the written v1 contract synchronously, without transactions, a clock or filters,
so it cannot run these scenarios, and for a store the scenarios count.

Start with [the port](src/port.ts) and [the data types](src/types.ts).
A transaction covers one space and every collection needed by the operation.
Mutations of one transaction run one after the other, and a failed one rolls back all of it.
The engine authorizes the requested scopes, reserves the receipt identity and
checks for replay before reading the current version. For a new record change
it calls `compareAndSet`, `reserveKeys` and `appendFacts` in that transaction.
Only after the outer commit succeeds may it read the resulting receipt.
An uncertain commit requires recovery using the same identity and payload.

Claims preserve attributed revisions. Accepting a claim records a review only.
Hosts supply placement, credential freshness, delivery and blob storage. The
storage contract has no dependency on a specific database, transport or job runner.
