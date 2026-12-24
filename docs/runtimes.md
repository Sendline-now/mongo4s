# Runtimes

[← back to the README](../README.md) · [all guides](README.md)

`mongo4s-core` has no effect library in it. Each runtime module provides two instances, brought in with one import:

* `given Effect[F]`: sequencing, failure, and a finalizer that sees how the action ended;
* `given RsBridge[F, S]`: turns the driver's Reactive-Streams `Publisher` into `F` or `S`.

| Module | Effect | Stream | Import | Notes |
| --- | --- | --- | --- | --- |
| `mongo4s-cats` | any `F` with `cats.effect.kernel.Async` | `fs2.Stream` | `mongo4s.cats.CatsInstances.given` | |
| `mongo4s-zio` | `zio.Task` | `zio.stream.ZStream` | `mongo4s.zio.ZioInstances.given` | via `zio-interop-reactivestreams` |
| `mongo4s-kyo` | `A < (Async & Abort[Throwable])` | `kyo.Stream` | `mongo4s.kyo.KyoInstances.given` | via `kyo-reactive-streams`; needs JDK 25 |
| `mongo4s-rapid` | `rapid.Task` | `rapid.Stream` | `mongo4s.rapid.RapidInstances.given` | |

Each module also has type aliases for its stream: `CatsStream[F]`, `ZioStream`, `KStream` (with `KIO` for the
effect) and `RapidStream`.

* [Acquiring the client](#acquiring-the-client)
* [How the runtimes differ](#how-the-runtimes-differ)
* [What counts as an error](#what-counts-as-an-error)
* [Bridge configuration](#bridge-configuration)
* [A runtime of your own](#a-runtime-of-your-own)

## Acquiring the client

`MongoClient.fromClient`/`fromSettings`/`fromConnectionString` return a bare `F[MongoClient[F, S]]`, and you call
`.close` yourself. Every runtime module also ships `MongoClientResource` with the same constructor names, wrapped in
that runtime's own resource idiom:

```scala
// cats — cats.effect.Resource
import mongo4s.cats.MongoClientResource

MongoClientResource.fromConnectionString[IO]("mongodb://localhost:27017").use { client =>
  // logic
}
```

```scala
// zio — ZIO.acquireRelease, released when the enclosing ZIO.scoped block exits
import mongo4s.zio.MongoClientResource

ZIO.scoped:
  for
    client <- MongoClientResource.fromConnectionString("mongodb://localhost:27017")
    ...
  yield ()
```

```scala
// kyo — Scope.acquireRelease, released by Scope.run
import mongo4s.kyo.MongoClientResource

Scope.run:
  for
    client <- MongoClientResource.fromConnectionString("mongodb://localhost:27017")
    ...
  yield ()
```

```scala
// rapid has no Resource/Scope type — Task.guarantee is its only finalizer primitive, attached to an
// already-known computation — so this is bracket-shaped (a `use` callback) instead of a composable value
import mongo4s.rapid.MongoClientResource

MongoClientResource.fromConnectionString("mongodb://localhost:27017") { client =>
  // logic
}
```

The other constructors (settings, an existing driver client, TLS) are in [Connecting](connecting.md).

## How the runtimes differ

The database API is the same on all four. These are the differences a user can see:

| | `cats` | `zio` | `kyo` | `rapid` |
| --- | --- | --- | --- | --- |
| A cancelled transaction | rolled back | rolled back | rolled back | left to the server's timeout |
| `Effect.monotonic` | the runtime's clock | the runtime's clock | `System.nanoTime` | `System.nanoTime` |
| `race` waits for the loser's finalizers | yes | yes | no | no |
| `RsBridgeConfig.bufferSize` applies to `all` | no | no | no | yes |
| `MongoClientResource.reachability` | yes | no | no | no |

* **Transactions.** See [Commit, rollback and cancellation](transactions.md#commit-rollback-and-cancellation).
* **Clocks.** `Effect` has `monotonic` and `sleep`, the pause between transaction retries, with defaults a runtime may
  override. All four backends sleep on the runtime's scheduler, not on a blocked thread. On `kyo` and `rapid`,
  `monotonic` keeps the default, which a test clock of theirs does not move.
* **`race`** matters for [`Leases.hold`](counters-and-leases.md#holding-a-lease-around-a-job): on `kyo` and `rapid` an
  interrupted job is not waited for, and `rapid` interrupts a thread.
* **Interrupting a stream** stops it at once and closes its cursor on the server, on all four.
* **`mongo4s-kyo`** sits outside the binary-compatibility promise while kyo is on a release candidate.

## What counts as an error

The four agree on what an error is. A function passed to `map` or `flatMap` that throws, and a `suspend` whose body
throws, fail the effect, so `attempt` sees it.

On `zio` that means a throw is a failure and not a defect. A defect, a `ZIO.die` of your own, is never recovered by
`attempt` or `handleErrorWith`. It rolls back a transaction on its way out, since a finalizer sees it as `Errored`,
and leaves `withTransaction` still a defect.

## Bridge configuration

`RsBridgeConfig` controls how a driver `Publisher` becomes your `F` and `S`. A `given` of your own overrides the
default wherever an `RsBridge` is summoned:

```scala
import mongo4s.RsBridgeConfig

given RsBridgeConfig = RsBridgeConfig.default
  .withBufferSize(512)        // how many documents a streaming read asks the driver for at a time
  .withTimeout(5.seconds)     // per non-streaming operation; unset by default
  .withStrictSingleResult     // fail on a second result instead of taking the first
```

| Setting | Default | What it does |
| --- | --- | --- |
| `bufferSize` | 256 | how many documents a stream asks the driver for first |
| `maxBufferSize` | 4,096 | what that grows to, which bounds memory against a fast cursor |
| `timeout` | none | a backstop for a cursor that stops signalling entirely |
| `strictSingleResult` | off, matching the driver | fails when an operation that expects one result gets a second |

**`bufferSize` and `maxBufferSize`.**

* A stream asks the driver for `bufferSize` documents, then for twice as many each time it has handed the last lot
  on, up to `maxBufferSize`: 256, 512, 1,024, 2,048, and 4,096 from there. The driver makes one round trip to the
  server for each request, so a long read makes few of them, and a stream read for its first documents costs one
  small batch. No more than `maxBufferSize` documents wait between the driver and your stream.
* `withBufferSize(n)` holds a stream to `n` documents at a time. `withBufferSize(n, growingTo = m)` sets both ends.
* A query's own [`batchSize`](queries.md) decides the round trips instead: the driver then fetches that many at a
  time, whatever the stream asks for.
* Change streams and tailable cursors do not grow. They ask for `bufferSize` at a time, and for one on `cats`.
* On `cats`, `zio` and `kyo` neither setting applies to `all`, which asks for everything by definition. `rapid` reads
  `all` through the same buffered source as a stream, so they apply there.
* On `cats`, `bufferSize` is also how many documents a stream gathers before it emits the first. fs2 hands a
  `Publisher`'s elements on in chunks of that size. With the default of 256, `find().stream.take(1)` reads 256
  documents, or the whole result if smaller, before it answers.
* A stream read for its first few elements, or processed one document at a time as they arrive, wants a smaller
  `bufferSize`.

**`timeout`.** The driver has its own timeouts; this is a backstop. Streams are deliberately excluded, since a change
stream that sits idle is working, not stuck. A timeout of zero or less is refused. `withoutTimeout` clears it. For a
limit on a whole operation, see [`withTimeout`](connecting.md#timeouts).

**`strictSingleResult`.** Operations that expect at most one document read two, not the whole cursor: enough to
notice a second result under `strictSingleResult`, and no more. `find(...).first` asks the server for a single batch
of one document and `AggregateQuery.first` pushes a `$limit`, so the server sends one document and
`strictSingleResult` has nothing to catch there. It guards `distinct` and the other single-result publishers.

The bridge raises `RsBridgeError` for its own failures: `EmptyResult`, `TooManyResults` and `Timeout`.

## A runtime of your own

A backend is a `given Effect[F]` and a `given RsBridge[F, S]`. `runtime/cats` is the reference implementation, and
[CONTRIBUTING.md](../CONTRIBUTING.md#adding-a-new-runtime-backend) describes the members. Two of them ask for more
than their types say.

**`Effect.race(first, second)`** runs both at once and ends with the first to finish, a failure included. The other
is interrupted, and so are both when the race itself is cancelled from outside. Waiting for the loser's finalizers is
better but not required: `cats` and `zio` wait, `kyo` and `rapid` do not. `Leases.hold` depends on this one.

**`RsBridge.foldChunks(stream, chunkSize, initial)(step)`** takes the elements in order, at most `chunkSize` at a
time, and starts a step only after the one before it succeeded. A step that fails ends the fold with its error and
stops the stream, which closes the cursor. It may wait for a chunk to fill, so with a `chunkSize` of 1 each element
has to arrive as soon as the stream has it. That is how `WatchPositions.follow` reads a quiet change stream.

New methods added to `Effect` and `RsBridge` inside a major version carry default implementations, so an
implementation of your own keeps working across minor releases. See [COMPATIBILITY.md](../COMPATIBILITY.md).
