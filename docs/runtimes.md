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
| `mongo4s-ox` | `Ox ?=> A` | `ox.flow.Flow` | `mongo4s.ox.OxInstances.given` | direct style; needs JDK 21 |

Each module also has type aliases for its stream: `CatsStream[F]`, `ZioStream`, `KStream` (with `KIO` for the
effect), `RapidStream` and `DirectFlow` (with `Direct` for the effect).

* [Acquiring the client](#acquiring-the-client)
* [Direct style on `ox`](#direct-style-on-ox)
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

```scala
// ox — useInScope, released when the enclosing scope has ended and its forks with it
import mongo4s.ox.MongoClientResource

supervised {
  val client = MongoClientResource.fromConnectionString("mongodb://localhost:27017")
  // logic
}
```

The other constructors (settings, an existing driver client, TLS) are in [Connecting](connecting.md).

## Direct style on `ox`

`ox` has no effect value. `F[A]` is `Direct[A]`, which is `Ox ?=> A`: code that needs a scope around it. Inside
`supervised` a call gives its result, waiting on the virtual thread, and a failure is thrown as a `MongoError`:

```scala
import ox.{par, supervised, timeout}

supervised {
  val client = MongoClientResource.fromConnectionString("mongodb://localhost:27017")
  val users  = client.getDatabase("app").getDirectCollection[User]("users")

  val (alice, adults) = par(users.find(id.equalTo("1")).first, users.find(age.gte(18)).all)

  timeout(5.seconds) {
    client.withTransaction {
      val _ = users.insertOne(User("2", "Bob", 41))
      val _ = users.updateOne(id.equalTo("1"), age.inc(1))
    }
  }

  users.find(age.gte(18)).stream.take(10).runForeach(println)
}
```

* **A call runs where it is written.** `val found = users.find(filter).all` has read the documents by the next line.
  Only streams wait: `find(...).stream` opens a cursor each time the `Flow` is run.
* **Cancellation is an interrupt.** A `timeout`, a failing sibling in `par` or the end of the scope stops the current
  operation, closes a stream's cursor and rolls a transaction back.
* **Outside a scope nothing compiles.** A method that calls the database takes `(using Ox)`, or returns `Direct[A]`.
* **Under `-Wvalue-discard`** drop a result with `val _ =`. The usual `: Unit` does not silence the compiler here.

## How the runtimes differ

The database API is the same on all five. These are the differences a user can see:

| | `cats` | `zio` | `kyo` | `rapid` | `ox` |
| --- | --- | --- | --- | --- | --- |
| `Effect.monotonic` | the runtime's clock | the runtime's clock | `System.nanoTime` | `System.nanoTime` | `System.nanoTime` |
| `MongoClientResource.reachability` | yes | no | no | no | no |

* **Clocks.** Transaction retries and leases use `monotonic` and `sleep`. On `kyo`, `rapid` and `ox` a test clock does not
  move `monotonic`.
* **Cancellation** is the same on all five: a transaction is rolled back, a stream closes its cursor on the server, and
  `race` waits for the finalizers of the side that lost.
* **`rapid` on JDK 17** notices a cancellation up to 50 ms late.
* **`mongo4s-kyo`** sits outside the binary-compatibility promise while kyo is on a release candidate.

## What counts as an error

The five agree on what an error is. A function passed to `map` or `flatMap` that throws, and a `suspend` whose body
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
* Change streams and tailable cursors do not grow. They ask for `bufferSize` at a time and hand over what has arrived.
* Neither setting applies to `all`, which asks for everything.
* `bufferSize` is also how many documents a stream gathers before it emits the first. With the default of 256,
  `find().stream.take(1)` reads 256 documents, or the whole result if smaller, before it answers. For a stream read for
  its first few documents set a smaller `bufferSize`.

**`timeout`.** The driver has its own timeouts; this is a backstop. Streams are deliberately excluded, since a change
stream that sits idle is working, not stuck. A timeout of zero or less is refused. `withoutTimeout` clears it. For a
limit on a whole operation, see [`withTimeout`](connecting.md#timeouts).

**`strictSingleResult`.** Operations that expect at most one document read two, not the whole cursor: enough to
notice a second result under `strictSingleResult`, and no more. `find(...).first` asks the server for a single batch
of one document and `AggregateQuery.first` pushes a `$limit`, so the server sends one document and
`strictSingleResult` has nothing to catch there. It guards `distinct` and the other single-result publishers.

The bridge raises `RsBridgeError` for its own failures: `EmptyResult`, `TooManyResults` and `Timeout`.

## A runtime of your own

`mongo4s.Effect` is `bridge4s.AsyncEffect`. Write an instance of it and one of `bridge4s.streams.StreamBridge[F, S]`, and
the `RsBridge[F, S]` is derived from them. The bridge4s guide
[Write an instance](https://github.com/Sendline-now/bridge4s/blob/main/docs/testing.md#write-an-instance) says what they
have to do.

An `RsBridge` of your own is still possible. Its `foldChunks(stream, chunkSize, initial)(step)` takes the elements in
order, at most `chunkSize` at a time, and starts a step only after the one before it succeeded. A step that fails ends
the fold with its error and stops the stream, which closes the cursor.

New methods added to `Effect` and `RsBridge` inside a major version carry default implementations, so an
implementation of your own keeps working across minor releases. See [COMPATIBILITY.md](../COMPATIBILITY.md).
