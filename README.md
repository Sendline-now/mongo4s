<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logos/mongo4s-dark.svg">
    <img src="logos/mongo4s-light.svg" alt="mongo4s" height="96">
  </picture>
</p>

# mongo4s

A `MongoDB` client and repository layer for `Scala 3`. It works with `cats-effect`, `ZIO`, `Kyo`, `rapid` or
`ox`, and queries are built from your case classes and checked by the compiler.

[![CI](https://github.com/sendline-now/mongo4s/actions/workflows/ci.yml/badge.svg)](https://github.com/sendline-now/mongo4s/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/now.sendline/mongo4s-core_3?color=blue)](https://central.sonatype.com/search?q=mongo4s)
[![Scala 3](https://img.shields.io/badge/Scala-3-blue)](https://www.scala-lang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

If mongo4s saves you time, a ⭐ on GitHub helps other Scala developers find it.

`mongo4s` wraps the official `mongodb-driver-reactivestreams`. The runtime and the `BSON` codec are separate modules,
each brought in with one `given` import, and `mongo4s-core` depends on neither.

## What you get

* **Typed queries.** `Field.of[User](_.age)` reads a field of your case class at compile time. Filters, updates,
  sorts, projections, indexes and aggregation stages are built from such fields. A misspelled field, a value of the
  wrong type, or an operator on the wrong kind of field (`regex` on a number, `inc` on a string) does not compile.
* **Five runtimes, one API.** `cats-effect` with `fs2`, `ZIO`, `Kyo`, `rapid` and direct-style `ox`. You get your
  runtime's own effect and stream types, and the database calls are the same on all five.
* **A codec per collection.** `derives WireCodec` reads and writes `BSON` directly, with no intermediate document tree.
  Models that already use `medeia`, `zio-bson` or `calypso` keep their codecs. There is no global codec registry, so
  several backends can be used in one process.
* **Repositories.** `BaseMongoRepository` gives a collection key lookups, batched writes, upserts and keyset paging.
  The same module has sequence counters, leases (named locks that expire) and resumable change streams.
* **Transactions.** `client.withTransaction { ... }` passes the session to every call in its body, commits, rolls
  back on failure and on cancellation, and retries the way the driver specification says.
* **Typed errors.** Every failure the driver reports arrives as a `MongoError`, so you match on
  `MongoError.DuplicateKey` and not on an error code.
* **Unit tests without a server.** `FakeMongoCollection` runs the same filters and updates in memory. What it cannot
  simulate, it refuses by name.
* **The driver stays reachable.** `underlying` on the client, the database and the collection gives you the driver
  object, and `Stage.raw`, `Filter.Raw` and `Update.Raw` carry any `BSON` the typed API does not model.

## Quick start

Add a runtime module and the repository module. This example uses `cats-effect`:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "mongo4s-cats"         % "8.0.0", // mongo4s-core, the bson-direct codecs and cats-effect
  "now.sendline" %% "mongo4s-repositories" % "8.0.0", // the CRUD repository used below
)
```

A complete application. It expects a MongoDB on `localhost:27017`:

```scala
import cats.effect.{IO, IOApp}

import mongo4s.cats.MongoClientResource
import mongo4s.{Field, PrimaryKey}
import mongo4s.bson.direct.WireCodec
import mongo4s.repositories.BaseMongoRepository

import mongo4s.cats.CatsInstances.given

final case class User(id: String, name: String, age: Int) derives WireCodec

object User:
  given PrimaryKey[User, String] = PrimaryKey.single("id")(_.id)

object Main extends IOApp.Simple:
  def run: IO[Unit] =
    MongoClientResource.fromConnectionString[IO]("mongodb://localhost:27017").use { client =>
      for
        db <- client.getDatabase("myapp")
        collection <- db.getDirectCollection[User]("users")

        users = BaseMongoRepository(collection)

        _ <- users.ensureKeyIndex // a key other than _id is unique only with its index
        _ <- users.upsert(User("1", "Alice", 30))
        alice <- users.findOne("1")
        adults <- users.findByFilter(Field.of[User, Int](_.age).gte(18))
        _ <- IO.println((alice, adults))
      yield ()
    }
```

`mongo4s` needs Scala 3.9 or newer and JDK 17 or newer (JDK 21 for `mongo4s-ox`, JDK 25
for `mongo4s-kyo`).
[Getting started](docs/getting-started.md) explains each line, and shows the same program on the other runtimes and
codecs.

## A short tour

The snippets below continue the quick start: `collection` is the `MongoCollection` of `User`, and `users` is the
repository over it. Imports are left out; [Getting started](docs/getting-started.md#where-things-live) lists the
packages.

### Filters and updates

```scala
val name = Field.of[User](_.name) // Field[User, String]
val age  = Field.of[User](_.age)  // Field[User, Int]

val adults   = age.gte(18) && name.regex("^A")
val birthday = age.inc(1)

collection.updateMany(adults, birthday)                    // IO[UpdateResult]
collection.find(adults).sort(Sort.asc(name)).limit(10).all // IO[List[User]]
```

More in [Fields and filters](docs/fields-and-filters.md), [Updates and writes](docs/updates.md) and
[Queries](docs/queries.md).

### Reading a few fields

A named tuple is the projection and the decoder in one:

```scala
collection.find(adults).selectAs[(name: String, age: Int)].all // IO[List[(name: String, age: Int)]]
```

More in [Partial reads](docs/queries.md#partial-reads).

### Repositories

```scala
users.findOne("1")                         // IO[Option[User]]
users.insertIfAbsent(User("2", "Bob", 41)) // IO[Boolean], false when the key is taken
users.updateOne("1", birthday)             // IO[UpdateResult]
users.findPage(100)                        // a page of 100 and the key to continue from
```

More in [Repositories](docs/repositories.md).

### Transactions

```scala
client.withTransaction {
  for
    _ <- users.insertOne(User("3", "Carol", 29))
    _ <- users.updateOne("1", birthday)
  yield ()
}
```

Both writes join the transaction without a session argument. Transactions need a replica set or a sharded cluster.
More in [Transactions](docs/transactions.md).

### Change streams

```scala
collection.watch().evalMap(event => IO.println((event.operationType, event.fullDocument)))
```

Every event is a typed `ChangeEvent[User]` with its resume token. More in [Change streams](docs/change-streams.md).

### Tests without a server

`mongo4s-testkit` has the same repository over an in-memory collection:

```scala
val users = FakeRepository.direct[IO, CatsStream[IO], User, String]()
```

[Testing](docs/testing.md) lists what the fake simulates and what it refuses.

## Choose a runtime

| Module | Effect | Stream | Import |
| --- | --- | --- | --- |
| `mongo4s-cats` | any `F` with `cats.effect.kernel.Async` | `fs2.Stream` | `mongo4s.cats.CatsInstances.given` |
| `mongo4s-zio` | `zio.Task` | `zio.stream.ZStream` | `mongo4s.zio.ZioInstances.given` |
| `mongo4s-kyo` | `A < (Async & Abort[Throwable])` | `kyo.Stream` | `mongo4s.kyo.KyoInstances.given` |
| `mongo4s-rapid` | `rapid.Task` | `rapid.Stream` | `mongo4s.rapid.RapidInstances.given` |
| `mongo4s-ox` | plain code inside a scope, `Ox ?=> A` | `ox.flow.Flow` | `mongo4s.ox.OxInstances.given` |

To change runtime, swap the module and the import. The database calls stay the same. The way you acquire the client
follows each runtime's own resource idiom. See [Runtimes](docs/runtimes.md).

## Choose a codec

| Module | Backend | You write |
| --- | --- | --- |
| `mongo4s-bson-direct` | `mongo4s` itself, no third-party dependency | `derives WireCodec` and `getDirectCollection` |
| `mongo4s-bson-medeia` | [medeia](https://github.com/medeia/medeia) | medeia's `derives BsonDocumentCodec` and `getCollection` |
| `mongo4s-bson-zio` | [zio-bson](https://github.com/zio/zio-bson) | a `zio.bson.BsonCodec` and `getCollection` |
| `mongo4s-bson-calypso` | [calypso](https://github.com/m2-oss/calypso) | `forProductN` codecs and `getCollection` |

`mongo4s-bson-direct` comes with `mongo4s-core`, so the default needs no extra dependency. `mongo4s-bson-cats-data`
adds codecs for `NonEmptyList` and the rest of `cats.data`. See [BSON codecs](docs/codecs.md).

## Documentation

| Guide | What it covers |
| --- | --- |
| [Getting started](docs/getting-started.md) | installing, the quick start line by line, other runtimes and codecs |
| [Connecting](docs/connecting.md) | settings, TLS from mounted files, health checks, concerns, timeouts, tracing |
| [Coming from mongo4cats](docs/coming-from-mongo4cats.md) | matching the data already stored, the calls side by side, moving one collection at a time |
| [Fields and filters](docs/fields-and-filters.md) | `Field.of`, stored paths, every filter operator, geospatial queries |
| [Updates and writes](docs/updates.md) | update operators, array elements, write options, bulk writes, write results |
| [Queries](docs/queries.md) | `find`, projections, partial reads with `selectAs`, `explain`, reading past bad documents |
| [Aggregation](docs/aggregation.md) | typed stages, accumulators, expressions, lookups, windows, `$out` and `$merge` |
| [Indexes and collections](docs/indexes-and-collections.md) | indexes, capped and time series collections, views, renaming |
| [Atlas Search](docs/atlas-search.md) | search indexes, `$search`, `$vectorSearch` |
| [Transactions](docs/transactions.md) | `withTransaction`, retries, sessions, snapshot reads |
| [Change streams](docs/change-streams.md) | `watch`, resume tokens, following a stream across restarts |
| [BSON codecs](docs/codecs.md) | `WireCodec` derivation, field naming, `Option` fields, hand-written codecs, the bridges |
| [Repositories](docs/repositories.md) | primary keys, `BaseMongoRepository`, conditional writes, keyset paging |
| [Counters and leases](docs/counters-and-leases.md) | sequences and named locks with fencing tokens |
| [Testing](docs/testing.md) | `FakeMongoCollection`, `FakeRepository` and their limits |
| [Runtimes](docs/runtimes.md) | the five backends, bridge configuration, writing a runtime of your own |
| [Errors](docs/errors.md) | `MongoError`, decoding errors, what is safe to log |

Runnable applications are in [examples/](examples/src/main/scala/mongo4s/examples), one per runtime and codec
combination. Other documents: [CHANGELOG.md](CHANGELOG.md), [COMPATIBILITY.md](COMPATIBILITY.md) (migration guides),
[DESIGN.md](DESIGN.md), [BENCHMARKS.md](BENCHMARKS.md) and [ROADMAP.md](ROADMAP.md).

## Modules

Published for `Scala 3.9 LTS` under `now.sendline`:

```scala
"now.sendline" %% "mongo4s-<module>" % "8.0.0"
```

| | Module | Notes |
| --- | --- | --- |
| core | `mongo4s-core` | `MongoClient`/`MongoDatabase`/`MongoCollection`, `Field`/`Filter`/`Update`, `PrimaryKey`, `WithId`; depends on `bson-core` + `bson-direct` only |
| bson | `mongo4s-bson-core` | `BsonEncoder`/`BsonDecoder`/`BsonDocumentCodec` — the scalar + document codec seam |
| | `mongo4s-bson-direct` | `WireCodec[A]` — derived codecs that build no intermediate document tree ("AST-free"), no third-party dependency |
| | `mongo4s-bson-cats-data` | `cats.data` (`NonEmptyList`/`Chain`/`NonEmptyVector`/`NonEmptySet`/`NonEmptyMap`/`Ior`) instances |
| | `mongo4s-bson-medeia` | bridges `medeia`'s `derives BsonDocumentCodec` |
| | `mongo4s-bson-zio` | bridges `zio-bson` (add `zio-schema-bson` yourself for the `Schema`-derived route) |
| | `mongo4s-bson-calypso` | bridges `calypso`'s `forProductN` |
| runtime | `mongo4s-cats` | `cats-effect 3` + `fs2` |
| | `mongo4s-zio` | ZIO 2 + `zio-streams` |
| | `mongo4s-kyo` | kyo 1.0.0-RC7 |
| | `mongo4s-rapid` | rapid |
| | `mongo4s-ox` | ox 1.1 |
| repositories | `mongo4s-repositories` | `BaseMongoRepository`, `Repository`, `Page`, `Counters`, `Leases`, `WatchPositions` |
| testkit | `mongo4s-testkit` | `FakeMongoCollection`, `FakeRepository`, `FakeCounters`, `FakeLeases`, `FakeWatchPositions` — in-memory doubles for unit tests |

```mermaid
flowchart LR
    app["your application"] --> repositories
    app --> core

    subgraph core["mongo4s-core"]
        CC["MongoClient · MongoDatabase · MongoCollection"]
        QQ["Field · Filter · Update · PrimaryKey"]
    end

    repositories["mongo4s-repositories<br/>BaseMongoRepository"] --> core
    RT["runtime<br/>cats-effect · ZIO · Kyo · rapid · ox"] -->|given Effect, RsBridge| core
    WC["bson-direct<br/>WireCodec (AST-free)"] -->|given WireCodec| core
    BR["bson bridges<br/>medeia · zio-bson · calypso"] -->|given BsonDocumentCodec| core
```

**Scala.** Every module is built with the same Scala version, `3.9 LTS`, and is usable from newer compilers.

**Java.** The published class files target Java 17, so every module runs on JDK 17 or newer, with two
exceptions: `mongo4s-ox` needs JDK 21, because ox does, and `mongo4s-kyo` needs JDK 25 at runtime as well as to build,
because its kyo dependency ships Java 25 class files. Building the
project itself needs JDK 25 throughout.

**MongoDB.** The integration suite runs against MongoDB 7.0, 8.2 and 9.0, and Atlas Search against the
`mongodb-atlas-local` 8.2 image. A few operations need a newer server than the driver's minimum: `$median`/`$percentile`
and the ranking accumulators need 7.0, and the client-level `bulkWrite`, a `sort` on `updateOne`/`replaceOne` and a
`hint` on `distinct` need 8.0. From 9.0 on, `dropIndex` of an index that does not exist succeeds; `FakeMongoCollection`
still refuses it, as older servers do.

## Compatibility

Binary compatibility within a major version is checked by [MiMa](https://github.com/lightbend/mima) on every build.
Methods added to a trait inside a major version carry default implementations, which the next major version may make
abstract, and deprecations get at least one minor release before removal. `mongo4s-kyo` sits outside the promise
while kyo is on a release candidate.

Since `6.0.0` the library is published under `now.sendline`; before that it was `org.mongo4s`. The package is still
`mongo4s`.

The full policy, a migration guide for every release and the Scala-version rules are in
**[COMPATIBILITY.md](COMPATIBILITY.md)**. What changed in each release is in **[CHANGELOG.md](CHANGELOG.md)**. What is
not covered yet is in **[ROADMAP.md](ROADMAP.md)**.

## Benchmarks

Reading 1,000 orders from MongoDB on cats-effect, time and memory for one read, lower is better:

| | Time | Memory |
| --- | ---: | ---: |
| Plain Java driver, a codec written by hand | 2.9 ms | 5.6 MB |
| **`mongo4s`** | **2.9 ms** | **6.4 MB** |
| mongo4cats + circe | 9.2 ms | 46.8 MB |
| mongo4cats + zio-json | 9.9 ms | 34.7 MB |

On a single document the clients are close, because most of the time is the round trip to the server.
[BENCHMARKS.md](BENCHMARKS.md) has the other operations, ZIO, [seven codecs](BENCHMARKS.md#codecs) side by side, the
[four runtimes](BENCHMARKS.md#choosing-a-runtime), and how to run it yourself.

## Design notes

Four decisions shape the library.

* **Scala 3 only** lets field selectors use macros and codecs use `derives`.
* **No global state** keeps codecs local to each collection and lets five backends coexist in one process.
* **[Transactions roll back on cancellation](docs/transactions.md#commit-rollback-and-cancellation)** on every runtime.
* **The runtimes come from [bridge4s](https://github.com/Sendline-now/bridge4s),** which the core uses for effects and
  streams.
* **`Filter` and `Update` are syntax trees**, so the same query runs against MongoDB or an in-memory buffer.

Each of those, the failure that motivated it, the sharp edges accepted along the way, and what was rejected:
**[DESIGN.md](DESIGN.md)**.

## How it compares

- **[mongo4cats](https://github.com/Kirill5k/mongo4cats)** is the closest in spirit: it is also built on the
  official Java driver, for `cats-effect` with `FS2` and for `ZIO`, and it runs on Scala 2.12 and 2.13 as well as
  Scala 3. If you are not on Scala 3, use it. `mongo4s` adds `Kyo`, `rapid` and `ox`, an AST-free codec
  path, counters and leases, and an in-memory `FakeMongoCollection` for unit tests where `mongo4cats` starts an embedded
  MongoDB. The guide [Coming from mongo4cats](docs/coming-from-mongo4cats.md) shows how to move.
- **[ReactiveMongo](https://github.com/ReactiveMongo/ReactiveMongo)** is its own non-blocking driver, built on
  `Future`, with a Play module. `mongo4s` wraps the official driver instead, so a new server feature arrives with the
  driver.
- **The [official Scala driver](https://www.mongodb.com/docs/languages/scala/)** gives you `Observable`s and no effect
  type. `mongo4s` is the layer you would otherwise write on top of it: typed fields, filters and updates,
  repositories, and your runtime's own types.

## Adopters

- [Sendline](https://sendline.now)

Using mongo4s in production? Open a pull request adding your company to this list.

## Contributing

Questions and ideas go to [Discussions](https://github.com/Sendline-now/mongo4s/discussions), bugs to
[Issues](https://github.com/Sendline-now/mongo4s/issues). PRs are welcome. See
[CONTRIBUTING.md](CONTRIBUTING.md) for how to build the project, run its tests, and where to make changes for
common kinds of contributions. This project follows the [Contributor Covenant](CODE_OF_CONDUCT.md); please
report security issues per [SECURITY.md](SECURITY.md) rather than in a public issue.

## License

Apache 2.0 — see [LICENSE](LICENSE).
