# Getting started

[← back to the README](../README.md) · [all guides](README.md)

This guide installs `mongo4s`, walks through the quick start, and shows how to change the runtime or the codec.

## Install

Pick one runtime module and add the repository module if you want the CRUD layer:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "mongo4s-cats"         % "8.0.1", // or mongo4s-zio, mongo4s-kyo, mongo4s-rapid, mongo4s-ox
  "now.sendline" %% "mongo4s-repositories" % "8.0.1", // optional: BaseMongoRepository, counters, leases
  "now.sendline" %% "mongo4s-testkit"      % "8.0.1" % Test, // optional: in-memory fakes for unit tests
)
```

A runtime module brings `mongo4s-core`, and `mongo4s-core` brings the default codec, `mongo4s-bson-direct`. Nothing
else is needed for the example below. The [module table](../README.md#modules) lists every artifact.

Requirements: Scala 3.9 or newer, and JDK 17 or newer. `mongo4s-ox` needs JDK 21 and
`mongo4s-kyo` JDK 25, because ox and kyo do.

## The quick start, line by line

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

What each part does:

* `import mongo4s.cats.CatsInstances.given` selects the runtime. It supplies the two instances every operation
  needs: `Effect[F]` and `RsBridge[F, S]`.
* `derives WireCodec` is the codec. It is derived from the case class and reads and writes `BSON` directly.
* `PrimaryKey.single("id")(_.id)` tells a repository which field identifies a `User`. A collection does not need it.
* `MongoClientResource.fromConnectionString` gives a `cats.effect.Resource`, so the client is closed when `use` ends.
* `getDirectCollection[User]` opens a collection that uses the `WireCodec`. `getCollection[User]` is the same for a
  `BsonDocumentCodec` from `medeia`, `zio-bson` or `calypso`.
* `BaseMongoRepository(collection)` adds key lookups, upserts and batched writes on top of the collection.
* `ensureKeyIndex` builds the unique index for the key. Without it, a key that is not `_id` is not unique.
* `Field.of[User, Int](_.age)` is a typed field. `Field.of[User](_.age)` is the same with the type inferred.

`BsonEncoder`/`BsonDecoder` for built-in types (`String`, `Int`, `Option`, `List`, `Vector`, `Set`, `Seq`, …) resolve
with no import. `mongo4s.bson.BsonInstances.given` is needed only when you summon one directly.

## The three handles

`MongoClient[F, S]` → `MongoDatabase[F, S]` → `MongoCollection[F, S, A]` follow the driver's own hierarchy. `F[_]` is
your effect and `S[_]` is your stream type. A shortened view of a collection:

```scala
trait MongoCollection[F[*], S[*], A]:
  def insertOne(document: A, options: InsertOneOptions = InsertOneOptions.default)(using session: Option[ClientSession] = None): F[InsertOneResult]

  def find(filter: Filter[A] = Filter.all)(using session: Option[ClientSession] = None): FindQuery[F, S, A]

  def updateOne(filter: Filter[A], update: Update[A], options: UpdateOptions = UpdateOptions.default)(using session: Option[ClientSession] = None): F[UpdateResult]

  def deleteOne(filter: Filter[A], options: DeleteOptions = DeleteOptions.default)(using session: Option[ClientSession] = None): F[DeleteResult]

  def findOneAndUpdate(filter: Filter[A], update: Update[A], options: FindOneAndUpdateOptions[A] = FindOneAndUpdateOptions.default[A])(using session: Option[ClientSession] = None): F[Option[A]]

  def aggregate[B](pipeline: Seq[Stage[A]])(using session: Option[ClientSession] = None)(using BsonDocumentDecoder[B]): AggregateQuery[F, S, B]

  def distinct[C, B](field: Field[A, C], filter: Filter[A] = Filter.all)(using session: Option[ClientSession] = None)(using DistinctOf[C, B], BsonDecoder[B]): DistinctQuery[F, S, B]

  def createIndex(index: Index[A])(using session: Option[ClientSession] = None): F[String]

  def watch(options: WatchOptions[A] = WatchOptions.default[A])(using session: Option[ClientSession] = None)(using Streamable[S, ChangeEvent[A]]): S[ChangeEvent[A]]
// count, estimatedCount, insertMany, updateMany, deleteMany, bulkWrite, createIndexes, listIndexes, dropIndex,
// dropIndexes, renameCollection, drop, ...
```

Every method that reaches the server takes an optional `ClientSession` that defaults to `None`. That covers every
method the driver has a session overload for, which leaves out `estimatedCount` and the search-index methods. You do
not see the parameter until you use [a transaction](transactions.md).

`underlying` on all three handles gives the driver object, for anything `mongo4s` does not model.

## Where things live

| Package | What is in it |
| --- | --- |
| `mongo4s` | `MongoClient`, `MongoDatabase`, `MongoCollection`, `Field`, `PrimaryKey`, `WithId`, `MongoError`, `MongoTls`, `RsBridgeConfig` |
| `mongo4s.operations` | `Filter`, `Update`, `Sort`, `Projection`, `Stage`, `Accumulator`, `Expr`, `Index`, `WriteCommand` and the options types |
| `mongo4s.operations.geometry` | `Geometry`, `GeoShape` |
| `mongo4s.results` | `UpdateResult`, `DeleteResult`, `BulkWriteResult`, `ExplainSummary` and the other results |
| `mongo4s.changestream` | `ChangeEvent`, `WatchOptions`, `Namespace` |
| `mongo4s.bson` | `BsonEncoder`, `BsonDecoder`, `BsonDocumentCodec`, `FieldNaming`, `BsonTypeName`, `BsonError`, `DecodeResult` |
| `mongo4s.bson.direct` | `WireCodec`, `ScalarWireCodec`, `WireCodecConfig`, `stored`, `notStored` |
| `mongo4s.repositories` | `BaseMongoRepository`, `Repository`, `Page`, `MongoCounters`, `MongoLeases`, `MongoWatchPositions` |
| `mongo4s.testkit` | `FakeMongoCollection`, `FakeRepository`, `FakeCounters`, `FakeLeases`, `FakeWatchPositions` |
| `mongo4s.cats`, `mongo4s.zio`, `mongo4s.kyo`, `mongo4s.rapid`, `mongo4s.ox` | `MongoClientResource` and the runtime's `given` instances |

## Another runtime

Swap `mongo4s-cats` for `mongo4s-zio`, `mongo4s-kyo`, `mongo4s-rapid` or `mongo4s-ox`, and use the matching import:
`mongo4s.zio.ZioInstances.given`, `mongo4s.kyo.KyoInstances.given`, `mongo4s.rapid.RapidInstances.given` or
`mongo4s.ox.OxInstances.given`. The database calls stay the same. Two things change: the final print, and the way you take the client.

Each runtime keeps its own resource idiom:

* `cats` gives a `Resource` to `.use`.
* `zio` gives a scoped `ZIO`, bound inside the `for` and released by `ZIO.scoped`.
* `kyo` gives a `Scope` effect, bound inside the `for` and released by `Scope.run`.
* `rapid` takes the body as a function: `MongoClientResource.fromConnectionString(uri) { client => … }`.
* `ox` gives the client itself, inside `supervised`, and closes it at the end of that scope.

[Runtimes](runtimes.md#acquiring-the-client) shows all five, and [examples/](../examples/src/main/scala/mongo4s/examples)
has one application per runtime.

## Another codec

If your model already has a codec from `medeia`, `zio-bson` or `calypso`, add the bridge module and open the
collection with `getCollection`:

| You have | Module | Import |
| --- | --- | --- |
| a `medeia` codec | `mongo4s-bson-medeia` | `mongo4s.bson.medeia.MedeiaInstances.given` |
| a `zio.bson.BsonCodec` | `mongo4s-bson-zio` | `mongo4s.bson.ziobson.ZioBsonInstances.given` |
| `calypso` codecs | `mongo4s-bson-calypso` | `mongo4s.bson.calypso.CalypsoInstances.given` |

In the quick start, replace `derives WireCodec` with that library's codec, `getDirectCollection` with `getCollection`,
and build the repository with `BaseMongoRepository.create[F, S, User, String](db, "users")`. The type arguments have to
be written out there, because `E` and `K` come from them and not from the value arguments.

[BSON codecs](codecs.md) covers all four backends.

## Examples that compile

[examples/src/main/scala/mongo4s/examples](../examples/src/main/scala/mongo4s/examples) contains:

* one application per runtime and codec combination (`cats + medeia`, `ZIO + zio-bson`, `kyo + medeia`,
  `rapid + calypso`, `ox + bson-direct`), over a shared domain model with opaque types, enums and nested case classes;
* a repository example that builds a `BaseMongoRepository` four ways against `bson-direct`;
* a sessions, transactions and typed aggregation example on `cats + medeia`;
* [`ReadmeSnippets.scala`](../examples/src/main/scala/mongo4s/examples/ReadmeSnippets.scala), which compiles most of
  the snippets in these guides, section by section. If the API moves and the docs do not, CI fails.

## Next

* [Connecting](connecting.md): settings, TLS, health checks.
* [Fields and filters](fields-and-filters.md) and [Updates and writes](updates.md): the query API.
* [Repositories](repositories.md): keys and the CRUD layer.
* [Testing](testing.md): the in-memory fakes.
