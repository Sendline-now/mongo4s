# Coming from mongo4cats

[← back to the README](../README.md) · [all guides](README.md)

Both libraries wrap the same official Java driver, so a service can use them side by side on one connection pool and
move a collection at a time:

```scala
import mongo4s.MongoClient
import mongo4s.cats.CatsStream
import mongo4s.cats.CatsInstances.given

mongo4cats.client.MongoClient.fromConnectionString[IO](uri).use { old =>
  for
    client   <- MongoClient.fromClient[IO, CatsStream[IO]](old.underlying) // the same pool; the outer Resource closes it
    db       <- client.getDatabase("myapp")
    accounts <- db.getDirectCollection[Account]("accounts")
    ...
  yield ()
}
```

The calls are easy to translate. The part that needs care is the data already stored: a codec with default settings
does not write everything the way circe did. Read [The stored data](#the-stored-data) before anything else.

This page was checked against `mongo4cats` 0.8.0 and its circe module.

* [Side by side](#side-by-side)
* [Before you start](#before-you-start)
* [One collection at a time](#one-collection-at-a-time)
* [The stored data](#the-stored-data)
* [The calls](#the-calls)
* [What behaves differently](#what-behaves-differently)
* [Transactions](#transactions)
* [Tests](#tests)

## Side by side

The same small program over a collection of orders, in both libraries.

### The model

The codec is derived in both. `mongo4s` adds a value for each field, and the queries below use them in place of strings:

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
final case class Order(
    _id: ObjectId,
    customer: String,
    status: String,
    total: Int,
) derives Codec.AsObject

given MongoCodecProvider[Order] =
  deriveCirceCodecProvider[Order]
```

</td><td valign="top">

```scala mongo4s
final case class Order(
    _id: ObjectId,
    customer: String,
    status: String,
    total: Int,
) derives WireCodec

val id       = Field.of[Order](_._id)
val customer = Field.of[Order](_.customer)
val status   = Field.of[Order](_.status)
val total    = Field.of[Order](_.total)
```

</td></tr>
</table>

### Connecting

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
MongoClient
  .fromConnectionString[IO](uri)
  .use { client =>
    for
      db     <- client.getDatabase("shop")
      orders <-
        db.getCollectionWithCodec[Order]("orders")
      _      <- program(orders)
    yield ()
  }
```

</td><td valign="top">

```scala mongo4s
MongoClientResource
  .fromConnectionString[IO](uri)
  .use { client =>
    for
      db     <- client.getDatabase("shop")
      orders <-
        db.getDirectCollection[Order]("orders")
      _      <- program(orders)
    yield ()
  }
```

</td></tr>
</table>

### Index and insert

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
orders.createIndex(
  Index.ascending("customer").descending("total")
) *>
  orders.insertOne(order)
```

</td><td valign="top">

```scala mongo4s
orders.createIndex(
  Index.ascending(customer).descending(total)
) *>
  orders.insertOne(order)
```

</td></tr>
</table>

### Find

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
orders
  .find(
    Filter.eq("status", "paid") &&
      Filter.gte("total", 100)
  )
  .sortByDesc("total")
  .limit(10)
  .all
```

</td><td valign="top">

```scala mongo4s
orders
  .find(
    status.equalTo("paid") &&
      total.gte(100)
  )
  .sort(Sort.desc(total))
  .limit(10)
  .all
```

</td></tr>
</table>

### Update

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
orders.updateOne(
  Filter.eq("_id", orderId),
  Update.set("status", "shipped").inc("total", 5)
)
```

</td><td valign="top">

```scala mongo4s
orders.updateOne(
  id.equalTo(orderId),
  status.set("shipped").and(total.inc(5)),
)
```

</td></tr>
</table>

To get the changed document back, `mongo4cats` needs an option. In `mongo4s` it is the default:

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
orders.findOneAndUpdate(
  Filter.eq("_id", orderId),
  Update.set("status", "delivered"),
  FindOneAndUpdateOptions(
    returnDocument = ReturnDocument.AFTER
  )
)
```

</td><td valign="top">

```scala mongo4s
orders.findOneAndUpdate(
  id.equalTo(orderId),
  status.set("delivered"),
)
```

</td></tr>
</table>

### Aggregate

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
final case class Spent(_id: String, total: Int)
    derives Codec.AsObject

given MongoCodecProvider[Spent] =
  deriveCirceCodecProvider[Spent]

orders
  .aggregateWithCodec[Spent](
    Aggregate
      .matchBy(Filter.eq("status", "paid"))
      .group(
        "$customer",
        Accumulator.sum("total", "$total")
      )
      .sort(Sort.desc("total"))
  )
  .all
```

</td><td valign="top">

```scala mongo4s
final case class Spent(_id: String, total: Int)
    derives WireCodec

orders
  .aggregateDirect[Spent](
    Seq(
      Stage.matching(status.equalTo("paid")),
      Stage.groupBy(customer)(
        "total" -> Accumulator.sum(total)
      ),
      Stage.sortBy(Sort.desc(total)),
    )
  )
  .all
```

</td></tr>
</table>

### Watch

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
orders.watch
  .fullDocument(FullDocument.UPDATE_LOOKUP)
  .stream
  .map(change => change.fullDocument)
```

</td><td valign="top">

```scala mongo4s
orders
  .watch()
  .map(change => change.fullDocument)
```

</td></tr>
</table>

[`Mongo4catsSideBySideSpec`](../benchmarks/src/test/scala/mongo4s/benchmarks/Mongo4catsSideBySideSpec.scala) compiles
both programs, with their imports, and checks that this page shows the same code.

## Before you start

Stay with `mongo4cats` if one of these is a requirement:

* **Scala 2.** `mongo4s` needs Scala 3.9 or newer, and JDK 17 or newer.
* **Models encoded through circe or zio-json.** `mongo4s` has no JSON bridge. A codec is a `WireCodec`, or comes from
  `medeia`, `zio-bson` or `calypso`.
* **A dynamic `Document` type.** Untyped documents are the driver's own `BsonDocument` here.

GridFS is in neither library. The driver's `GridFSBuckets` works over `client.underlying` in both.

## One collection at a time

1. Give `mongo4s` the driver client `mongo4cats` already holds, as above. `MongoClient.fromClient` does not close it
   unless you call `close`. Do not use `MongoClientResource.fromClient` here: it closes the client when released.
2. Pick a collection and derive a `WireCodec` that matches [what is stored](#the-stored-data).
3. Read real documents through the new codec before writing any. `attempting` shows what does not decode without
   failing the read:

   ```scala
   accounts.find().attempting.stream.collect { case Left(error) => error }
   ```

4. Move the calls, and release. Other instances may still run the old code: with the settings below each library reads
   what the other wrote.
5. When the last collection has moved, build the client with `MongoClientResource` and drop the dependency.

On ZIO the steps are the same: `ZMongoClient` has `underlying` too, and the givens are in `mongo4s.zio.ZioInstances`.

## The stored data

This is a model that `mongo4cats` stored through `deriveCirceCodecProvider`, with the settings that make a `WireCodec`
read and write the same documents:

```scala
import mongo4s.bson.BsonEncoder
import mongo4s.bson.direct.{ScalarWireCodec, WireCodec, WireCodecConfig}

given WireCodecConfig            = WireCodecConfig.Default.withWrappedCases(true)
given ScalarWireCodec[UUID]      = ScalarWireCodec.uuidAsBinary
given BsonEncoder[UUID]          = ScalarWireCodec.uuidAsBinary.toBsonEncoder
given ScalarWireCodec[LocalDate] = ScalarWireCodec.localDateAsDate()

final case class Account(_id: ObjectId, token: UUID, birthday: LocalDate, nickname: Option[String], payment: Payment)
    derives WireCodec

sealed trait Payment derives WireCodec
final case class Card(last4: String)   extends Payment
final case class Cash(currency: String) extends Payment
```

The givens have to be in scope where the codec is derived. Take only the lines your model needs:

| Type | `mongo4cats` with circe | `mongo4s` by default | To match |
| --- | --- | --- | --- |
| `UUID` | binary, subtype 4 | a string; reads both | the two `uuidAsBinary` givens |
| `LocalDate` | a date, midnight UTC | no codec, does not compile | `ScalarWireCodec.localDateAsDate()` |
| `Option`, when `None` | `null` | the field is left out; reads both | `withOmitNoneFields(false)`, if you need the `null` |
| `Long` | `Int32` when it fits | always `Int64`; reads both | nothing |
| `Instant`, `ObjectId`, `BigDecimal`, `Double`, `Array[Byte]` | the BSON type | the same | nothing |
| `LocalDateTime`, `OffsetDateTime`, `Duration` | an ISO string | no codec, does not compile | `ScalarWireCodec[String].iemap` |
| `BigInt` | `Decimal128` | no codec, does not compile | `ScalarWireCodec[BigDecimal].iemap` |
| sealed trait, `enum` | `{"Card": {...}}`, `{"Admin": {}}` | a `_type` field | `withWrappedCases(true)` |

**The second `UUID` line is the one to remember.** Without `BsonEncoder[UUID]` the documents are right, but a filter
sends a string and matches nothing. There is no error.

**`Instant` and `UUID` can be strings.** `mongo4cats` stores them as BSON types only if `mongo4cats.circe.given` (or
`mongo4cats.circe._`) was imported where the circe codec was derived. Without the import circe's own string is
stored. Look at a document in the shell. If it holds strings, `UUID` needs nothing, and `Instant` needs
`ScalarWireCodec.instantAsIsoString`, as both a `ScalarWireCodec` and a `BsonEncoder`.

If the circe codec was derived with a `Configuration`, these are the counterparts:

| circe | `WireCodecConfig` |
| --- | --- |
| `withDiscriminator("type")` | `withDiscriminatorField("type")`, and no `withWrappedCases` |
| `withDefaults` | `withDecodeMissingAsDefault(true)` |
| `ConfiguredEnumCodec`, an enum as a string | `withEncodeEmptyCasesAsString(true)` |
| `withSnakeCaseMemberNames` | `withFieldNaming`, see below |

The two snake cases agree on `firstName` and disagree on acronyms: `userID` is `user_id` in circe and `user_i_d` in
`WireCodecConfig.SnakeCase`. If you have such names, keep circe's function while circe is on the classpath, or list
the exceptions:

```scala
WireCodecConfig.Default.withFieldNaming(name => io.circe.derivation.renaming.snakeCase(name))
WireCodecConfig.Default.withFieldNaming(FieldNaming.overrides(Map("userID" -> "user_id"), fallback = FieldNaming.snakeCase))
```

The naming comes from the codec, so filters, updates and sorts on a `getDirectCollection` spell the fields the same
way. More on every setting is in [BSON codecs](codecs.md).

[`Mongo4catsFormatSpec`](../benchmarks/src/test/scala/mongo4s/benchmarks/Mongo4catsFormatSpec.scala) runs both
libraries over the same models and checks this section.

## The calls

A field is a selector here, not a string, so a typo or a value of the wrong type does not compile:

```scala
val name   = Field.of[User](_.name)
val age    = Field.of[User](_.age)
val visits = Field.of[User](_.visits)
```

| `mongo4cats` | `mongo4s` |
| --- | --- |
| `MongoClient.fromConnectionString[IO](uri)` | `MongoClientResource.fromConnectionString[IO](uri)` |
| `db.getCollectionWithCodec[User]("users")` | `db.getDirectCollection[User]("users")` |
| `Filter.eq("name", "Alice") && Filter.gte("age", 18)` | `name.equalTo("Alice") && age.gte(18)` |
| `find(filter).sortByDesc("age").limit(10).all` | `find(filter).sort(Sort.desc(age)).limit(10).all` |
| `find(filter).first`, `.stream` | the same |
| `count(filter)` | the same |
| `distinct[String]("name").all` | `distinct(name).all` |
| `Update.set("name", "Bob").inc("visits", 1)` | `name.set("Bob").and(visits.inc(1L))` |
| `updateOne(filter, update, UpdateOptions(upsert = true))` | `updateOne(filter, update, UpdateOptions.upsert)` |
| `createIndex(Index.ascending("name"), IndexOptions(unique = true))` | `createIndex(Index.unique(name))` |
| `aggregateWithCodec[Out](Aggregate.matchBy(f).sort(s))` | `aggregateDirect[Out](Seq(Stage.matching(f), Stage.sortBy(s)))` |
| `bulkWrite(List(WriteCommand.InsertOne(user)))` | the same |
| `watch.fullDocument(FullDocument.UPDATE_LOOKUP).stream` | `watch()` |
| `watch.resumeAfter(token).stream` | `watch(WatchOptions.resumeAfter[User](token))` |

* A nested field is a path: `Filter.eq("address.city", "Riga")` becomes `Field.of[User](_.address.city).equalTo("Riga")`.
* A field that is not in the model is `Field.stored[User, String]("legacyName")`.
* An operator with no typed form goes through `Filter.Raw(document)` or `Stage.raw(document)`.

The guides on [fields and filters](fields-and-filters.md), [updates](updates.md), [queries](queries.md) and
[aggregation](aggregation.md) have the full lists.

## What behaves differently

* **`findOneAndUpdate` and `findOneAndReplace` return the document after the change.** In `mongo4cats` the default is
  the document before it. Ask for that with `FindOneAndUpdateOptions.default[User].returningPrevious`. This one
  compiles either way, so check every call.
* **`None` in an update removes the field.** `nickname.set(None)` is an `$unset`. `nickname.setNull` stores `null`.
* **`nickname.exists` stops matching documents written with `None`**, because the field is no longer there. The same
  goes for sparse indexes. A filter for `null` matches both a missing field and a stored `null`.
* **`all` returns a `List`**, not an `Iterable`.
* **`watch()` looks the updated document up by default.** In `mongo4cats` you ask for it.
* **Errors are `MongoError`**, not the driver's exceptions: a handler for `MongoWriteException` becomes a
  match on `MongoError.DuplicateKey` or another case. See [Errors](errors.md).
* **There is no `boundedStream`.** `RsBridgeConfig` sets how much a stream asks the server for. See
  [Bridge configuration](runtimes.md#bridge-configuration).

## Transactions

In `mongo4cats` you pass the session to every call. In `mongo4s` the body has it implicitly:

<table>
<tr><th width="50%">mongo4cats</th><th width="50%">mongo4s</th></tr>
<tr><td valign="top">

```scala mongo4cats
client.transact { session =>
  orders.insertOne(session, order) *>
    archive.insertOne(session, order)
}
```

</td><td valign="top">

```scala mongo4s
client.withTransaction {
  orders.insertOne(order) *>
    archive.insertOne(order)
}
```

</td></tr>
</table>

That makes one mistake easy. A helper method that `withTransaction` calls has to take the session as
`(using Option[ClientSession])`. Without the parameter it still compiles, and its writes land outside the transaction.
Where the old code passed a session to a method, the new method needs this clause. See
[Three ways to leave the transaction by accident](transactions.md#three-ways-to-leave-the-transaction-by-accident).

While both libraries are in use, keep each transaction inside one of them.

## Tests

`mongo4cats-embedded` starts a MongoDB for the test. `mongo4s` has no counterpart to it. There are two ways to go:

* `mongo4s-testkit` keeps the collection in memory, with no server: `FakeMongoCollection.direct[IO, S, User]()`. See
  [Testing without a server](testing.md).
* For a real server, any `mongod` will do: Testcontainers, or the embedded one you already start.
