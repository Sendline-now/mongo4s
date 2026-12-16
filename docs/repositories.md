# Repositories

[← back to the README](../README.md) · [all guides](README.md)

`BaseMongoRepository[F, S, E, K]` implements `Repository` over any `MongoCollection[F, S, E]`, from either codec
path. It needs one thing from you: a `PrimaryKey[E, K]`.

```scala
final case class User(id: String, name: String, age: Int) derives WireCodec

object User:
  given PrimaryKey[User, String] = PrimaryKey.of(_.id)

val users = BaseMongoRepository(collection) // collection: MongoCollection[F, S, User]

users.findOne("1")                   // F[Option[User]]
users.upsert(User("1", "Alice", 30)) // F[UpdateResult]
```

`mongo4s-repositories` is a separate module. `PrimaryKey` and `WithId` live in `mongo4s-core`, so they are available
without it.

* [Primary keys](#primary-keys)
* [Building a repository](#building-a-repository)
* [Reading](#reading)
* [Writing](#writing)
* [Conditional writes](#conditional-writes)
* [`upsertKeeping`](#upsertkeeping)
* [Batches and bulk writes](#batches-and-bulk-writes)
* [Paging](#paging)
* [The key index](#the-key-index)
* [Entities without an id field: `WithId`](#entities-without-an-id-field-withid)
* [Sessions, and extending a repository](#sessions-and-extending-a-repository)

## Primary keys

`PrimaryKey[E, K]` turns an entity into a key-based filter: a single field, a native `_id`, or a compound key.

### By selector: `PrimaryKey.of`

`PrimaryKey.of` names the key by the entity's own fields. Two or three selectors make a compound key whose type is a
plain tuple:

```scala
given PrimaryKey[User, String]                       = PrimaryKey.of(_.id)
given PrimaryKey[Link, (Provider, ProviderId)]       = PrimaryKey.of(_.provider, _.providerId)
given PrimaryKey[Link, (Provider, ProviderId, Kind)] = PrimaryKey.of(_.provider, _.providerId, _.kind)
```

* Each selector is checked the way `Field.of` checks it. It has to start from its own parameter, so `_ => other.id`
  does not compile.
* The field is spelled through the collection's naming when the key renders. A key on `userId` matches the `user_id`
  a `snakeCase` codec writes, with nothing to keep in step.
* Filters, keyset paging and `ensureKeyIndex` all spell such a key through the naming.

### By stored name: `single`, `id`, `storedId`

```scala
given PrimaryKey[User, String]   = PrimaryKey.single("id")(_.id)
given PrimaryKey[Note, ObjectId] = PrimaryKey.storedId(_.id) // keys on "_id" — see WithId
```

* `PrimaryKey.id(_.id)` is `single("id")` spelled short.
* `storedId` keys on `_id` whatever the key's type. The entity's codec has to write it there, so an entity whose codec
  writes `id` will never match.
* The names `single`, `id`, `storedId` and `make` take are **stored** names, used verbatim. The collection's
  `FieldNaming` is not applied to them. Under `snakeCase` write `"user_id"`, not `"userId"`, or use `PrimaryKey.of`.

### Compound keys as named tuples

```scala
given PrimaryKey[Order, (userId: String, seq: Int)] =
  PrimaryKey.compound(o => (userId = o.userId, seq = o.seq), FieldNaming.snakeCase)

users.findOne((userId = "u1", seq = 3))
```

* The labels are the field names. There is no second list of strings to keep in step with the extractors, and no
  arity ceiling.
* The labels are Scala identifiers. The optional `FieldNaming` spells them the way the collection stores them, so
  `userId` above is written as `user_id`.
* The order of the labels is part of the key's type. Writing them in a different order at a call site is a compile
  error, not a key assembled wrong.

### Filters from a key

Given a key in scope, `entity.primaryKeyFilter` and `entities.primaryKeysFilter` (from
`PrimaryKey.primaryKeyFilter`/`primaryKeysFilter`) are the filters on one entity's key and on several.

`PrimaryKey` is a `KeyRef`, the part of a key that knows only names and values. `eqFilter`, `inFilter`, `afterFilter`
and `keyOrder` are built on it.

* `inFilter` on a compound key produces an `$or` of `$and`s. On a single field it is a plain `$in`.
* An empty key list always produces `Filter.none`. `findMany(Nil)` and `deleteMany(Nil)` are safe no-ops; they do not
  match every document.
* A `KeyRef` of your own has to give one value for each name it declares, in that order. Otherwise building the filter
  fails, since a filter with a part missing would match other documents.

## Building a repository

Seven ways, by the codec the entity has and by who names its `_id`:

| | Codec | Entity and key | Answers |
| --- | --- | --- | --- |
| `direct(db, "users")` | `WireCodec` | yours, with a `PrimaryKey` | `F[Repository]`, typed by where it goes |
| `create[F, S, E, K](db, "users")` | `BsonDocumentCodec` | yours, with a `PrimaryKey` | `F[BaseMongoRepository]` |
| `createDirect[F, S, E, K](db, "users")` | `WireCodec` | yours, with a `PrimaryKey` | `F[BaseMongoRepository]` |
| `withoutId[F, S, E, K](db, "users")` | `BsonDocumentCodec` | yours; reads leave `_id` out | `F[BaseMongoRepository]` |
| `objectIdDirect[F, S, E](db, "users")` | `WireCodec` | `WithId[ObjectId, E]`, for an `E` with no id of its own | `F[Repository]` |
| `objectId[F, S, E](db, "users")` | `BsonDocumentCodec` | `WithId[ObjectId, E]`, the same | `F[BaseMongoRepository]` |
| `BaseMongoRepository(collection)` | the collection's | yours, with a `PrimaryKey` | `BaseMongoRepository`, with no `F` |

All of them take a `batchSize` (500 by default), and the ones over a `BsonDocumentCodec` take a `naming`.

**`direct`** is the one to use when the entity has a `WireCodec`. It reads and writes through `getDirectCollection`,
so the field names come from the codec's own naming and no `FieldNaming` is passed a second time. It answers
`F[Repository[F, S, E, K]]`, so the type it is assigned to decides `E` and `K`. No type arguments and no `.widen`:

```scala
type PlayerRepository[F[*]] = Repository[F, CatsStream[F], Player, PlayerId]

def players[F[*]: Async](db: MongoDatabase[F, CatsStream[F]]): F[PlayerRepository[F]] =
  BaseMongoRepository.direct(db, "players", projection = Projection.excludeId[Player])
```

`projection` is what `withoutId` sets.

**`objectIdDirect`** is the direct `objectId`. A `WithId[ObjectId, E]` has a `WireCodec` whenever `E` is a derived case
class. It writes `_id` first and the entity's fields beside it, under the entity's naming.

**`create`** is the default for a `BsonDocumentCodec`, and it is the right one more often than it looks. None of the
four codec backends rejects a document that carries an `_id` the entity does not model: `medeia`, `zio-bson`,
`calypso` and a bridged `WireCodec` all decode it and ignore the field. So `withoutId` is not needed to make such an
entity readable.

**`withoutId`** is for a codec **you** wrote that is strict about unknown fields, or for when you do not want to
carry `_id` over the wire. Never use it for an entity keyed on `_id`: the projection strips the key, and it comes back
missing.

## Reading

```scala
users.exists("1")                                 // F[Boolean], by key
users.findOne("1")                                // F[Option[User]]
users.findMany(List("1", "2"))                    // F[List[User]]
users.getAll                                      // every entity, as a stream
users.findByField(nameField, "alice")             // List[User]
users.getByField(nameField, "alice")              // the same, as a stream
users.findByFilter(adults)                        // List[User]
users.findOneByFilter(adults)                     // F[Option[User]]
users.count(adults)                               // F[Long]
users.estimatedCount                              // the collection's metadata count
```

Reads that take a *condition* come in two spellings, and the name says which:

* `…ByField` takes a field and a value. It is its `…ByFilter` counterpart over `field.equalTo(value)`.
* `…ByFilter` takes a whole `Filter`.
* `find…` returns a `List`; `get…` returns the same rows as a stream.

`findMany(keys)` is one `$in` per batch, so it answers the way a query does: in no particular order, without the
keys that matched nothing, and once per document however often its key was asked for. Key the result by `pk.key` when
you need it lined up with the input.

## Writing

```scala
users.insertOne(user)                             // F[K]
users.insertMany(List(a, b))                      // F[List[K]]
users.upsert(user)                                // replace under the key, or insert
users.upsertMany(List(a, b))
users.updateField("1", ageField, 31)              // one field of one entity, by key
users.updateOne("1", birthday)                    // an Update, by key
users.updateByField(ageField, 30, birthday)       // every 30-year-old
users.updateByFilter(adults, birthday)
users.updateByKeys(List("1", "2"), birthday)                   // one update, every listed key, batched
users.updateEach(List("1" -> nameField.set("al"), "2" -> birthday)) // each key its own update, one bulk write
users.findOneAndUpdate("1", birthday)                          // F[Option[User]], the updated entity
users.findOneAndReplace(user)                                  // replace under user's key, F[Option[User]] after
users.findOneAndDelete("1")                                    // delete under a key, F[Option[User]] it was
users.deleteOne("1")
users.deleteMany(List("1", "2"))
users.deleteByField(ageField, 30)
users.deleteByFilter(adults)
```

* `insertOne` returns the entity's `K`, and `insertMany` the `K` of every entity, in insertion order and across
  batches. The repository has a `PrimaryKey[E, K]`, so it can name what it inserted. `MongoCollection` has no key
  type and keeps returning the driver's `InsertOneResult`/`InsertManyResult`, which is where the server's own `_id`
  is. See [Write results](updates.md#write-results).
* `findOneAndReplace` answers the document after the replacement, unless its options say `returningPrevious`.
* `findOneAndUpdate`, `findOneAndReplace` and `findOneAndDelete` take the projection and sort options the
  collection's own do. A projection you pass wins over the repository's `defaultProjection`; the default applies when
  you pass none.

## Conditional writes

**`insertIfAbsent`** inserts an entity only when nothing holds its key yet, and answers whether it did:

```scala
users.insertIfAbsent(User("1", "alice", 30)) // F[Boolean]: true when it inserted, false when the key was taken
```

Compare the three:

| Call | When the key is taken |
| --- | --- |
| `upsert` | overwrites what is there |
| `insertOne` | fails with `MongoError.DuplicateKey`; inside a transaction that failure ends the transaction |
| `insertIfAbsent` | leaves the stored entity untouched, and the transaction intact |

`insertIfAbsent` is an upsert that only writes on insert: every field of the entity under `$setOnInsert`, matched by
key.

**`replace`** swaps the entity stored under the same key, and never inserts. It takes an optional condition the
stored entity must still meet, which is what optimistic concurrency needs. Keep a version on the entity, replace only
while the version is the one you read, and treat a `matchedCount` of zero as "someone else wrote first":

```scala
users.replace(user.copy(name = "alicia", version = user.version + 1), versionField.equalTo(user.version))
// matchedCount == 0 → it changed (or went) under you: read it again and retry
```

An operator update under the same guard is `updateByFilter` with the key and the version in the filter. Adding an
array element only when no element with the same id is there yet has the same shape. The condition goes in the
filter, and a miss means it was already there:

```scala
orders.updateByFilter(orderId.equalTo("1") && !items.elemMatch(sku.equalTo("abc")), Update.push(items, item))
```

## `upsertKeeping`

`upsertKeeping` is for an entity some of whose fields another writer owns:

```scala
users.upsertKeeping(fresh, List(Field.of[User](_.score).path))      // upsert, leaving score as stored
```

* Each entity is upserted with `$set` on every field the codec writes except the kept ones, the key and `_id`. An
  existing document keeps those fields as they were, and a new one is inserted without them.
* A field the codec leaves out, a `None`, is left as stored too, not removed.
* A kept field can be nested: keeping `profile.score` sets the other fields of `profile` one by one. It cannot lie
  inside an array.
* Each field name used as a path segment must be nonempty, contain no dot and start with a character other than `$`.
  This applies at the root too. Keys inside a document written as a single value stay as they are.
* The whole input is checked before the first batch is sent.

## Batches and bulk writes

Writes are batched by `batchSize`, 500 by default.

`bulkWrite` takes the same `BulkWriteOptions` the collection does, and `insertMany` the same `InsertManyOptions`:

* An **ordered** write is sent in batches, which keeps its meaning: it stops at the first failure, and what came
  before it stays applied.
* An **unordered** one is sent as one command. The point of `unordered` is that the server applies everything it can,
  and batching would stop at the first batch that failed.

A failure in a later batch is reported as the whole write, the way the driver reports its own internal batches.
`BulkWriteFailed` names the failing command by its position in the sequence you passed, not within its batch, and its
`result` counts what the earlier batches wrote. `insertMany` and `upsertMany` batch and report the same way.

## Paging

Skip-based paging goes through `Page`:

```scala
import mongo4s.repositories.Page

users.findByFilter(adults, Page.sortedBy(Sort.asc(nameField)).skipping(20).taking(10))
users.getByFilter(adults, Page.first(100)) // same, as a stream
```

Skip-based paging re-scans what it skips, so it degrades on deep pages. A row deleted earlier in the collection also
shifts everything after it, so a walk can miss rows it never saw.

### Keyset paging

`findPage` avoids both by asking for what comes *after* a key, not for an offset:

```scala
val firstPage = users.findPage(100)                    // KeysetPage(items, next)
val nextPage  = users.findPage(100, after = firstPage.next)

users.findPage(100, after = Some(lastKey), filter = adults) // narrowed, still paged by key
users.findPage(20, descending = true)                       // newest key first
```

* A page is a `KeysetPage[E, K]`: its `items`, and `next`, the key to pass as `after` for the page that follows, or
  `None` when there is none.
* The repository asks for one row more than the page holds to know which. The last page is reported as last, not
  discovered by fetching an empty one.
* The repository knows the key's fields, so it builds both halves itself: the sort that gives the page an order, and
  the comparison that steps past the cursor. For a compound key that comparison is lexicographic, an `$or` over
  "first field greater, or first equal and second greater, or …". That is the part that is easy to get wrong by hand.
* The cursor is the key of the last row you handled, so a crash resumes from there, not from an offset that no longer
  means the same thing.

The walk is only as sound as the key:

* it has to be unique;
* it has to compare the way the server orders it. Keep one BSON type per key field, since a mixed-type field sorts by
  type before value;
* it should be indexed. `ensureKeyIndex` builds the index that makes the whole walk a range scan.

## The key index

`ensureKeyIndex` builds the unique index the `PrimaryKey` describes. Field names are known without a key value, which
is what makes that possible.

* Nothing builds it for you. Indexes are often owned by migration scripts and not by the application, so the
  repository leaves the decision to you.
* A key on `_id` needs nothing, since the server indexes `_id` uniquely on its own. For such a key `ensureKeyIndex`
  builds nothing and answers `_id_`.
* Any other key without that index is not unique. Two inserts with the same key both land, two concurrent `upsert`s on
  the same key can both miss and both insert, and so can two `insertIfAbsent` calls that race.

## Entities without an id field: `WithId`

`WithId[Id, E]` wraps an entity with a separately typed id (`type Oid[E] = WithId[ObjectId, E]`). It ships its own
`PrimaryKey` on `_id` and its own `BsonDocumentCodec`, with no `given` needed: for an `ObjectId`, and for any id with a
`BsonEncoder`, such as a `String`, a `Long`, a `UUID` or an opaque id of your own.

```scala
for
  notes <- BaseMongoRepository.objectId[IO, S, Note](db, "notes")
  _     <- notes.insertOne(WithId(id, Note("remember this")))
  found <- notes.findOne(id)
yield found
```

## Sessions, and extending a repository

Like `MongoCollection`, every `Repository` method takes `(using session: Option[ClientSession] = None)`. A repository
call joins a [transaction](transactions.md) the same way a collection call does.

`BaseMongoRepository` is `open`. Adding a domain query means declaring it against `collection`/`Filter`/`Field`
directly, not reimplementing what is already there.

A `Repository` written by hand, not through `BaseMongoRepository`, inherits `findOneByFilter` and `estimatedCount`,
built from its own methods, and implements the rest.

For counters, leases and change-stream positions, see [Counters and leases](counters-and-leases.md) and
[Following a change stream](change-streams.md#following-a-change-stream). For unit tests, see
[Testing](testing.md#fakerepository).
