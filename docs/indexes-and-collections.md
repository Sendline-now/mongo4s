# Indexes and collections

[← back to the README](../README.md) · [all guides](README.md)

* [Indexes](#indexes)
* [TTL indexes](#ttl-indexes)
* [Text indexes](#text-indexes)
* [Geospatial and wildcard indexes](#geospatial-and-wildcard-indexes)
* [Partial indexes](#partial-indexes)
* [The key index of a repository](#the-key-index-of-a-repository)
* [Creating a collection](#creating-a-collection)
* [Views](#views)
* [Renaming a collection](#renaming-a-collection)

## Indexes

`Index[E]` is built from the same field selectors as a filter, and carries the options MongoDB attaches to an index:

```scala
import mongo4s.operations.Index

collection.createIndex(Index.ascending(nameField).descending(ageField).named("name_age"))
collection.createIndex(Index.unique(idField))
collection.createIndex(Index.ascending(createdAtField).expiringAfter(30.days)) // TTL
collection.createIndex(Index.ascending(ageField).where(ageField.gte(18))) // partial
collection.createIndex(Index.text(bioField).withSparse)
collection.createIndex(Index.text(titleField).text(bioField).withWeight(titleField, 10).withDefaultLanguage("spanish"))
collection.createIndex(Index.hashed(idField)) // sharding
collection.createIndex(Index.geo2DSphere(Field.stored[User, Any]("location"))) // also geo2D
collection.createIndex(Index.ascending(ageField).withHidden) // built, but ignored by the planner
collection.createIndex(Index.ascending(Field.stored[User, Any]("$**"))) // wildcard: just a stored path

collection.listIndexes // F[List[BsonDocument]], as the server reports them
collection.dropIndex("name_age")

collection.createIndexes(List(Index.ascending(nameField), Index.descending(ageField))) // one command
collection.createIndexesWith(List(Index.hashed(idField)), CreateIndexesOptions.default.withMaxTime(10.minutes))
collection.dropIndexes // every index but the one on _id
```

* `createIndex` returns the name the server gave the index. It is idempotent, so it is safe on every start.
* `createIndexes` builds several in one command and returns their names in the order given. The server builds them
  together, so if one cannot be built, none is.
* `createIndexesWith` does the same under a `CreateIndexesOptions`. `withMaxTime` gives up on a build that takes too
  long. `withCommitQuorum` says how many members of the replica set have to finish it before it counts as built.
* `withCollation` attaches a collation to any index.

**Keys are ordered.** A compound index is only usable by queries that respect that order. A key named a second time
replaces the first in direction *and* position, so it moves to the end: `Index.ascending(a).ascending(b).descending(a)`
is `{b: 1, a: -1}`, which serves queries on `b`, not on `a`. A `Sort` reads its fields the same way.

## TTL indexes

`expireAfterSeconds` is a whole number on the server. A sub-second `TTL` is rejected; truncating it would mean "expire
immediately".

When "immediately" is what you mean, because each document carries its own expiry time, say so with
`expiringAtFieldTime`. It is a `TTL` of zero asked for on purpose:

```scala
collection.createIndex(Index.ascending(expiresAtField).expiringAtFieldTime)
```

## Text indexes

A text index weighs its fields with `withWeight`: a match in a field of weight 10 scores ten times one of weight 1.
`withDefaultLanguage` and `withLanguageOverride` choose the stemming language, the second from a field of each
document.

Searching a text index is described in [Queries](queries.md#text-search).

## Geospatial and wildcard indexes

A `geo2D` index takes `withGeoBits`, the precision of its hash from 1 to 32, and `withGeoBounds(min, max)` for
coordinates that are not longitude and latitude. The server drops both from an index of any other kind without saying
so, so `mongo4s` refuses them there, in `F`.

A wildcard index needs no API of its own. `$**` is an ordinary stored path, so `Field.stored` builds it and the
collection's `FieldNaming` leaves it alone. `withWildcardProjection` narrows which fields such an index covers.

## Partial indexes

A partial index takes the filter operators the server accepts there: equality, the comparisons, `$in`, `exists`,
`hasType`, `$and` and `$or`.

Negations are not among them. `!f` renders as `$nor`, so `Index.where(!f)` is an index the server refuses. Write the
positive form of the condition.

## The key index of a repository

From a repository, `ensureKeyIndex` builds the unique index the `PrimaryKey` describes, without you restating its
fields.

A key stored as `_id` needs none. The server keeps `_id` unique on its own and refuses a `unique` flag on it. For
such a key `ensureKeyIndex` builds nothing and answers `_id_`, the index that is already there.

More in [Repositories](repositories.md#the-key-index).

## Creating a collection

MongoDB creates a collection on first write. `createCollection` is for the cases where the shape has to be declared
up front: a capped log, a schema the server enforces, a time series, a clustered collection.

```scala
import mongo4s.operations.{ClusteredIndex, CreateCollectionOptions, TimeSeries}

database.createCollection("events", CreateCollectionOptions.capped(8 * 1024 * 1024).withMaxDocuments(10000))

database.createCollection(
  "readings",
  CreateCollectionOptions.default
    .withTimeSeries(TimeSeries.on("recordedAt").withMetaField("sensor").withGranularity(TimeSeriesGranularity.MINUTES))
    .expiringAfter(30.days),
)

database.createCollection("people", CreateCollectionOptions.default.withValidator(jsonSchema))
database.createCollection("orders", CreateCollectionOptions.default.withClusteredIndex(ClusteredIndex.onId))
database.createCollection("accounts", CreateCollectionOptions.default.withPreAndPostImages)
```

**Capped.** `withCapped` takes the size, because the server rejects a capped collection without one.

**Rejected combinations.** Two combinations the server accepts and then ignores are rejected: a `maxDocuments` on a
collection that is not capped, and a validation level or action with no validator. A sub-second `expiringAfter` is
refused for the same reason as on an index.

**Time series.** A time series groups its measurements into buckets. `withGranularity` picks one of the server's three
presets. `withBucketSpan(5.minutes)` sets the span itself, in whole seconds, and stands in place of a granularity.
MongoDB has two fields for the span that must hold the same number, so one method sets both.

**Pre- and post-images.** `withPreAndPostImages` keeps the document as it was before and after each change, for a
[change stream](change-streams.md) that asks for `withFullDocumentBeforeChange`. On a collection that already exists,
`collMod` turns them on:

```scala
database.runCommand(BsonDocument.parse("""{"collMod": "accounts", "changeStreamPreAndPostImages": {"enabled": true}}"""))
```

**Clustered.** `ClusteredIndex.onId` is the only clustered key offered, because `_id` is the only one the server
clusters on today.

Anything this API does not model is reachable through `database.runCommand`.

## Views

`createView` stores a pipeline under a name of its own. A view opens as a collection and reads like one. Writing to
it fails.

The pipeline is typed against the collection the view reads and rendered through its naming. The last argument is an
optional collation for the view:

```scala
for
  _      <- database.createView("adults", users, Seq(Stage.matching(ageField.gte(18))))
  adults <- database.getCollection[User]("adults")
  found  <- adults.find().all
yield found
```

## Renaming a collection

`renameCollection` moves a collection to a new name in the same database:

```scala
collection.renameCollection("people_archive")
collection.renameCollection("people_archive", dropTarget = true)
```

* It refuses to replace an existing collection unless `dropTarget` says to.
* The handle it was called on keeps pointing at the old name, which is now empty. Open the collection again under the
  new name.
* A move across databases is an admin command, so it goes through `runCommand` on the `admin` database.
