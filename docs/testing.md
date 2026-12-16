# Testing without a server

[← back to the README](../README.md) · [all guides](README.md)

`mongo4s-testkit` has in-memory implementations of `MongoCollection` and of the repository layer. The same
`Filter`/`Update`/`Field` values the real driver interprets are interpreted against an in-memory buffer, so repository
logic is testable without a running MongoDB.

```scala
libraryDependencies += "now.sendline" %% "mongo4s-testkit" % "7.1.0" % Test
```

```scala
val users = FakeRepository.direct[IO, S, User, String]()
val raw   = FakeMongoCollection.direct[IO, S, User]()
```

Here `S` is your runtime's stream type, for example `CatsStream[IO]`.

The rule the fake follows: what it cannot simulate faithfully, it refuses by name. It does not answer wrong.

* [Creating a fake](#creating-a-fake)
* [`FakeRepository`](#fakerepository)
* [What is simulated](#what-is-simulated)
* [Options that are accepted and ignored](#options-that-are-accepted-and-ignored)
* [What is refused](#what-is-refused)
* [Where the order is undefined](#where-the-order-is-undefined)
* [Sessions and transactions](#sessions-and-transactions)
* [Concurrency](#concurrency)
* [The other fakes](#the-other-fakes)

## Creating a fake

A fake stores documents, so it needs a `BsonDocumentCodec` and the naming a query is spelled with.

* With a `WireCodec`, `direct` takes both from it, the way `getDirectCollection` does.
* `FakeMongoCollection[IO, S, User](codec, naming = …)` is the long form, for a `BsonDocumentCodec`.
* Both take the runtime's `Effect` and `RsBridge` from scope, the same givens a real client uses.
* `snapshot` returns what the fake holds, as decoded entities.

## `FakeRepository`

`FakeRepository` is a real `BaseMongoRepository` over a `FakeMongoCollection`, so the repository logic under test is
the one that ships. `repository.fake` reaches the collection underneath, for seeding and for `snapshot`.

`FakeRepository` is open. A service's own repository trait (the `Repository` plus the finders that service adds) can
be tested over the real logic, not a hand-written double:

```scala
val players: PlayerRepository[IO] =
  new FakeRepository[IO, S, Player, String](FakeMongoCollection.direct()) with PlayerRepository[IO]:
    def adults: IO[List[Player]] = findByFilter(Field.of[Player](_.age).gte(18))
```

## What is simulated

### Queries

Filters, sorting, paging and projections are simulated. So are `distinct`, `selectAs`, and `$slice` in a projection.

Filters follow the server's array semantics:

* a filter on an array field matches its elements;
* a dotted path descends through an array of documents, but not into an array inside it;
* a numeric segment (`items.0.name`) picks that position as well as a field of that name;
* `$size`, `$type`, `$mod`, `$elemMatch` and the `$bits` operators look through arrays as the comparisons do;
* `$regex` searches, it does not anchor, and honours its options;
* a regular expression inside `$in` matches the strings it matches;
* `$eq null` matches a missing field;
* `$all` on a scalar field matches its one value, and `$all: []` matches nothing;
* `$elemMatch` and `pullWhere` take a condition on a scalar element as well as on a document one.

Projections and `distinct`:

* a projection through an array keeps the field in each element, as the server does. An element without it becomes
  `{}`, and a scalar element is left out of an inclusion;
* `distinct` flattens array fields into their elements, and reads a dotted path through an array of documents;
* `distinct` and `$group` treat numbers of different widths as one value;
* `first` decodes only the document it returns.

### Comparison

Values compare the way the server compares them:

* an `Int64` of 5 equals an `Int32` of 5 and a `Double` of 5.0;
* `Long`s past `Double`'s precision sort exactly, and `NaN` sorts below every number;
* strings compare by their UTF-8 bytes, as the server's binary comparison does. A character outside the Basic
  Multilingual Plane sorts after `U+FFFF`, not among the surrogates;
* values of different types compare in BSON's order: `null` below numbers, numbers below strings, and so on up to
  dates. So a range filter matches only values of its operand's type, element by element through an array;
* a sort treats a missing field as `null`, and an array by its smallest element ascending and its largest descending;
* `$min`/`$max` replace across types, and a group's `$min`/`$max` skip `null`;
* a field holding `null`, which every codec but the direct one writes for a `None`, sorts and filters as it does on
  the server. It does not fail the test.

### Aggregation

A subset of `aggregate` is simulated, which covers the pipelines most service code writes:

* stages: `$match`, `$sort`, `$skip`, `$limit`, `$project`, `$unset`, `$count`, `$sortByCount`, `$fill` and `$group`;
* accumulators in `$group`: `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$firstN`, `$lastN`, `$maxN`,
  `$minN`, `$top`, `$bottom`, `$topN`, `$bottomN`, `$stdDevPop`, `$stdDevSamp` and `$mergeObjects`.

### Updates

Every update operator is simulated: `$set`, `$unset`, `$inc`, `$mul`, `$min`, `$max`, `$rename`, `$currentDate` (a
date or a timestamp), `$push` with its `$each`/`$position`/`$slice`/`$sort` modifiers, `$pull` by value or by
condition, `$pullAll`, `$pop`, `$addToSet` and `$bit`.

* `$setOnInsert` does nothing on an update that matches.
* `$inc` keeps the width the server keeps.
* A path reaches an element by its position (`items.0.qty`), padding the array with `null`s to a position past its
  end.
* A path that runs into a value that is neither a document nor an array is refused with the server's code 28.
* `$inc` and `$mul` of a value that is not a number are refused with the server's code 14.
* A negative `$position` counts from the end.
* `$pull`, `$pullAll`, `$addToSet` and equality compare documents whole, with their fields in order and their numbers
  across widths.
* An update that changes nothing counts as matched but not modified. So does a replacement identical to the stored
  document, `_id` included.
* A `sort` on `updateOne`/`replaceOne` picks the document the server would pick.

### Inserts, `_id` and upserts

* An insert stamps an `_id`, stores it first, and refuses a duplicate one. That holds through `insertOne`,
  `insertMany` (ordered or not), a `bulkWrite` insert, and an upsert that inserts. So `wasUpserted` and `upsertedIds`
  say what the server would say.
* A duplicate in `insertMany` or a `bulkWrite` is a `BulkWriteFailed` naming the command, after the writes before it,
  and, unordered, the writes after it too.
* A write error inside a `bulkWrite`, such as a changed `_id` or a path the update cannot reach, is a
  `BulkWriteFailed` naming the command, as a duplicate is.
* A replacement keeps the `_id` of the document it replaces.
* A `findOneAnd*` whose projection leaves a document the codec cannot read fails, as the real collection does. It
  does not answer `None`.

Upserts insert on a miss the way the server does, whether they replace or update: `updateOne`, `updateMany`,
`findOneAndUpdate`, `findOneAndReplace`, `replaceOne` and their `bulkWrite` commands.

* An update builds the new document from the filter's equality conditions (`$eq`, a one-value `$in` or `$or`, every
  value of an `$all`, through `$and`), then applies its operators, `$setOnInsert` included, and stamps an `_id` first
  if none came from the filter.
* Two equalities on one path are refused with the server's code 54, `$all` with several values among them.
* A replacement keeps only the `_id` from the filter.

### Indexes

* A unique index is enforced, sparse and partial ones included.
* An index is named as the server names it (`email_1`), so `dropIndex` finds it.
* `listIndexes` describes each index as the server does (`v`, `key`, `name` and its options), after the `_id_`
  index.
* Creating an index that already exists changes nothing. One that clashes with an existing index's name or keys fails
  with the server's code.
* `createIndexes` builds all or none.
* `dropIndex` refuses an index that is not there, and `_id_`. MongoDB 9.0 lets `dropIndex` of a missing index succeed;
  the fake still refuses it, as older servers do.
* A `unique` index on `_id` alone is refused with the server's code. So is a partial index whose filter holds an
  operator the server does not accept there.

### Streams

The fake streams through the same `RsBridge` the real collection does. It reads the collection when the stream
runs, not when it is built: a stream set up before an insert sees the insert. `aggregate`, `distinct` and `selectAs`
stream as well as `find`.

## Options that are accepted and ignored

The options that only tune how the server runs a query are accepted and ignored, since they cannot change the
answer: `hint`, `maxTime`, `batchSize`, `comment`, `allowDiskUse`, `maxAwaitTime`, `noCursorTimeout`.

* `let` is accepted too. Its variables could only be read by an expression, and expressions are refused.
* `withTimeout`, `withReadConcern`, `withWriteConcern` and `withReadPreference` are accepted and change nothing.
* A `sort` on `updateMany` throws `IllegalArgumentException`, as the real collection does, because the server has no
  such option.

## What is refused

Everything else fails with `UnsupportedOperationException` naming what was asked for. The failure is raised where the
real operation would fail, in `F` or in the stream, so `attempt` sees it.

* `watch`, `explain`;
* `renameCollection`, because the fake holds a single namespace with nowhere to move it;
* a write for the client-level `bulkWrite`, for the same reason;
* `$text`, and ranking by `$meta textScore`;
* an aggregation's `commandOption`;
* every [aggregation expression](aggregation.md#aggregation-expressions), and so `$expr`, computed fields and a
  pipeline update;
* Atlas Search's indexes and stages;
* a tailable cursor;
* `$jsonSchema` and the geospatial operators;
* `Filter.Raw`, `Stage.Raw`, `Update.Raw`;
* a collation anywhere it is accepted;
* an update that carries `arrayFilters`, and the positional operators: `each`, `matched` and `where` paths are refused
  by name, not written to a field called `$[]`;
* a unique index over an array field;
* every aggregation stage outside the list above;
* `$median` and `$percentile`, whose `approximate` method only the server knows;
* the `$addToSet` *accumulator*. MongoDB leaves the order of its result undefined, so no fake can be faithful to it;
* `$inc`, `$mul`, `$sum` and `$avg` over a `Decimal128`, since the rounding is the server's to define.

For anything on this list, write an integration test against a container.

## Where the order is undefined

Where MongoDB does not define an order, neither does the fake, and the two need not agree. `$group` emits its buckets
in the order their keys were first seen, and `distinct` in the order it first met each value. End the pipeline with
`$sort`, or sort the values yourself, if the order matters. You would have to do that against a real server too.

## Sessions and transactions

The fake takes a `session` and ignores it. Each operation is atomic on its own, and nothing groups several of them.
A `withTransaction` body over the fake runs, but an error in it does not undo the writes that came before. A test of
rollback needs a real replica set.

## Concurrency

One fake can be shared between fibers. Each operation runs start to finish under one lock:

* concurrent inserts all land;
* a duplicate `_id` or unique key lets exactly one of them through;
* `$inc`s from many fibers add up;
* `findOneAndUpdate` hands each document to one caller.

That is what a test of a counter or a work queue relies on. It is stricter than the server, which promises atomicity
per document. Every answer the fake gives is one MongoDB could give, but a race across documents that the server
could expose will not show here.

## The other fakes

| Fake | What it is |
| --- | --- |
| `FakeCounters` | the real `MongoCounters` over a `FakeMongoCollection` |
| `FakeLeases` | the lease rules in memory, with a clock you can move |
| `FakeWatchPositions` | positions kept in memory; hand its `follow` any stream of `ChangeEvent`s to test a handler |
