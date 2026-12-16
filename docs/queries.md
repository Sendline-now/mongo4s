# Queries

[← back to the README](../README.md) · [all guides](README.md)

`find` returns a builder. Nothing is sent until `first`, `all`, `stream` or `attempting`:

```scala
collection
  .find(adults)
  .sort(Sort.asc(nameField))
  .projection(Projection.empty[User].include(ageField).withoutId)
  .skip(20)
  .limit(10)
  .hint(indexKeys)
  .collation(Collation.builder().locale("en").build())
  .maxTime(5.seconds)
  .batchSize(100)
  .comment("adults page 3")
  .all
```

* [Running a query](#running-a-query)
* [Options](#options)
* [Projections](#projections)
* [Partial reads](#partial-reads)
* [Reads that survive bad documents](#reads-that-survive-bad-documents)
* [`distinct`](#distinct)
* [Text search](#text-search)
* [Tailable cursors](#tailable-cursors)
* [`explain`](#explain)

## Running a query

| Call | Returns |
| --- | --- |
| `first` | `F[Option[A]]`, one document |
| `all` | `F[List[A]]` |
| `stream` | `S[A]`, your runtime's stream |
| `attempting` | the same three, with each document as a `DecodeResult[A]` |

* `filter` narrows what is already there: it ands with the filter the query was built from.
* `sort`, `projection`, `skip` and `limit` replace the previous value.
* `first` reads one document, whatever the query's `limit` is.

## Options

| Builder | Options |
| --- | --- |
| `find` | `hint`, `collation`, `maxTime`, `batchSize`, `comment`, `let`, `allowDiskUse`, `noCursorTimeout`, `cursorType`, `maxAwaitTime` |
| `aggregate` | `hint`, `collation`, `maxTime`, `batchSize`, `comment`, `allowDiskUse`, `let`, `maxAwaitTime`, `bypassDocumentValidation`, `commandOption` |
| `distinct` | `collation`, `hint`, `comment`, `maxTime`, `batchSize` |
| `estimatedCount` | an `EstimatedCountOptions` with `maxTime` and `comment` |

`let` gives variables to an `$expr` in the filter. `bypassDocumentValidation` on `aggregate` is for a `$out` or
`$merge` into a validated collection. `commandOption` is described in
[Aggregation](aggregation.md#command-options).

**The numbers are checked where you write them**, because MongoDB reads the edge cases as something else. Each of
these throws at the builder, naming the value:

* a `limit` or `batchSize` below one (0 is no limit at all, and a negative one is a single batch);
* a negative `skip`;
* a `maxTime` under a millisecond, which truncates to 0 and so to no time limit.

## Projections

`Projection` keeps inclusion and exclusion apart, because MongoDB rejects a projection that mixes them. They are
separate types. `Projection.empty` starts neutral, and the first `include` or `exclude` commits it. Chaining `exclude`
onto an inclusion projection does not compile.

`_id` is the exception: `withoutId` drops it from an inclusion projection, giving `{"field": 1, "_id": 0}`.

A document read through a projection is still decoded by the entity's codec, so every field the codec requires has to
be there. To read only some fields, use [`selectAs`](#partial-reads).

### Slicing an array

`slice` cuts an array field down on the server, so a document with ten thousand comments does not travel to fetch the
last five. It is neither an inclusion nor an exclusion, so it chains onto any projection without committing it:

```scala
Projection.empty[Post].slice(commentsField, -5)                    // the last five
Projection.empty[Post].sliceFrom(commentsField, skip = 20, count = 10)
Projection.empty[Post].include(titleField).slice(commentsField, 5) // and still an inclusion
```

* The field has to be an array. `slice` on a scalar does not compile.
* The document still decodes through the entity's own codec, because the field is present and only shorter.
* Slicing a field the projection also includes keeps it once, sliced.
* A `$slice` alone would put the server back into returning every field. So when the sliced fields are all an
  inclusion holds, `_id` is kept explicitly to hold it in inclusion mode.
* The one combination the server cannot express, only sliced fields and no `_id`, is refused. The server would answer
  it with the whole document.

### Computed fields

An inclusion projection can also compute fields from
[aggregation expressions](aggregation.md#aggregation-expressions), in `find` as well as in `$project`:

```scala
Projection.empty[User].include(nameField).compute("initial" := nameField.expr.substring(0, 1))
```

## Partial reads

`find(...).all` decodes whole entities, so every modelled field has to be there. When you want a few fields,
`selectAs` names the shape and returns exactly that:

```scala
val summaries = collection.find(adults).sort(Sort.asc(nameField)).selectAs[(name: String, age: Int)].all
// F[List[(name: String, age: Int)]]

summaries.map(_.map(_.name)) // fields are read by label, not by position
```

The named tuple is the whole specification. The projection sent to the server and the decoder are both built from
its labels, so the two cannot drift apart. There is no case class and no codec to declare for a shape you need once.

* A label that is not a field of the entity, or a field asked for at the wrong type, is a compile error naming it.
* `selectAs` closes the chain. `filter`, `sort`, `skip` and `limit` go before it; `first`, `all`, `stream` and
  `attempting` after it.
* It works on a `getDirectCollection` too. That is where it matters most: the entity's `WireCodec` requires every
  modelled field, so a projection alone cannot be read back there.
* Labels are *derived* names, spelled through the collection's `FieldNaming` as `Field.of` is. A `(fullName: String)`
  on a `snakeCase` collection projects and reads `full_name`.
* An `Option` label reads a field the document does not carry as `None`. That is the answer a full read gives for the
  same document.
* A field the entity declares as required, but the document is missing, is a decode error naming it. `attempting`
  reports it per document.
* One field per label. `selectAs[(city: String)]` cannot reach `address.city`, because a nested projection comes back
  as a nested document that a flat result cannot represent. Project the outer field, or read the shape through
  `getCollection` with a codec of your own.

## Reads that survive bad documents

`find(...).all` fails the whole query if any document does not decode. A collection is rarely written by one version
of one service, and a document that does not fit is then a fact about the data, not a reason to lose the rest of the
page. `attempting` reports each document separately:

```scala
val readable: IO[List[User]] =
  collection.find().attempting.all.map(_.collect { case Right(user) => user })

val everything: S[DecodeResult[User]] = collection.find().attempting.stream
```

* `DecodeResult[A]` is `Either[BsonError, A]`.
* It is available on `find`, `aggregate`, `distinct` and `selectAs`.
* Transport errors still fail the effect. Only decoding is made per-document.
* For change streams it is `watchAttempting`. See [Change streams](change-streams.md#events-that-do-not-decode).

## `distinct`

```scala
collection.distinct(Field.of[User, String](_.name)).all // F[List[String]]
```

`distinct` over a field typed as an array answers with the elements' type, because that is what the server answers
with. `distinct(Field.of[User, List[String]](_.tags))` is a `DistinctQuery` of `String`, one value per distinct tag.

## Text search

`Filter.text` runs a `$text` search over a [text index](indexes-and-collections.md#text-indexes). An unranked text
search returns matches in whatever order the server finds them, so sort by relevance with `Sort.byTextScore()`:

```scala
collection.find(Filter.text("mongodb")).sort(Sort.byTextScore()).all
```

`Sort.byTextScore()` renders `{"score": {"$meta": "textScore"}}`, and takes the output field's name if you want a
different one.

`TextSearchOptions` carries the rest of `$text`: `withLanguage` for the stemming and stop words, and
`withCaseSensitive` and `withDiacriticSensitive` to tell `Café` from `cafe` and `café` from `cafe`. Each is left out
of the query unless it is set, so the index's own defaults apply.

## Tailable cursors

A tailable cursor on a capped collection stays open after the last document and delivers each one written after it,
the way a log is tailed:

```scala
collection.find().cursorType(CursorType.TailableAwait).maxAwaitTime(1.second).stream
```

Its stream is bridged as a live stream: each document is emitted as it arrives, not once a batch fills. A change
stream uses the same bridge. `all` on it never finishes, since the cursor never ends. Take from the stream instead.

## `explain`

`explain` answers the question a typed filter leaves open: did it use an index?

```scala
val plan: IO[BsonDocument] = collection.find(adults).sort(Sort.asc(nameField)).explain()

val measured: IO[BsonDocument] =
  collection.find(adults).explain(ExplainVerbosity.EXECUTION_STATS)
```

* It is on `find` and on `aggregate`.
* It runs the query the builder had produced, with its options, hint and collation, and returns the server's plan as a
  `BsonDocument`.
* On `aggregate` it describes the whole pipeline, not the `$limit`-ed form `first` sends.

The result stays a document because an explain result is not one shape. The same `aggregate(...).explain()` call
returns a top-level `queryPlanner` when MongoDB collapses the pipeline into a plain query, and a top-level `stages`
array when it does not. Inside, the plan is a recursive tree over an open set of stage names, with a layer per shard
on a sharded cluster. The server stamps `explainVersion` on it because it reserves the right to change it.

`ExplainSummary` types the part that is stable, the questions you ask of a plan:

```scala
import mongo4s.results.ExplainSummary

val summary: IO[ExplainSummary] =
  collection.find(adults).explain(ExplainVerbosity.EXECUTION_STATS).map(ExplainSummary.of)

// summary.indexes            List("age_1")
// summary.usedIndex          true
// summary.scannedCollection  false
// summary.sortedInMemory     false — a SORT stage means the order was not index-provided
// summary.execution          Some(ExecutionSummary(returned, keysExamined, docsExamined, durationMillis))
```

* It reads by walking for field names, not by following a fixed path. So it answers the same way for a find, a
  pipeline the server optimised into a find, and a pipeline it kept as stages.
* `execution` is present only when the plan was run: `ExplainVerbosity.EXECUTION_STATS` or higher.
* It is a summary, not a model of the output. When it cannot recognise something it says nothing, and the full
  document is still there.
