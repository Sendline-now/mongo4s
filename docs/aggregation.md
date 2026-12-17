# Aggregation

[← back to the README](../README.md) · [all guides](README.md)

`aggregate` takes a `Seq[Stage[A]]`. A `Stage` is a typed pipeline stage, built with the same `Field.of` selectors as
a filter or an update, in place of raw `BsonDocument`s:

```scala
import mongo4s.operations.{Sort, Stage}

val pipeline = Seq(
  Stage.matching(Field.of[User, Int](_.age).gte(18)),
  Stage.sortBy(Sort.asc(Field.of[User, String](_.name))),
  Stage.limit(10),
)

// aggregate lives on the collection, and decodes into any type with a BsonDocumentCodec
val adults: IO[List[User]] = collection.aggregate[User](pipeline).all
```

* [How a pipeline is typed](#how-a-pipeline-is-typed)
* [Stages](#stages)
* [Grouping and accumulators](#grouping-and-accumulators)
* [Computed fields](#computed-fields)
* [Aggregation expressions](#aggregation-expressions)
* [Lookups](#lookups)
* [`$out` and `$merge`](#out-and-merge)
* [Nearest first](#nearest-first)
* [Bucketing](#bucketing)
* [Filling gaps and windows](#filling-gaps-and-windows)
* [Decoding the output](#decoding-the-output)
* [Pipelines on a database](#pipelines-on-a-database)
* [Command options](#command-options)

## How a pipeline is typed

`A` is the pipeline's *starting* document type and never changes down the pipeline. A `$group` or `$project` invents
a new shape, but the stages after it are still typed against `A`. The pipeline's real output type is stated once, at
`aggregate[B]`.

A field that belongs to a stage's own output, such as `_id` after a `$group` or a facet's counter, has no
`Field[A, _]` to name it. It goes through `Stage.raw`:

```scala
val buckets = Seq(
  Stage.groupBy(ageField)("count" -> Accumulator.count[User]),
  Stage.raw[User](BsonDocument("$sort", BsonDocument("_id", BsonInt32(1)))), // "_id" is the group's, not User's
)
```

The query options (`hint`, `maxTime`, `allowDiskUse` and the rest), `explain` and `attempting` are the same as on
`find`. See [Queries](queries.md#options).

## Stages

`Stage` covers `$match`/`$project`/`$sort`/`$limit`/`$skip`/`$count`/`$unwind`/`$lookup`/`$graphLookup`/`$group`/
`$addFields`/`$unset`/`$replaceRoot`/`$replaceWith`/`$facet`/`$sample`/`$sortByCount`/`$unionWith`/`$bucket`/
`$bucketAuto`/`$densify`/`$fill`/`$setWindowFields`/`$geoNear`/`$redact`/`$out`/`$merge`, and Atlas Search's
`$search`/`$searchMeta`/`$vectorSearch` (see [Atlas Search](atlas-search.md)). `Stage.raw(document)` carries anything
else.

A few of them in short:

* `$unwind` takes `includeArrayIndex` to number each element it unwinds.
* `$unionWith` takes a pipeline over the other collection:
  `Stage.unionWith[Order, Order]("archive", List(Stage.matching(recent)))`.
* `$sortByCount` gives one `{_id: value, count: n}` per value, most frequent first, ties in no particular order:
  `Stage.sortByCount(cityField)`.
* `$unset` drops fields by name. It takes one field, and more with `and`, because several fields of unrelated types
  have no single `Field` type to share: `Stage.unset(ageField).and(tagsField)`.
* `$redact` keeps, prunes or descends into each level of a document by an aggregation expression. `Expr.keep`,
  `Expr.prune` and `Expr.descend` are the three answers:

```scala
Stage.redact(Expr.cond(levelField.expr === Expr.lit(1), Expr.prune, Expr.descend))
```

A raw `BsonValue` still works in `$redact`, with `Stage.Descend`, `Stage.Prune` and `Stage.Keep` as the answers
spelled in BSON.

## Grouping and accumulators

```scala
import mongo4s.operations.Accumulator

val byAge = Seq(
  Stage.groupBy(Field.of[User, Int](_.age))(
    "count" -> Accumulator.count[User],
    "names" -> Accumulator.push(Field.of[User, String](_.name)),
  )
)
```

`Stage.groupAll(accumulators*)` is the same stage over the whole input as one group, `_id: null`.

Beyond `sum`/`avg`/`min`/`max`/`first`/`last`/`push`/`addToSet`/`count`, the accumulators MongoDB added in 5.x and 7.0
are typed too:

```scala
Stage.groupBy(cityField)(
  "best"   -> Accumulator.topN(Sort.desc(scoreField), nameField, 3), // also top, bottom, bottomN
  "recent" -> Accumulator.lastN(nameField, 2),                      // also firstN, maxN, minN
  "median" -> Accumulator.median(ageField),
  "p90"    -> Accumulator.percentile(ageField, 0.9),
  "spread" -> Accumulator.stdDevPop(ageField),                      // also stdDevSamp
  "traits" -> Accumulator.mergeObjects(traitsField),
)
```

* `top`/`bottom` and their `N` forms rank by the `Sort` they are given and output one field.
* `firstN`/`lastN` follow the order the documents arrive in. Sort before the group if that order matters.
* `firstN`, `lastN` and the ranking forms keep a missing value as `null`. `maxN`/`minN` skip it.
* `sum`, `avg`, `median`, `percentile` and the standard deviations compile only on a numeric field, or an `Option` of
  one. The server counts anything else as `0` or `null` without saying so.
* `median` and `percentile` always ask for the server's only method, `approximate`.
* An `n` below one, an empty sort and a percentile outside `0..1` are refused where they are written.

## Computed fields

`$addFields`, a `$group` key, an accumulator's input, `$replaceWith` and `$redact` take
[aggregation expressions](#aggregation-expressions):

```scala
Stage.addFields[Order]("total" := priceField.expr * qtyField.expr)
Stage.groupByExpr(createdAtField.expr.year)("revenue" -> Accumulator.sum(priceField.expr * qtyField.expr))
Stage.groupByKeys[Order]("city" := cityField.expr, "month" := createdAtField.expr.month)("orders" -> Accumulator.count[Order])
Stage.replaceWith(Expr.mergeObjects(Expr.root[Order], Expr.document("total" := priceField.expr * qtyField.expr)))
```

## Aggregation expressions

An `Expr[E, A]` is an aggregation expression that reads a document of `E` and computes an `A`.

* `field.expr` turns a `Field` into one. It is spelled through the collection's `FieldNaming`, and reads an
  `Option[A]` field as the `A` it holds.
* `Expr.lit` is a value.
* `"name" := expr` or `field := expr` is a computed field.

```scala
val total: Expr[Order, Double] = priceField.expr * qtyField.expr        // a Double times an Int is a Double
val net                         = total - discountField.expr.orElse(Expr.lit(0.0)) // $ifNull when the field is null
val size                        = Expr.cond(qtyField.expr > Expr.lit(10), Expr.lit("bulk"), Expr.lit("single"))

Stage.addFields[Order]("total" := total, "size" := size)
```

The operators are typed by the capability the server needs, the same way filters are:

* Arithmetic compiles on numbers and combines widths the way the server does. An `Int` with a `Long` is a `Long`,
  anything with a `Double` a `Double`, anything with a `BigDecimal` a `BigDecimal`. `/` is always a `Double`.
* A comparison takes two values of one kind, or two numbers.
* The string operators compile on text, the array ones on a collection, the date ones on an `Instant`.

| | |
| --- | --- |
| numbers | `+` `-` `*` `/` `%` `abs` `ceil` `floor` `sqrt` `round` |
| comparison | `equalTo` `notEqualTo` `lt` `lte` `gt` `gte`, or `===` `=!=` `<` `<=` `>` `>=` |
| logic | `&&` `\|\|` `!`, `Expr.cond`, `Expr.switch`, `orElse` |
| text | `++` `toLower` `toUpper` `trimmed` `length` `substring` `split` `matches` |
| arrays | `size` `at` `contains` `concatArrays` `filter` `map` |
| dates | `year` `month` `dayOfMonth` `dayOfWeek` `hour` `minute` `second` `millisecond` `truncated` `formatAs` `plus` `minus` `until` |
| conversion | `asString` `toInt` `toLong` `toDouble` `toDecimal` `toBoolean` `toDate` `typeName` |
| documents | `Expr.document`, `Expr.mergeObjects`, `Expr.root` |
| variables | `Expr.variable` for `let`, `Expr.now`, `Expr.searchScore` / `vectorSearchScore` / `textScore` |

`plus` and `minus` move a date by an `Int` or a `Long` amount of a `DateUnit`. `until` counts the units between two
dates.

`filter` and `map` hand you the element as an expression, and `get` reads a field of it:

```scala
itemsField.expr.filter(item => item.get(itemQty) > Expr.lit(1))
itemsField.expr.map(item => item.get(itemPrice) * item.get(itemQty))
```

The element is MongoDB's `$$this`. Nesting one `filter` or `map` inside another needs `filterAs`/`mapAs` with a name
of its own, so the inner one does not hide the outer. `Expr.array(a, b, c)` builds an array from expressions of one
type.

`Expr.raw` carries any expression the typed API does not model.

Three things the Scala syntax decides, not the library:

* `->` binds tighter than `>`, so a `switch` branch whose condition is a comparison needs parentheses:
  `(qtyField.expr > Expr.lit(10)) -> Expr.lit("big")`.
* ScalaTest's `Matchers` bring a `===` of their own that wins inside a spec. Write `equalTo` there.
* A `let` variable is read with `Expr.variable[Int]("limit")`, which has no field to check the name against.

The [fake](testing.md) does not evaluate expressions. It refuses every stage, projection and filter that holds one,
by name.

## Lookups

`$lookup` has three forms:

* `Stage.lookup` is the equality join on `localField`/`foreignField`.
* `Stage.lookupWith` takes a sub-pipeline that runs against the foreign collection, with `let` binding values from the
  outer document.
* `Stage.lookupWithKeys` does both: it joins on the keys, then narrows what joined with the sub-pipeline. This is the
  concise form MongoDB 5.0 added. Its keys are typed on both sides, so joining fields of different types does not
  compile.

```scala
Stage.lookupWith[Order, User](
  from = "users",
  pipeline = List(Stage.matching(Field.of[User, Int](_.age).gte(18))),
  as = "adults",
  let = Some(BsonDocument("owner", BsonString("$user_id"))),
)

Stage.lookupWithKeys[Order, User, String](
  from = "users",
  localField = Field.of[Order, String](_.userId),
  foreignField = Field.of[User, String](_.id),
  pipeline = List(Stage.matching(Field.of[User, Int](_.age).gte(18))),
  as = "adultOwner",
)

Stage.graphLookup[Order, User, String](
  from = "users",
  startWith = BsonString("$user_id"),
  connectFrom = Field.of[User, String](_.managerId),
  connectTo = Field.of[User, String](_.id),
  as = "chain",
  options = GraphLookupOptions.default[User].withMaxDepth(3).withDepthField("depth"),
)
```

The second type parameter is the **foreign** collection. The sub-pipeline and the `connectFrom`/`connectTo` fields
belong to it, so they are typed against it and not against `A`.

**Which naming the foreign side uses.** Given the collection's *name*, the foreign fields are rendered with the outer
collection's `FieldNaming`. That is fine when a project uses one convention throughout. Given the foreign collection
*itself*, each form takes the name from it and renders the foreign side through its naming. Two collections that
disagree still join on the right fields, and the foreign entity type is inferred:

```scala
Stage.lookupWithKeys(users, Field.of[Order, String](_.userId), Field.of[User, String](_.id), List(Stage.matching(adults)), "adultOwner")
Stage.graphLookup[Order, User, String](users, BsonString("$user_id"), Field.of[User, String](_.managerId), Field.of[User, String](_.id), "chain")
```

`Stage.lookup(users, localField, foreignField, as)` is the typed equality join. `let` and `GraphLookupOptions` are
the last argument on these forms, with an overload that leaves them out.

## `$out` and `$merge`

`$out` and `$merge` write the pipeline's result into a collection. With no options set they render as the bare
collection name, which the server also accepts:

```scala
Stage.out[Order]("archive")                                        // {"$out": "archive"}
Stage.out[Order]("archive", OutOptions.default.inDatabase("cold")) // {"$out": {"db": "cold", "coll": "archive"}}

Stage.merge[Order](
  "archive",
  MergeOptions.default
    .onFields(List("user_id", "seq"))
    .whenMatched(MergeOptions.WhenMatched.KeepExisting)
    .whenNotMatched(MergeOptions.WhenNotMatched.Insert),
)
```

* `onFields` names fields of the **target** collection, so it is a list of stored names and not `Field` values. The
  target's shape is not `A`. A single field renders as a string and several as an array, which is what the server
  expects.
* `MergeOptions` also has `inDatabase` for a target in another database, and `withLet` for variables.
* `aggregate(...).first` does not append its usual `$limit` after a terminal stage, since the server rejects anything
  that follows `$out`/`$merge`.

## Nearest first

`$geoNear` is `$near` as a stage. It sorts by distance, writes each document's distance into a field you name, and,
unlike `$near`, lets any other stage follow. The server takes it only as a pipeline's first stage, and only over a
geospatial index:

```scala
Stage.geoNear(locationField, Geometry.Point(13.405, 52.52), "distance")

Stage.geoNear(
  locationField,
  Geometry.Point(13.405, 52.52),
  "km",
  GeoNearOptions.default[Place].where(openField.equalTo(true)).withMaxDistance(5000).withDistanceMultiplier(0.001),
)
```

* The point is GeoJSON, so distances are in metres.
* `withDistanceMultiplier` rescales what is written, not what `withMinDistance`/`withMaxDistance` read.
* A negative distance is refused before the server sees it.
* The field is always sent as `key`, which the server needs as soon as a collection has more than one geospatial
  index.
* `withIncludeLocs` names a field to receive the location that matched.
* Legacy `2d` coordinate pairs are not modelled. `Stage.raw` carries them.

## Bucketing

`$bucket` takes its boundaries as values of the field being grouped, so they are typed. `default` names the bucket
for everything outside them; without it the server rejects such a document:

```scala
Stage.bucketBy(ageField, Seq(0, 20, 40), default = Some(BsonString("other")))("count" -> Accumulator.count[Person])
```

`$bucketAuto` picks the boundaries itself, aiming for the number of buckets asked for with about as many documents in
each. `bucketAutoRounded` also rounds them to a preferred-number series: `R5` to `R80`, `1-2-5`, `E6` to `E192`, or
powers of two. The server only does that for numbers, so it compiles only on a numeric field:

```scala
Stage.bucketAuto(nameField, 4)("count" -> Accumulator.count[Person])
Stage.bucketAutoRounded(ageField, 5, BucketGranularity.R10)()
```

## Filling gaps and windows

`$densify` fills the gaps in a series, so every step is present whether or not a document was written for it. That is
useful before a window function that would skip the missing rows:

```scala
Stage.densify(ageField, DensifyRange.by(10).within(DensifyBounds.Between(BsonInt32(0), BsonInt32(40))))
Stage.densify(recordedAt, DensifyRange.every(1, DateUnit.Hour).within(DensifyBounds.Partition), Seq(sensorField.path))
```

`$fill` fills the nulls and the missing values a `$densify` leaves behind: with a value, with the last value seen, or
with the line between the neighbours. The last two follow the sort order, so they need a `sortBy`:

```scala
Stage.fill(Sort.asc(recordedAt), partitionBy = Seq(sensorField.path))(
  FillOutput.linear(temperatureField), // numeric fields only
  FillOutput.locf(statusField),
  FillOutput.value(noteField, "none"),
)
```

Where there is nothing to fill from (no value before a gap for `locf`, no neighbour on one side for `linear`), the
server writes an explicit `null` and does not leave the field missing.

`$setWindowFields` computes an accumulator over a span around each document, not over the whole group. The sort gives
a window its direction, so it is required. An output with no `window` covers the whole partition:

```scala
Stage.setWindowFields(Sort.asc(ageField), partitionBy = Some(sensorField.path))(
  "runningTotal" -> WindowOutput(Accumulator.sum(ageField)).over(Window.documents(WindowBound.Unbounded, WindowBound.Current))
)
```

`Window.documents` counts in rows. `Window.range` counts in the sort field's own values, so rows that share a value
fall in the same window. `Window.rangeOver` does the same for a date field measured in a `DateUnit`.

The window functions, which only make sense in a window and never in a `$group`, sit beside the accumulators in the
same output list, as `WindowFunction`s:

```scala
Stage.setWindowFields(Sort.asc(dayField), partitionBy = Some(shopField.path))(
  "total" -> WindowOutput(Accumulator.sum(amountField)),
  "place" -> WindowFunction.rank[Sale],                                  // also denseRank, documentNumber
  "prev"  -> WindowFunction.shift(amountField, by = -1, default = Some(0)),
  "kept"  -> WindowFunction.locf(amountField),                           // also linearFill
  "slope" -> WindowFunction.derivative(amountField, Window.range(WindowBound.At(-1), WindowBound.Current), Some(DateUnit.Hour)),
  "area"  -> WindowFunction.integral(amountField, Window.documents(WindowBound.Unbounded, WindowBound.Current)),
  "trend" -> WindowFunction.expMovingAvg(amountField, 7),                 // or expMovingAvgAlpha(amountField, 0.3)
)
```

* `$derivative` and `$integral` need a window, so it is a parameter and not an option. The others take none.
* `linearFill`, the calculus and the moving average compile only on a numeric field.
* A moving average over fewer than one document, or with an `alpha` outside `(0, 1)`, is refused where it is written.

These stages take their partition fields as `FieldPath`, not `Field`, which is why the examples write
`sensorField.path`. A partition is a list of fields of unrelated types, and `Field[E, ?]` loses the type the path
extension needs.

## Decoding the output

`aggregate` asks for a `BsonDocumentDecoder[B]`, not a full codec. A pipeline's output is read and never written, so
a read model needs no encoder. A `BsonDocumentCodec` satisfies it, and `aggregate[BsonDocument]` works with no codec
at all, which is useful for `$facet` and ad-hoc `$project`s.

`aggregateDirect[B]` is the AST-free counterpart. It asks for a `WireCodec[B]`. On a collection opened with
`getDirectCollection` it decodes the pipeline's output straight off the wire with no `BsonDocument` in between, the
same trip `find` makes there:

```scala
final case class ByAge(_id: Int, total: Int) derives WireCodec

collection.aggregateDirect[ByAge](Seq(Stage.groupBy(ageField)("total" -> Accumulator.count[User]))).all
```

* It carries the direct path's strictness. Every field the output type declares has to be present, as for an entity
  read through `getDirectCollection`. A model with a field the pipeline does not produce is a decode error, not a
  default. `attempting` reports it per document.
* On a collection opened with `getCollection` the same call still works: the `WireCodec` is bridged to a document
  codec. The method is about the codec you have, not about which constructor you used.

For pipelines that return many documents, `aggregateDirect` can save substantial decoding work. In the
[benchmarks](../BENCHMARKS.md#read-large-results-directly), reading 10,000 documents took **10.4 ms** and 15.2 ms through
the bridge, with less than half of the garbage. At ten documents the difference was within the noise.

## Pipelines on a database

A pipeline that starts from no collection runs on the database: `$documents`, or `$currentOp` on `admin`. Its first
stage is raw, and the rest are the usual ones, rendered as written unless you pass a `FieldNaming`:

```scala
admin.aggregate[BsonDocument](Seq(Stage.raw[BsonDocument](BsonDocument.parse("""{"$currentOp": {"allUsers": true}}""")))).all
```

## Command options

`aggregate` also takes `commandOption(name, value)`. It sets a field of the `aggregate` command that has no method of
its own, so a new server option does not have to wait for a release. MongoDB 8.2's `rawData`, for example, reads a
time series collection's buckets as they are stored:

```scala
measurements.aggregate[BsonDocument](Nil).commandOption("rawData", BsonBoolean(true)).all
```

* The last value given for a name wins.
* The driver keeps some names for itself, such as `cursor`, `explain` and `maxTimeMS`, and refuses them in `F`.
* A name the server does not know comes back as its error.
* For a field that has a method here, use the method.
* It sends what it is given, so keep outside input away from it.
