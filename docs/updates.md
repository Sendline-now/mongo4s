# Updates and writes

[← back to the README](../README.md) · [all guides](README.md)

An `Update[E]` is built from [fields](fields-and-filters.md), the same way a filter is, and passed to `updateOne`,
`updateMany`, `findOneAndUpdate` or a bulk write.

```scala
val birthday = Field.of[User, Int](_.age).inc(1)
val renamed  = Update.combine(Field.of[User, String](_.name).set("bob"), birthday)

collection.updateOne(Field.of[User, String](_.id).equalTo("1"), renamed) // F[UpdateResult]
```

* [Update operators](#update-operators)
* [Rules the operators follow](#rules-the-operators-follow)
* [Combining updates](#combining-updates)
* [Updating from the document's own values](#updating-from-the-documents-own-values)
* [Pushing onto arrays](#pushing-onto-arrays)
* [Updating array elements](#updating-array-elements)
* [Write options](#write-options)
* [Inserts](#inserts)
* [Find-and-modify](#find-and-modify)
* [Bulk writes](#bulk-writes)
* [Writing across collections at once](#writing-across-collections-at-once)
* [Write results](#write-results)

## Update operators

```scala
ageField.set(31)                  // $set
ageField.inc(1)                   // $inc — also $mul, $min, $max
nameField.unset                   // $unset
scoreField.set(None)              // $unset too, the way the codec leaves a None out; scoreField.setNull writes null
tagsField.push("vip")             // $push — also $pull, $addToSet, and the $each variants
itemsField.pullWhere(qtyField.lt(1))         // $pull by a condition on the elements
scoresField.pullWhere(Field.self[Int].gte(6)) // ...or on a scalar element itself
Update.setOnInsert(nameField, "") // $setOnInsert, for merge-style upserts
Update.rename(oldField, newField) // $rename — also currentDate, popFirst/popLast
Update.pullAll(tagsField, List("a", "b"))     // $pullAll; Update.addAllToSet is $addToSet with $each
Update.currentTimestamp(syncedField) // $currentDate as a BSON timestamp, on a Field[E, BsonTimestamp]
flagsField.bitOr(4)               // $bit — also bitAnd, bitXor
```

Each operator is available as a method on the field and as a function on `Update`.

## Rules the operators follow

**`None`.** `field.set(None)` renders `$unset`, so a document updated to `None` has the shape of one inserted with it
by the default codec. `field.setNull` writes an explicit `null`. `setOnInsert(None)` adds nothing to the update. More
in [Absent `Option` fields](codecs.md#absent-option-fields).

**`pull`.** `pull(value)` removes the elements equal to the value. When the element is a document, that means the
whole document: pulling `Item("pen", None)` leaves `Item("pen", Some("gift"))` in place. To remove by some of the
fields, use `pullWhere`.

**Numeric operators apply to numeric fields.** `Update.inc(nameField, 1)` does not compile.

* An `Option`-typed field takes the unwrapped value: `scoreField.inc(5L)` on a `Field[User, Option[Long]]`. `None` has
  no numeric encoding, and `$inc` by zero would be a write that does nothing.
* A numeric operator takes the field's own type. On a `Field[User, Int]` only an `Int` compiles; `inc(1L)` and
  `mul(1.5)` do not. So `mongo4s` never changes the stored width.
* The **server** can still change it. An `$inc` that overflows an `Int32` is stored as an `Int64`, silently. A value
  that no longer fits the modelled `Int` is then a decode error naming the value: `2147483711 is out of range for Int`.
  Model a counter that can grow as `Long`, and read a field whose stored width you do not control as the widest type
  it can reach.

**`$min` and `$max`** take any type MongoDB orders, such as a date, a string or an `ObjectId`, because that is what
the server compares. `$inc` and `$mul` stay numeric.

**`$bit`** works on integers only. It compiles on an `Int` or `Long` field, or either in an `Option`, and takes a mask
of the field's own width. A missing field counts as zero, the way the server counts it.

**An empty update throws.** An update that would produce no operators throws instead of sending `{}`. MongoDB rejects
it, and failing at the call site is better than a write that does nothing.

## Combining updates

`Update.combine(a, b)` and `a.and(b)` merge operators of the same name into one sub-document, so setting two fields
produces one `$set`.

`Update.Raw` carries operators the typed API does not model, and merges the same way:

```scala
Update.set(nameField, "bob").and(Update.Raw[User](BsonDocument("$unset", BsonDocument("legacyNickname", BsonString("")))))
// {"$set": {"name": "bob"}, "$unset": {"legacyNickname": ""}}
```

Rendering never mutates the document you handed to `Raw`. The same value can be reused across updates and rendered
under more than one `FieldNaming`.

**One change per path.** One operator document holds one change per path, so merging cannot keep two:
`Update.inc(n, 1).and(Update.inc(n, 2))` would send only the second. Such an update is refused when it renders. So is
one whose paths overlap across operators, such as `set(name)` with `unset(name)`, or `unset(notes)` with a `set` on
`notes.0.rank`. The server would refuse those anyway, one round trip later.

## Updating from the document's own values

An update that computes from the document itself is a pipeline, not operators. Examples are a field built from two
others, or a value run through an aggregation expression.

```scala
val exclaimed = Update.pipeline(
  Stage.addFields[User]("name" := Field.of[User, String](_.name).expr ++ Expr.lit("!"))
)

collection.updateMany(Filter.all, exclaimed)
```

* `Update.pipeline` takes the stages the server accepts in an update: `$addFields`, `$project`, `$unset`,
  `$replaceRoot`, `$replaceWith`, or a `Stage.raw`. It refuses any other.
* The values are [aggregation expressions](aggregation.md#aggregation-expressions).
* `updateOne`, `updateMany`, `findOneAndUpdate` and a bulk `UpdateOne`/`UpdateMany` all take a pipeline.
* Two pipelines `and` into one. A pipeline and an operator update do not combine, because the server takes one or the
  other.

## Pushing onto arrays

`pushAll` takes a `PushOptions[A]` with MongoDB's `$each` modifiers: `$slice`, `$sort` and `$position`. A common use
is a capped, ordered log kept by the server:

```scala
tagsField.pushAll(List("vip"), PushOptions.default[String].sortedAscending.withSlice(10))
// {"$push": {"tags": {"$each": ["vip"], "$slice": 10, "$sort": 1}}}
```

`$sort` has two shapes, and setting one clears the other:

* `sortedAscending`/`sortedDescending` for arrays of scalars, which the server sorts as bare values;
* `sortedBy(Sort[A])` for arrays of documents. `PushOptions.default[Note].sortedBy(Sort.desc(rankField))` renders
  `"$sort": {"rank": -1}`.

## Updating array elements

The positional operators are methods on an array field. Each gives a field of the element type, and `/` with another
`Field` reaches into the element. The path is spelled through the collection's `FieldNaming`, like every other
selector.

`each` is `$[]`, every element:

```scala
val orderId  = Field.of[Order, String](_.id)
val items    = Field.of[Order, List[Item]](_.items)
val quantity = Field.of[Item, Int](_.quantity)

collection.updateOne(orderId.equalTo("1"), Update.set(items.each / quantity, 0))
```

`matched` is `$`, the first element the query matched. The query has to match one:

```scala
collection.updateOne(items.elemMatch(Field.of[Item, String](_.sku).equalTo("abc")), Update.inc(items.matched / quantity, 1))
```

`where` is `$[identifier]`, the elements an *array filter* selects. The identifier is a `Field.element`. The same value
builds both the update path and the filter, so the two cannot drift apart:

```scala
val low = Field.element[Item]("low")

collection.updateOne(
  orderId.equalTo("1"),
  Update.set(items.where(low) / quantity, 100),
  UpdateOptions.default.withArrayFilters(Seq((low / quantity).lt(3))),
)
// {"$set": {"items.$[low].quantity": 100}} with arrayFilters [{"low.quantity": {"$lt": 3}}]
```

* On an array of scalars the element is the value itself: `scores.where(high)` with `high.gte(90)` as its filter.
* An identifier has to be a lowercase letter followed by letters and digits. Anything else is refused when it is
  built, because the server would refuse it.
* `where` given anything but such an identifier is refused too. `Field.self` would render `$[]`, which is `each`.

## Write options

Every write takes an immutable options value, built by chaining from `default`. New options are added to these
types, so a write method's signature does not have to grow.

```scala
UpdateOptions.default                                     // nothing set
UpdateOptions.upsert                                      // shorthand for default.withUpsert
UpdateOptions.upsert.withArrayFilters(Seq(elementQty.lt(3)))
UpdateOptions.default.withCollation(caseInsensitive).withComment("nightly reconcile")

collection.deleteMany(filter, DeleteOptions.default.withCollation(caseInsensitive))
collection.count(filter, CountOptions.default.withSkip(20).withLimit(10))
```

| Method | Options type |
| --- | --- |
| `updateOne`, `updateMany` | `UpdateOptions` |
| `replaceOne` | `ReplaceOptions` |
| `deleteOne`, `deleteMany` | `DeleteOptions` |
| `count` | `CountOptions` |
| `insertOne`, `insertMany` | `InsertOneOptions`, `InsertManyOptions` |
| `findOneAndUpdate`, `findOneAndReplace`, `findOneAndDelete` | `FindOneAndUpdateOptions[A]`, `FindOneAndReplaceOptions[A]`, `FindOneAndDeleteOptions[A]` |
| `bulkWrite` | `BulkWriteOptions` |

What the update, replace, delete and count options carry:

* `collation`, `hint` and `comment` on all of them;
* `let` variables on every write, which an `$expr` reads as `Expr.variable`;
* `bypassDocumentValidation` on the two that write whole documents (`UpdateOptions`, `ReplaceOptions`);
* `limit`, `skip` and `maxTime` on `CountOptions`.

Each operation family has its own type on purpose. `upsert` means nothing on a delete, and a shared type that offered
it there would let you write a request the server cannot answer.

**`sort` on `updateOne` and `replaceOne`.** `UpdateOptions` and `ReplaceOptions` take a `sort`, which picks the one
document that is changed when the filter matches several (MongoDB 8.0+):

```scala
collection.updateOne(Filter.all, Update.set(nameField, "oldest"), UpdateOptions.default.withSort(Sort.asc(ageField)))
```

It means nothing to `updateMany`, which changes every match. `updateMany` refuses a `sort`; the driver would drop it
without a word.

## Inserts

`InsertOneOptions` and `InsertManyOptions` carry `comment` and `bypassDocumentValidation`.

An `insertMany` is ordered by default and stops at the first document that fails. `InsertManyOptions.unordered` has
the server carry on past it. The `BulkWriteFailed` it raises lists every failure, with the count of what landed:

```scala
collection.insertMany(users, InsertManyOptions.unordered)
```

### Inserting a stream

`insertAll` writes a stream as `insertMany` calls of `chunkSize` documents (500 by default), one after another, and
returns how many it wrote. Memory stays at one chunk however long the stream is:

```scala
collection.insertAll(users, chunkSize = 1000)   // users: S[User], from any of the four runtimes
```

* A failing chunk stops the stream.
* `BulkWriteFailed.failureIndexes` gives the zero-based positions from the start of the stream as `Long`s, in the same
  order as `failures`. The driver's `Int` positions and `BulkFailure.index` stop at `Int.MaxValue`.
* `result.insertedCount` includes earlier chunks and the successful writes in the failing chunk.
* With `InsertManyOptions.unordered`, later documents in the failing chunk may have succeeded, so the count alone
  cannot tell you where to resume.
* A `chunkSize` below one is refused.

## Find-and-modify

`findOneAndUpdate`, `findOneAndReplace` and `findOneAndDelete` change one document and return it. Their options carry
the entity type because `sort` and `projection` do.

```scala
collection.findOneAndUpdate(filter, update)                                          // the updated document
collection.findOneAndUpdate(filter, update, FindOneAndUpdateOptions.default[User].returningPrevious)
collection.findOneAndUpdate(filter, update, FindOneAndUpdateOptions.upsert[User].withSort(Sort.asc(ageField)))
```

* `returnUpdated` defaults to true. `returningPrevious` asks for the document as it was.
* They carry `collation`, `hint`, `maxTime` and `comment` as well, and the update and replace ones
  `bypassDocumentValidation`.
* One that runs past its `maxTime` fails with `MongoError.ExecutionTimeout` and changes nothing.

## Bulk writes

`bulkWrite` takes a `Seq[WriteCommand[E]]`: `InsertOne`, `ReplaceOne`, `UpdateOne`, `UpdateMany`, `DeleteOne` and
`DeleteMany`. They carry the same `Filter` and `Update` values the single-document calls take:

```scala
collection.bulkWrite(
  Seq(
    WriteCommand.InsertOne(User("2", "Bob", 41)),
    WriteCommand.updateOne(named, setAge), // lowercase helpers default upsert = false
    WriteCommand.DeleteMany(ageField.lt(0)),
  )
)
```

* Commands run in the order given. `BulkWriteOptions.unordered` lets the server carry on past one that fails.
* `BulkWriteOptions` carries `comment`, `bypassDocumentValidation` and `let` for the whole bulk.
* The delete commands take a `DeleteOptions`: `WriteCommand.deleteOne(filter, DeleteOptions.default.withHint(byAge))`.
* `BulkWriteResult.upsertedIds` is keyed by each command's position in the sequence.
* A failure is a `MongoError.BulkWriteFailed`. It names each failed command by its index, and its `result` is what the
  others wrote.

## Writing across collections at once

MongoDB 8.0 can write to several collections, in several databases, in one command: the client-level `bulkWrite`.
Each collection turns its own `WriteCommand` into a write addressed to it, with its own codec and naming, and the
client sends them together:

```scala
client.bulkWrite(
  List(
    users.write(WriteCommand.InsertOne(User("3", "Cleo", 28))),
    orders.write(WriteCommand.updateOne(orderId.equalTo("1"), Update.inc(totalField, 5))),
  )
)
```

* It takes the same `BulkWriteOptions` and returns a `ClientBulkWriteResult` of counts.
* A failure is a `MongoError.ClientBulkWriteFailed`, naming each failed write by its position and carrying the partial
  result.
* A `comment`, `let` or `bypassDocumentValidation` belongs to the whole bulk here. Setting one on a single command's
  options is refused, not dropped.
* It is not a transaction: the writes before a failure stay. It runs inside one, through `withTransaction`, when they
  must land together.

## Write results

Writes report what happened.

| Result | Carries |
| --- | --- |
| `UpdateResult` | `matchedCount`, `modifiedCount`, `upsertedId` |
| `DeleteResult` | `deletedCount` |
| `BulkWriteResult` | all four counts and `upsertedIds`, keyed by the position of the command |
| `InsertOneResult`, `InsertManyResult` | the stored `_id`s |

`UpdateResult` is the only way to tell "matched but unchanged" from "nothing matched", or to recover the id an upsert
generated:

```scala
val result = collection.updateOne(filter, update, UpdateOptions.upsert)
result.map(r => if r.wasUpserted then r.upsertedId else None)
```

### `upsertedId` is the document's `_id`, not your primary key

It is reported only when the upsert inserted. An upsert that matched reports `matchedCount = 1` and `None`. Whether
the `_id` is anything you recognise depends on where your key lives:

| `PrimaryKey` | what ends up in `_id` | `upsertedId` | same as your `K`? |
| --- | --- | --- | --- |
| `single("id")(_.id)` — key on a plain field | generated by the server | `BsonObjectId` | **no** — different value *and* different type |
| `storedId(_._id)` — key **is** `_id` | your key | `BsonString("k1")` | yes |
| `WithId[ObjectId, E]` | the `ObjectId` you constructed it with | that same `ObjectId` | yes |

These are three common arrangements, not a rule: `_id` and `K` are independent. What lands in `_id` is decided by the
**entity's codec**. `PrimaryKey` only decides what the repository filters on. If they disagree, `upsertedId` is
neither:

```scala
final case class Doc(_id: String, tenant: String, name: String) derives MedeiaDocumentCodec
object Doc:
  given PrimaryKey[Doc, String] = PrimaryKey.single("tenant")(_.tenant)

repo.upsert(Doc("d1", "tenant-A", "x"))  // K is "tenant-A"; upsertedId is BsonString("d1")
```

`_id` can also be an `Int`, a whole subdocument, or pinned by the filter: `_id` equality in an upsert's filter is
copied into the document the server creates. That is why the type is `BsonValue`. At the collection level there is no
`K` to narrow it to, and at the repository level the key is not what the field holds.

`Repository.insertOne` returns `K` for this reason. The key comes from the entity, which is right in every
arrangement above.

All of this holds for `collection.replaceOne`/`updateOne` with `upsert` and for `Repository.upsert`/`upsertMany`. The
repository builds the same command.

### Unacknowledged writes

Under an unacknowledged write concern (`w=0`) the server sends nothing back, so every result comes back empty: zero
counts, `None` for the ids. That cannot be told apart from a write that matched nothing. Nothing throws, so the write
path stays usable. If you need to tell the two apart, do not use `w=0`.

`Repository.insertOne`/`insertMany` are the one exception. Their key comes from the entity you passed, never from the
server, so they still return it under `w=0`. A write that failed silently returns a key just the same, which is what
`w=0` asks for.
