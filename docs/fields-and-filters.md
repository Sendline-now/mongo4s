# Fields and filters

[← back to the README](../README.md) · [all guides](README.md)

A `Field[E, A]` is a typed path to a value of type `A` in a document of type `E`. Filters, updates, sorts,
projections and indexes are all built from fields.

```scala
val adults = Field.of[User, Int](_.age).gte(18)
val named  = Field.of[User, String](_.name).equalTo("Jenna") && adults
val setAge = Field.of[User, Int](_.age).set(27)
val city   = Field.of[Order, String](_.address.city).equalTo("Barcelona") // dotted paths from nested selectors
```

* [Field selectors](#field-selectors)
* [Stored names: map keys, array positions, `_id`](#stored-names-map-keys-array-positions-_id)
* [Reaching into nested documents and arrays](#reaching-into-nested-documents-and-arrays)
* [Filter operators](#filter-operators)
* [Operators that need one kind of field](#operators-that-need-one-kind-of-field)
* [Matching array elements](#matching-array-elements)
* [Combining filters, and empty lists](#combining-filters-and-empty-lists)
* [Values are compared as values](#values-are-compared-as-values)
* [Geospatial filters](#geospatial-filters)

## Field selectors

`Field.of[E, A](_.someField)` is a macro that reads the selector at compile time. There are no strings and no
reflection.

* Each segment is checked against the case class it is selected from. `_.name.length` and `_.items.head.sku` are
  compile errors, not paths that render and match nothing.
* The selector has to start from its own parameter. `_ => other.id` does not compile.
* `Field.of[User](_.age)` names only the entity and infers the field type: it is a `Field[User, Int]`. This form is
  convenient for a repository that keeps its fields in `val`s.
* Selector-derived names are spelled through the collection's [`FieldNaming`](codecs.md#field-naming). Under
  `snakeCase`, `_.firstName` renders `first_name`.

## Stored names: map keys, array positions, `_id`

Some names are already what the document stores: a map key, an array position, `_id`, or a shape that has no case
class. They go through `at`, `/` or `Field.stored`, and are used verbatim:

```scala
val totals = Field.of[Order, Map[String, Int]](_.totals)
val eur    = totals.at("EUR")                         // "totals" is renamed, "EUR" is not
val first: Field[Order, Item] = itemsField / "0"      // any other stored segment
val id     = Field.stored[Order, ObjectId]("_id")
```

* A stored segment is never renamed. Under `snakeCase`, `addressField / "zipCode"` renders `address.zipCode`,
  whatever the codec wrote.
* `at` refuses a key that contains a dot, starts with `$` or is empty. MongoDB reads a dot as a step into a nested
  document and a leading `$` as an operator, so no path reaches such an entry. The codec still stores and reads such
  a map whole.
* `at` also works for a map keyed by a type that has a [`KeyCodec`](codecs.md#collections-and-maps).

## Reaching into nested documents and arrays

To go on into the fields of a case class held in an `Option`, or in the elements of a collection, `/` takes that
class's own `Field`. Every segment it adds is derived, so it follows the naming:

```scala
val anySku: Field[Order, String] = itemsField / Field.of[Item, String](_.sku) // "items.sku"
```

* The same `/` crosses an `Option[Address]` and an `Option[List[Item]]`. A field that holds neither a document nor a
  collection of documents does not compile.
* Through an array, the path reads the way MongoDB reads it: a filter matches when any element does, and a sort takes
  the smallest or largest element. So it serves filters, sorts, projections and indexes.
* An update names the elements it changes with `each`, `matched` or `where`. See
  [Updating array elements](updates.md#updating-array-elements).
* The array operators (`contains`, `push`, `elemMatch`, …) apply to an optional collection as they do to the
  collection itself.

## Filter operators

```scala
ageField.gte(13) && ageField.lte(19)     // $and
ageField.notIn(List(40, 41, 42))         // $nin
tagsField.contains("urgent")             // array membership
tagsField.containsAll(List("a", "b"))    // $all
tagsField.hasSize(3)                     // $size
nameField.regex("^A")                    // $regex
scoreField.exists                        // $exists
scoreField.hasType(BsonTypeName.Int)     // $type
scoreField.hasAnyType(BsonTypeName.Int, BsonTypeName.Long) // $type over several types
totalField.mod(4, 1)                     // $mod
flagsField.bitsAllSet(4)                 // $bitsAllSet — also $bitsAnySet, $bitsAllClear, $bitsAnyClear
Filter.text[User]("scala")               // $text
Filter.text[User]("Café", TextSearchOptions.default.withCaseSensitive(true)) // $text, $caseSensitive
Filter.expr(totalField.expr > limitField.expr) // $expr, typed — see Aggregation expressions
Filter.expr[User](someBsonDocument)      // $expr, raw
Filter.jsonSchema[User](schema)          // $jsonSchema
locationField.near(berlin, maxDistance = Some(1500)) // $near — also $nearSphere
locationField.within(GeoShape.Within(area))          // $geoWithin
areaField.intersects(point)                          // $geoIntersects
```

Also available: `equalTo`, `notEqualTo`, `gt`, `gte`, `lt`, `lte`, `in`, `notExists`, and `!filter` for a negation.
The comparisons have symbolic aliases that build the same `Filter`: `===`, `=!=`, `>`, `>=`, `<`, `<=`.

`Filter.expr` takes an [aggregation expression](aggregation.md#aggregation-expressions).
`Filter.text` is explained with its sort in [Queries](queries.md#text-search).

## Operators that need one kind of field

An operator that only means something for one kind of field compiles only on that kind. On any other field it is a
compile error, not a filter the server accepts and that matches nothing.

| Operator | Compiles on |
| --- | --- |
| `regex` | text: a `String`, an `Option[String]` or a collection of strings |
| `mod` | a number |
| `hasSize` | a collection |
| the `$bits` operators | an integer: `Int`, `Long`, or either in an `Option` |

`hasType` takes a `BsonTypeName`, not a string. The values are MongoDB's own `$type` aliases, such as `"object"` for
a document, `"binData"` or `"javascriptWithScope"`. They are easy to misspell into a filter that matches nothing, so
the enum spells them for you. `BsonTypeName.of(bsonValue)` names the type of a value you already have.

## Matching array elements

Conditions combined on the array path alone can be satisfied by *different* elements. `elemMatch` requires one
element to satisfy all of them:

```scala
val bigOrder = itemsField.elemMatch(
  Field.of[Item, String](_.sku).equalTo("abc") && Field.of[Item, Int](_.quantity).gt(2)
)
```

An array of scalars has no fields to name, so `Field.self[A]` stands for the element itself. A condition on it
renders as the bare operator, and conditions joined with `&&` merge into one document. That is how `$elemMatch` takes
a range that a single comparison could not:

```scala
val inRange = scoresField.elemMatch(Field.self[Int].gte(80) && Field.self[Int].lt(85))
// {"scores": {"$elemMatch": {"$gte": 80, "$lt": 85}}}
```

## Combining filters, and empty lists

* `&&` is `$and`, `||` is `$or`. A chain `a && b && c` renders as one flat `$and`, not each one nested in the next.
* `Filter.and` and `Filter.or` fold `Filter.all` and `Filter.none` away and never emit a one-element `$and`.
* For many conditions, use `Filter.and(conditions*)` or `Filter.or(conditions*)`. A chain of `&&`, `||` or `and`
  copies what it has so far at every step, which shows from a few hundred conditions on. The same holds for updates:
  use `Update.combine(changes*)`.

The empty lists answer what the server answers:

| Call | Matches |
| --- | --- |
| `field.in(Nil)` | nothing (`Filter.none`), not "everything" |
| `field.notIn(Nil)` | everything |
| `field.containsAll(Nil)` | nothing, the way `$all: []` does |

Matching nothing renders as `{"_id": {"$in": []}}`, and so do `Filter.Or(Nil)` and `!Filter.all`. Every collection
has an index on `_id`, so the server answers it without scanning the collection, whichever field the empty `in` was
on.

## Values are compared as values

`equalTo` on a document or a regular expression renders as `$eq`. A key like `$ne` in a `Map` that came from outside
stays a key and is not run as an operator.

The server has no such form inside `in`, `notIn` and `containsAll`: a regular expression in their list matches
strings, as `$in` documents.

`Filter.Raw` and [`commandOption`](aggregation.md#command-options) send what they are given, so keep outside input
away from them.

## Geospatial filters

The geospatial operators take GeoJSON `Geometry` values: `Point`, `LineString`, `Polygon` and the `Multi*` forms,
with longitude first, as MongoDB expects.

* A polygon's rings have to close. A ring that does not repeat its first point is refused, not sent for the server
  to reject.
* `$geoWithin` also takes the legacy `2d` shapes through `GeoShape.Centre`, `CenterSphere` and `Box`.
* `$near` sorts by distance and needs a geospatial index. Distances are in metres for GeoJSON.
* The server refuses `$near` inside `$or` and inside an aggregation `$match`. Use `Stage.geoNear` as a pipeline's
  first stage there. See [Nearest first](aggregation.md#nearest-first).
* `$geoWithin` needs neither an index nor a sort, so it is the cheaper choice when you only want containment.
