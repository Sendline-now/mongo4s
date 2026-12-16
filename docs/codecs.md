# BSON codecs

[← back to the README](../README.md) · [all guides](README.md)

A collection is opened with a codec for its entity. The default is `WireCodec`, derived from the case class:

```scala
import mongo4s.bson.direct.WireCodec

final case class Address(city: String, zip: String) derives WireCodec
final case class Person(id: String, name: String, tags: List[String], address: Address) derives WireCodec

sealed trait Shape derives WireCodec
object Shape:
  final case class Circle(radius: Double)                   extends Shape derives WireCodec
  final case class Rectangle(width: Double, height: Double) extends Shape derives WireCodec
```

* [The backends](#the-backends)
* [`WireCodec`: the direct path](#wirecodec-the-direct-path)
* [Nothing derives without being asked](#nothing-derives-without-being-asked)
* [Built-in types](#built-in-types)
* [Collections and maps](#collections-and-maps)
* [Strictness: fields and numbers](#strictness-fields-and-numbers)
* [Field naming](#field-naming)
* [Renaming or skipping one field](#renaming-or-skipping-one-field)
* [Sealed traits and enums](#sealed-traits-and-enums)
* [Absent `Option` fields](#absent-option-fields)
* [Missing fields and case-class defaults](#missing-fields-and-case-class-defaults)
* [Writing a codec by hand](#writing-a-codec-by-hand)
* [`ScalarWireCodec`: one codec for documents and for queries](#scalarwirecodec-one-codec-for-documents-and-for-queries)
* [`Either[A, B]`](#eithera-b)
* [`cats.data` support](#catsdata-support)
* [Codecs and the driver's registry](#codecs-and-the-drivers-registry)

## The backends

Every codec produces either a `mongo4s.bson.BsonDocumentCodec[A]` (entity ⇄ `org.bson.BsonDocument`) or a
`WireCodec[A]` for the AST-free path. Bring whichever backend fits. `mongo4s` never registers a global
`CodecProvider`, so backends never collide inside one process.

| Module | Backend | Notes |
| --- | --- | --- |
| `mongo4s-bson-direct` | [mongo4s itself](https://github.com/sendline-now/mongo4s/tree/main/bson/direct/src) | `WireCodec[A]`, AST-free; comes with `mongo4s-core` |
| `mongo4s-bson-medeia` | [medeia](https://github.com/medeia/medeia) | `derives BsonDocumentCodec` |
| `mongo4s-bson-zio` | [zio-bson](https://github.com/zio/zio-bson) | `zio.bson.BsonCodec` (add `zio-schema-bson` yourself to derive one from a `Schema`) |
| `mongo4s-bson-calypso` | [calypso](https://github.com/m2-oss/calypso) | hand-written `forProductN` codecs |
| `mongo4s-bson-cats-data` | [cats-core](https://typelevel.org/cats/) | `BsonEncoder`/`BsonDecoder`/`WireCodec` for `NonEmptyList`/`Chain`/`NonEmptyVector`/`NonEmptySet`/`NonEmptyMap`, `WireCodec` for `Ior` |

A `WireCodec` goes with `getDirectCollection`, and a `BsonDocumentCodec` with `getCollection`. `Filter`, `Update` and
`Field` construction is identical whichever codec backs the collection.

The bridges are imported as `mongo4s.bson.medeia.MedeiaInstances.given`, `mongo4s.bson.ziobson.ZioBsonInstances.given`
and `mongo4s.bson.calypso.CalypsoInstances.given`.

## `WireCodec`: the direct path

`medeia`, `zio-bson` and `calypso` all build an intermediate `org.bson.BsonValue` tree before it reaches the driver.
`WireCodec[A]` skips that. It is derived via `Mirror` and writes straight to the driver's own streaming
`BsonWriter`/`BsonReader`, the same low-level SPI jsoniter-scala uses for JSON. No `BsonDocument` is built, on either
side.

Products, `Option`, `Either`, nested case classes, sealed traits and enums (via a `_type` discriminator field, written
first), and self- or mutually-recursive types all derive. Recursive derivation is deferred behind a `lazy val`
internally, so a type's own `given` never forces itself during construction.

`getDirectCollection` registers the derived codec with the driver via `CodecRegistries.fromCodecs(...)`. Then
`insert/find/replace/update/delete/bulkWrite` read and write `A` itself, with no `BsonDocument` built for the entity.
Filters, updates, `selectAs`, `attempting` and change events still are documents:

```scala
import mongo4s.bson.direct.WireCodec
import mongo4s.repositories.BaseMongoRepository

final case class Person(id: String, name: String, age: Int) derives WireCodec
object Person:
  given PrimaryKey[Person, String] = PrimaryKey.single("id")(_.id)

for
  db         <- client.getDatabase("myapp")
  collection <- db.getDirectCollection[Person]("people")
  repo        = BaseMongoRepository(collection)
  _          <- repo.insertOne(Person("1", "bob", 30))
yield ()
```

Which path each read takes:

* `find` and the writes use the `WireCodec` directly.
* `aggregate` decodes through `BsonDocumentCodec`, because its output shape is not `A`.
  [`aggregateDirect`](aggregation.md#decoding-the-output) is the AST-free counterpart for an output that has a
  `WireCodec`.
* `distinct` goes through `BsonDecoder`, which reads one `BsonValue` per result and not a document, so there is no
  tree to skip.

## Nothing derives without being asked

A type gets a `WireCodec` from `derives WireCodec`, from a `given` you wrote, or from an existing
`BsonEncoder`/`BsonDecoder` pair. It never gets one from merely being a case class.

* A field whose type you forgot to model is a compile error naming that type, not a codec invented for it.
* An `opaque type` keeps whatever representation you give it. It does not borrow the one underneath.
* The exception is the cases of an `enum` or the leaves of a sealed trait. They cannot carry `derives` themselves, so
  the sum derives them. `circe` draws the same line.

```scala
final case class Address(city: String) derives WireCodec
final case class Person(name: String, address: Address) derives WireCodec  // Address must have one

opaque type UserId = String
object UserId:
  given WireCodec[UserId] = ScalarWireCodec[String].imap(apply)(_.value)   // yours, not String's

enum Shape derives WireCodec:   // Circle and Square derive with it
  case Circle(radius: Double)
  case Square(side: Double)
```

## Built-in types

| Type | Stored as |
| --- | --- |
| `String`, `Int`, `Long`, `Double`, `Boolean` | the matching BSON type |
| `BigDecimal` | `Decimal128` |
| `Instant` | a BSON date |
| `ObjectId` | `ObjectId` |
| `UUID` | a string |
| `Float`, `Short`, `Byte` | a double, an int, an int, as the Java driver writes them |
| `Char` | a one-character string |
| `Array[Byte]` | a binary of subtype 0, not an array of numbers |

These are read and written natively, in the same BSON representation the `BsonEncoder`/`BsonDecoder` path uses. The
server indexes and range-compares them as it would on a collection opened with `getCollection`.

* A BSON date holds milliseconds, so an `Instant` loses anything finer on the way in.
* A `UUID` is also read from the binary subtype 4 other drivers write. A legacy subtype 3 is refused, since nothing in
  it says which byte order wrote it.
* `Float`, `Short`, `Byte` and `Char` read every width the others read. They refuse a value outside their range
  (`40000` into a `Short`) or a string that is not one character.
* Any binary subtype reads as its bytes into an `Array[Byte]`.
* Any *other* type with an existing `BsonEncoder`/`BsonDecoder` bridges automatically, at the cost of one `BsonValue`
  per field.
* `BigInt`, `LocalDateTime`, `OffsetDateTime`, `ZonedDateTime`, `Duration` and `LocalDate` have no default. BSON has
  several ways to hold each, and picking one for you would be a guess.

### Other representations

Where a collection already stores one of these another way, `ScalarWireCodec` has the common alternatives ready to be
made the given:

* `instantAsEpochMillis`, `instantAsEpochSeconds`, `instantAsIsoString`;
* `uuidAsBinary`;
* `localDateAsString` (`2026-10-31`) and `localDateAsDate(zone)` (the start of that day in `zone`, UTC unless given).

```scala
given ScalarWireCodec[Instant]   = ScalarWireCodec.instantAsEpochSeconds
given BsonEncoder[Instant]       = ScalarWireCodec.instantAsEpochSeconds.toBsonEncoder
given ScalarWireCodec[LocalDate] = ScalarWireCodec.localDateAsDate()
```

The second line matters for a type the library already encodes. Queries take `Instant`'s own `BsonEncoder`, a BSON
date, before a `ScalarWireCodec` of yours. Without that line a filter on such a field would compare a date with a
number. A type with no encoder of its own, like `LocalDate`, needs no second line.

## Collections and maps

* `List`/`Vector`/`Seq`/`Set`/`Array` write a real BSON array.
* Every *other* `Iterable` collection with a `scala.collection.Factory` (`Queue`, `ArraySeq`, `ListSet`, `LazyList`,
  `SortedSet`/`TreeSet` given an `Ordering`, …) gets an array-shaped `WireCodec` too, generically.
* `Map[String, A]` writes a real `BSON` document keyed by its own keys.
* A map keyed by anything else is the same document, with each key written as a string by its `KeyCodec`. `Int`,
  `Long` and `UUID` have one. So does any type whose `ScalarWireCodec` writes a string, such as an enum stored by its
  value, so `Map[Provider, Score]` needs nothing of its own.
* A stored key that does not read back fails the decode under that key's name.
* `field.at(key)` reaches one entry of such a map in a query, as it does for a `String` key. A few keys cannot be
  reached by a path; see [Stored names](fields-and-filters.md#stored-names-map-keys-array-positions-_id).

## Strictness: fields and numbers

**Every modelled field has to be present**, unless its decoder supplies a default, which `Option` does. That is the
trade for the speed of the direct path. So a **projection that drops a field the entity declares cannot be read
back** through the entity's own codec. Use [`selectAs`](queries.md#partial-reads) for that, or `getCollection` with a
`BsonDocumentCodec` of your own.

**Numeric widths are not strict.** A document that stores `42` as an Int32 where the model says `Long` (written by
`mongosh`, by a `$inc`, or by another service) reads the same through `getDirectCollection` as through
`getCollection`:

* any whole number in range is accepted;
* a value that cannot be a whole number of that type is refused on both paths: `7.5` into a `Long`, or a value past
  `2^63`;
* a `Double` target is the exception on both paths. Every BSON number converts to one, so a very large `Int64` or a
  long `Decimal128` rounds; it is not refused.

The rule is written once, in `BsonDecoder`, and the wire codec defers to it, so the two paths cannot drift apart.

What it costs: a field stored in the width the model declares is read straight off the wire, allocating nothing. A
field stored in some other numeric width costs one `BsonValue` for the conversion.

## Field naming

By default `derives WireCodec` writes field and discriminator names as they appear in the Scala source. To match an
existing collection's convention, bring a `WireCodecConfig` into scope before deriving:

```scala
import mongo4s.bson.direct.WireCodecConfig

given WireCodecConfig = WireCodecConfig.SnakeCase

final case class Person(firstName: String, lastName: String) derives WireCodec // writes "first_name"/"last_name"
```

It uses the same `mongo4s.bson.FieldNaming` as the query layer (`Filter`/`Update`/`Sort`), not a second naming
mechanism.

**The codec decides how queries spell fields.**

* `getDirectCollection` takes no `naming` of its own. A derived `WireCodec` (a product, an enum or a sealed trait)
  reports the `WireCodecConfig` it was built with, and so does one mapped from it with `imap` or `iemap`. A
  hand-written one says so by overriding `fieldNaming`.
* `getCollection` still takes a `naming` parameter. A `BsonDocumentCodec` from `medeia`, `calypso` or `zio-bson`
  carries its own naming configuration that `mongo4s` cannot read, so the parameter has to match the codec.

**One naming per collection.** Derive the entity and everything nested in it under the same `WireCodecConfig`. A
nested type derived under a different one, a case of a sealed trait included, writes its own spelling, but
`Field.of(_.nested.field)` renders every segment through the root's. A query on such a field matches nothing. To
rename one field, use [`@stored`](#renaming-or-skipping-one-field): `Field.of` reads the annotation, and cannot read
a config.

**`FieldNaming` applies to derived segments only.** Stored names are used verbatim: `Field.stored`, a `PrimaryKey`'s
field names, a `$lookup`'s foreign field given as a string, map keys.

| Naming | Effect |
| --- | --- |
| `FieldNaming.identity` | the default: names as written |
| `FieldNaming.snakeCase` | splits on every capital, so `userID` becomes `user_i_d` |
| `FieldNaming.kebabCase` | the same split with `-` |
| `FieldNaming.overrides(Map("userID" -> "userId"), fallback = snakeCase)` | named exceptions, then the fallback |

### `WireCodecConfig`

Start from `Default` (or `SnakeCase`) and chain:

| Method | What it sets |
| --- | --- |
| `withFieldNaming` | how field names are spelled |
| `withDiscriminatorNaming` | how the `_type` *value* is spelled: the case names, not the field that holds them |
| `withDiscriminatorField` | the name of the discriminator field, `_type` by default |
| `withWrappedCases` | `{"Circle": {...}}` in place of a discriminator field |
| `withFallbackCase` | the case an unknown discriminator reads as |
| `withEncodeEmptyCasesAsString` | a parameterless case as a bare string |
| `withOmitNoneFields` | whether a `None` field is left out (the default) or written as `null` |
| `withDecodeMissingAsDefault` | whether a missing field takes the case class default |

Field naming and discriminator naming are independent:

```scala
given WireCodecConfig = WireCodecConfig.SnakeCase.withDiscriminatorNaming(FieldNaming.snakeCase)
```

The config is built by chaining, like `WatchOptions`, so new derivation options can be added in a minor release
without breaking binary compatibility.

## Renaming or skipping one field

One field of one class is renamed with `@stored`, and kept out of the document with `@notStored`:

```scala
import mongo4s.bson.direct.{notStored, stored}

final case class Period(@stored("from_") from: Instant, @stored("to_") to: Instant, totalDays: Int) derives WireCodec

final case class Runner(name: String, @notStored trainer: Option[Trainer], @notStored attempts: Int = 0) derives WireCodec
```

* A `@stored` name is used verbatim; the naming does not touch it. `Field.of`, `PrimaryKey.of` and `selectAs` spell
  the field the same way, so `Field.of[Period, Instant](_.from)` filters on `from_`.
* A `@notStored` field is neither written nor read. It comes back as its default, or `None`, whatever the document
  holds. So it needs a default or an `Option` type, and its type needs no codec. Querying it does not compile.

## Sealed traits and enums

A sum is written as its case's fields plus a `_type` discriminator, written first. Three settings change that shape,
for collections another writer already defined:

```scala
given WireCodecConfig = WireCodecConfig.Default
  .withDiscriminatorField("kind") // {"kind": "Circle", "radius": 2.0}
  .withWrappedCases(true)         // {"Circle": {"radius": 2.0}} — the case is the one field, kind is not written
  .withFallbackCase("Unknown")    // a case it does not know reads as the case object Unknown
```

* `withWrappedCases` skips an `_id` the server stored first, and reads the first field after it as the case.
* `withFallbackCase` is for rolling deployments, where a writer learns a new case before every reader does. It
  applies to each sum derived under the config that has a case of that name, which has to be a `case object`. The
  other sums keep failing on an unknown case.
* `withEncodeEmptyCasesAsString(true)` writes a parameterless case (`case object` or an empty `case class`) as a bare
  BSON string, not a `{"_type": "..."}` document. That is only safe when the case is nested inside another document,
  not when it is the root type of a collection: BSON's root value must be a document.

## Absent `Option` fields

A field holding `None` is **left out of the document**, not stored as an explicit `null`. The key costs nothing on
disk, and a collection of mostly-empty optional fields gets smaller.

```scala
final case class Contact(name: String, email: Option[String]) derives WireCodec

Contact("bob", None) // {"name": "bob"} — no "email" key at all
```

Reads are the same either way. A missing field decodes to `None`, and a document that carries an explicit `null`
still decodes to `None`, so a collection written with nulls keeps working.

Two things change with the field gone:

* `{field: null}` as a filter still matches, since MongoDB reads that predicate as "null **or** missing". But
  `$exists: true` no longer matches a `None`.
* A **sparse index** on that field no longer includes those documents.

Where either matters, `withOmitNoneFields(false)` restores the explicit `null`:

```scala
given WireCodecConfig = WireCodecConfig.Default.withOmitNoneFields(false)
```

More rules:

* **A nested `Option` does not survive a round-trip**, with or without the flag. `Some(None)` is written as `null` and
  reads back as `None`, because BSON has one null and both layers map onto it. That is true of the AST path
  (`BsonEncoder`/`BsonDecoder`) as well. To tell "absent" from "present but empty", model it as an `enum` or a
  wrapper case class, not `Option[Option[A]]`.
* **The flag governs fields of a derived product only.** A `None` inside an array is still written as `null`, because
  dropping an element would shift every position after it.
* **The AST bridges** (`medeia`, `zio-bson`, `calypso`) follow their own library's rule, not this flag.
* **An update writes `None` the way the default codec does.** `field.set(None)` renders `$unset`, so a document
  updated to `None` has the shape of one inserted with it. `setOnInsert(None)` adds nothing to the update, leaving the
  field out of an inserted document. `field.setNull` is the explicit `null`, for a collection derived with
  `withOmitNoneFields(false)` or one that relies on `$exists` or a sparse index seeing the field. Both apply to
  `Repository.updateField` too.

## Missing fields and case-class defaults

A missing field fails the decode unless it is an `Option`, even when the case class gives it a default. That is
deliberate. A default belongs to the constructor; if it stood in for what the database holds, a document written
without the field would read back as something nobody stored.

`withDecodeMissingAsDefault(true)` is the opt-in for the case it exists for: a field added to a case class that older
documents do not have.

```scala
given WireCodecConfig = WireCodecConfig.Default.withDecodeMissingAsDefault(true)

final case class Account(name: String, status: Status = Status.Active) derives WireCodec
// {"name": "ann"} reads back as Account("ann", Status.Active)
```

* A field that is there always wins.
* A field with no default still fails when it is missing.
* The default is evaluated per decode, as the constructor would. A `UUID.randomUUID()` default gives each document its
  own.
* An `Option` field *with* a default takes that default when it is missing, not `None`.
  `since: Option[Int] = Some(2020)` reads a document without `since` as `Some(2020)`.
* An explicit `null` is a value, not a missing field, and still reads as `None`.
* Encoding does not change: a default is written like any other value.

## Writing a codec by hand

A type that is not a case class, enum or sealed trait needs a codec written for it. `WireCodec[A]` is
`WireEncoder[A] with WireDecoder[A]`, and both halves compose the way `BsonEncoder`/`BsonDecoder` do: `contramap` on
the encoder, `map` and `emap` on the decoder, and `imap` and `iemap` on the codec.

```scala
import mongo4s.bson.direct.WireCodec

enum Provider(val value: String):
  case Stripe extends Provider("stripe")
  case Adyen  extends Provider("adyen")

object Provider:
  def from(value: String): Option[Provider] = Provider.values.find(_.value == value)

  given WireCodec[Provider] =
    WireCodec[String].iemap(raw => from(raw).toRight(s"Unsupported provider: $raw"))(_.value)
```

* `imap` is total in both directions. `iemap` is for a decode that can fail, reported as `BsonError.InvalidValue`.
* They replace a hand-rolled `WireCodec.instance(...)` for the common case of one type wrapping another. There are no
  `BsonWriter`/`BsonReader` calls to write, and the wrap/unwrap logic lives in one place.

The enum case above has its own spelling. `ScalarWireCodec.byValue` stores each case as the value it names, refuses
two cases stored alike, and reports a stored value no case matches. Being a `ScalarWireCodec`, it filters too:

```scala
given ScalarWireCodec[Provider] = ScalarWireCodec.byValue(Provider.values)(_.value)
```

**Read-only types.** A type that is only ever read, such as a projection or a view another service writes, can have
a codec without an encoder. `WireCodec.decodeOnly(decoder)` reads with the decoder and refuses to write, naming why.

**What a mapped codec keeps.** `imap` and `iemap` keep what the codec underneath knows:

* about an absent field: a wrapper over an `Option` leaves the field out of the document when it is empty, and reads
  the missing field back as that same empty value. That holds through `iemap` too, as long as the validation accepts
  it;
* its naming: a derived entity wrapped in `iemap` to validate what it reads still has its queries spelled the way it
  writes;
* its shape: as a case of a sealed trait or a branch of an `Either`, its fields stay inline beside `_type`, as they
  were before it was wrapped.

**Resolution order.** An existing `BsonEncoder`/`BsonDecoder` pair, hand-written or from
`mongo4s-bson-medeia`/`-zio`/`-calypso`, is bridged into a `WireCodec`. A type with those instances resolves without
`derives WireCodec`. A `WireCodec` of the type's own (`derives WireCodec`, or a `ScalarWireCodec` in its companion)
wins over that bridge.

## `ScalarWireCodec`: one codec for documents and for queries

The rule to keep in mind:

* a document is written and read by a `WireCodec`;
* a value inside a query (a filter, an update, a key, a `selectAs`) is written and read by a
  `BsonEncoder`/`BsonDecoder`.

A `ScalarWireCodec` is both, so a scalar type needs nothing more. A document-shaped type that appears inside a query
needs `toBsonCodec`, below.

An opaque type over a primitive (`opaque type UserId = String`) needs a `WireCodec[UserId]` to be written into and
read from documents, a `BsonEncoder[UserId]` for `Field.of[...].equalTo` and `PrimaryKey.single`, and a
`BsonDecoder[UserId]` for `selectAs` and `distinct`. A `ScalarWireCodec[A]`, the type every primitive in
`WirePrimitiveInstances` has, is all three:

```scala
import mongo4s.bson.direct.ScalarWireCodec

opaque type UserId = String

object UserId:
  def apply(value: String): UserId = value
  extension (id: UserId) def value: String = id

  given ScalarWireCodec[UserId] = ScalarWireCodec[String].imap(UserId.apply)(_.value)
```

* `BsonEncoder` and `BsonDecoder` take a `ScalarWireCodec` from the type's companion, or from an import, as their
  lowest-priority instance. A `BsonEncoder[UserId]` written by hand still wins. The
  `given BsonEncoder[UserId] = summon[ScalarWireCodec[UserId]].toBsonEncoder` line that earlier versions needed is
  redundant and harmless.
* The decoder reads with the wire codec's own leniency (an `Int32` into a `Long`) and its errors.
* Encoding builds one `BsonValue` per value, which is cheap on the query-construction path.
* `ScalarWireCodec` is deliberately narrower than `WireCodec`. A derived case class or sum type is document-shaped,
  so it is never typed as `ScalarWireCodec`. Asking for `ScalarWireCodec[SomeCaseClass]` fails to compile.

**A document-shaped type inside a query.** A document-shaped codec is not bridged on its own: a `BsonEncoder` built
from a `WireCodec` that is itself built from a `BsonEncoder` would chase its own tail. `toBsonCodec` bridges it on
request, for `Field.of(_.address).equalTo(address)`, a `push` into a `List[Address]`, or `selectAs`:

```scala
given BsonCodec[Address] = WireCodec[Address].toBsonCodec
```

`DocumentCodecBridge.toDocumentCodec[Address]` serves as well, and is the `BsonDocumentCodec` a `getCollection` asks
for.

## `Either[A, B]`

`WireCodec[Either[A, B]]` derives given `WireCodec[A]` and `WireCodec[B]`. It is flat, like a derived sealed trait
(`{"_type": "Circle", "radius": 2.0}`), and not wrapped in a `Left`/`Right` envelope. The discriminator is each
branch's own runtime type name, and a document-shaped branch (a case class) has its fields inlined:

```scala
final case class ValidationError(message: String)
final case class Approved(reference: String)

// Right(Approved("abc")) -> {"_type": "Approved", "reference": "abc"}
// Left(ValidationError("bad input")) -> {"_type": "ValidationError", "message": "bad input"}
val result: Either[ValidationError, Approved] = ...
```

* A scalar branch (a bare `String`, say) keeps a `"value"` field, since a bare BSON scalar cannot also carry the
  discriminator.
* The two branches must resolve to distinguishable type names. These are refused with an `IllegalArgumentException`,
  so a wrong-branch decode cannot happen later: `Either[Foo, Foo]`; two types that share a runtime class name once
  generics are erased (`Either[List[Int], List[String]]`); an opaque type and the type it wraps
  (`Either[UserId, String]`); two anonymous classes.
* A branch with a field of its own named `_type` is refused too. Inlined next to the discriminator, it would overwrite
  it.
* **When the refusal comes.** It comes when the `Either` codec is built. For a codec you summon, that is at once. For
  a field of a derived case class, it is on the first encode or decode of that class, since its field codecs are built
  lazily so that recursive types derive. A test that writes one value of each entity finds it before production does.
* The discriminator is `ClassTag[A].runtimeClass.getSimpleName`. For `Int`/`Long`/`Double`/`Boolean` and the like
  that is the *JVM primitive's* name (`"int"`, not `"Integer"`), since `ClassTag[Int]`'s `runtimeClass` is the
  primitive class. Worth knowing if one branch is a bare numeric or boolean type.

## `cats.data` support

`NonEmptyList`/`Chain`/`NonEmptyVector`/`NonEmptySet`/`NonEmptyMap` get `BsonEncoder`/`BsonDecoder` and `WireCodec`
instances from `mongo4s-bson-cats-data`. They delegate to the existing `List`/`Vector`/`Set`/`Map` instances:

```scala
import cats.data.NonEmptyList
import mongo4s.bson.direct.WireCodec

import mongo4s.bson.catsdata.CatsDataWireInstances.given // the WireCodecs a derived entity needs
import mongo4s.bson.catsdata.CatsDataBsonInstances.given // the BsonEncoder/BsonDecoder a filter or update needs

final case class Team(members: NonEmptyList[String]) derives WireCodec
```

* Neither import is found on its own; both are `mongo4s` instances.
* A model derived by `medeia`, `zio-bson` or `calypso` needs that library's own instance for `NonEmptyList`. The
  bridges carry a backend's codecs into `mongo4s`, not `mongo4s`'s back into the backend.
* `NonEmptySet`/`NonEmptyMap` also need a `cats.Order` for their element or key type, the same `Order` you need to
  construct one of them.

`Ior[A, B]` gets a `WireCodec` too, discriminated by each branch's own type name, not `"Left"`/`"Right"`/`"Both"`.

* Unlike `Either`, which inlines a case class branch's fields, `Ior`'s single-sided branches always nest their payload
  under `"value"`.
* `Both` holds an `A` and a `B` at once, so its discriminator is the two names joined (`"String+Foo"`). Each side is
  nested under its own `"left"`/`"right"` key, to avoid a field-name collision if `A` and `B` share a field.
* Its two names must differ as `Either`'s do, and the refusal comes at the same moment.

## Codecs and the driver's registry

The driver resolves codecs from a process- or client-wide `CodecRegistry`. `mongo4s` does not. A codec is resolved
per collection, from the `BsonDocumentCodec[A]` or `WireCodec[A]` in implicit scope at the `getCollection` or
`getDirectCollection` call. That is what lets medeia, zio-bson, calypso and `bson-direct` coexist in one process.

So a `CodecRegistry` you set on `MongoClientSettings` is **not** where an entity codec belongs. `mongo4s` never asks
it for one, on either path:

* On the `getCollection` path, `mongo4s` asks the driver for `BsonDocument` and does its own encode and decode. So do
  `listIndexes`, `listCollections`, `runCommand`, `aggregate`, `distinct` and `watch`: all of them read
  `BsonDocument`/`BsonValue`. Your registry is never asked about `A`.
* On the `getDirectCollection` path, `mongo4s` registers the derived `WireCodec[A]` **ahead of** the client's registry.
  A `Codec[A]` registered there does not shadow the codec the collection was opened with.

The registry still matters in two ways:

* **It has to keep providing the driver's own `BsonDocument` codec.** `mongo4s` reads and writes `BsonDocument`
  everywhere, so a registry that *replaces* the defaults fails every operation with
  `CodecConfigurationException: Can't find a codec for … BsonDocument`. Always build yours as
  `CodecRegistries.fromRegistries(yours, MongoClientSettings.getDefaultCodecRegistry)`.
* **It governs everything past `underlying`.** `MongoClient`/`MongoDatabase`/`MongoCollection` each expose the driver
  object they wrap, and there the driver's rules apply in full.
  `collection.underlying.withDocumentClass(classOf[Foo])` resolves `Foo` from your registry, with `mongo4s` not
  involved.

Set a registry for driver-level defaults, or for a type you handle through `underlying`. Do not set one to route the
entities `mongo4s` already has codecs for.
