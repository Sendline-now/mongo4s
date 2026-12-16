# Errors

[← back to the README](../README.md) · [all guides](README.md)

A failed operation does not arrive as a driver exception. `mongo4s` translates every failure the driver reports into
`MongoError`, so branching on one is a pattern match and not a code comparison:

```scala
import mongo4s.MongoError

collection.insertOne(user).recoverWith {
  case MongoError.DuplicateKey(_)  => collection.replaceOne(byEmail, user).void
  case MongoError.WriteConflict(_) => retry
}
```

* [The cases](#the-cases)
* [What every case carries](#what-every-case-carries)
* [Decoding errors](#decoding-errors)
* [Other errors `mongo4s` raises](#other-errors-mongo4s-raises)
* [What is safe to log](#what-is-safe-to-log)

## The cases

| Case | Raised for |
| --- | --- |
| `DuplicateKey` | a unique index violation |
| `WriteConflict` | two transactions touching the same document |
| `ExecutionTimeout` | `maxTime` expired, the client's `timeoutMS` ran out, or the server's own limit |
| `Unauthorized` | the credentials were refused, or do not allow the operation |
| `Unavailable` | the socket failed, no server could be selected, the pool was cleared, or the primary stepped down or the node is recovering |
| `BulkWriteFailed` | one bulk command, several failures — `failures` keeps them all, `duplicateKeys` filters |
| `ClientBulkWriteFailed` | the same for `client.bulkWrite`, by position across collections, with the `partialResult` |
| `Failed` | anything else the server reported, with its `code` intact |

Translation happens on the `Publisher`, before any runtime sees it. `IO`, `Task`, `KIO`, `rapid.Task` and every
stream get the same type for the same failure.

## What every case carries

* `cause`: the driver's own exception, so nothing is lost.
* `code`, `labels` and `hasLabel`. The labels are how `withTransaction` decides what to retry.
* `writeConcernErrors`: what the write concern reported. The write itself was applied, but not acknowledged the way
  it was asked to be. On a bulk write that can be the only failure: a `BulkWriteFailed` whose `failures` is empty.

For a bulk write, `BulkWriteFailed.result` is what the other commands wrote, and each failure has the index of its
command. See [Bulk writes](updates.md#bulk-writes) and [Inserting a stream](updates.md#inserting-a-stream).

**`DuplicateKey` does not carry the name of the index that was violated.** The server sends it, but the driver's
`WriteError.getDetails` comes back empty. The only remaining source is the human-readable message, and reading the
name out of that would be a guess that changes with a server upgrade.

## Decoding errors

A document that does not fit its codec fails with `BsonError.DecodingFailure`. `MongoError` translation does not
touch it.

A `DecodingFailure` from a `WireCodec` names where in the document it happened, as `BsonError.Nested` segments: the
field, then the array position or map key under it. A forty-field entity fails with
`address -> lines -> 2 -> zip -> Expected string but got int`, not with the last part alone.

* A field missing at the top level is a plain `MissingField`, since it already names itself.
* The `BsonDecoder` collections read the same way: a `List`, `Vector`, `Seq` or `Set` stops at the first element that
  fails and names its position, and a `Map` names its key.

To read past documents that do not decode, use
[`attempting`](queries.md#reads-that-survive-bad-documents). It gives each document as a `DecodeResult[A]`, which is
`Either[BsonError, A]`.

## Other errors `mongo4s` raises

* `RsBridgeError` comes from the stream bridge: `EmptyResult`, `TooManyResults` and `Timeout`. See
  [Bridge configuration](runtimes.md#bridge-configuration).
* `LeaseLost` and `WatchPositionTaken` come from the repository module. See
  [Counters and leases](counters-and-leases.md) and [Change streams](change-streams.md#one-consumer-per-name).
* A request the library refuses, such as a `limit` below one, a `sort` on `updateMany` or an update that changes one
  path twice, is an `IllegalArgumentException`. The in-memory fake refuses what it cannot simulate with an
  `UnsupportedOperationException`.

## What is safe to log

Driver messages can contain document values. For routine logging, record `error.code` and `error.labels`, and leave
out the full exception and the connection string.
