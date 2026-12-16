# Change streams

[← back to the README](../README.md) · [all guides](README.md)

`watch` gives a stream of typed change events:

```scala
val events: S[ChangeEvent[User]] = collection.watch()
```

Change streams need a replica set or a sharded cluster.

* [Three levels](#three-levels)
* [The event](#the-event)
* [Options](#options)
* [Resuming](#resuming)
* [Filtering the stream](#filtering-the-stream)
* [Ending a stream](#ending-a-stream)
* [Events that do not decode](#events-that-do-not-decode)
* [Following a change stream](#following-a-change-stream)

## Three levels

`watch` exists at all three levels, matching the driver's own scopes:

| Call | Scope | Element |
| --- | --- | --- |
| `MongoCollection.watch` | one collection | `ChangeEvent[A]`, decoded through the collection's codec |
| `MongoDatabase.watch` | one database | `ChangeEvent[BsonDocument]` |
| `MongoClient.watch` | the whole deployment | `ChangeEvent[BsonDocument]` |

The database and the client span more than one document shape, so they default to `BsonDocument`. Use `watchAs[A]`
there when you know that the events all decode the same way.

At those two levels `namespace` tells you which collection an event came from: `Namespace(database, collection)`,
with no collection for an event about the whole database, such as its drop.

## The event

```scala
final case class ChangeEvent[A](
  operationType: OperationType, // com.mongodb's own enum — INSERT/UPDATE/DELETE/...
  namespace: Option[Namespace],   // the database and collection it happened in
  destination: Option[Namespace], // where a rename moved the collection to
  documentKey: Option[BsonDocument],
  fullDocument: Option[A],
  fullDocumentBeforeChange: Option[A],
  updateDescription: Option[UpdateDescription], // updated/removed field paths, for UPDATE events
  resumeToken: BsonDocument,
  clusterTime: Option[BsonTimestamp],
  wallTime: Option[BsonDateTime],  // when the change was applied, in server wall-clock time
  splitEvent: Option[SplitEvent],  // set only on a fragment of an event too large for one message
)
```

* **`fullDocument`** defaults to `UPDATE_LOOKUP`, not the server's own default. MongoDB fills the document in only
  for inserts and replaces, which leaves "what does this document look like now?" unanswered on updates. It is always
  `None` for deletes, since there is no document left to look up.
* **`UPDATE_LOOKUP` has a cost.** It is a second read per update event, done by the server while it builds the event,
  and the whole document on the wire. A consumer that only needs to know what changed can ask for
  `FullDocument.DEFAULT` and read `updateDescription`.
* **`fullDocumentBeforeChange`** needs pre-images enabled on the collection, which
  [`CreateCollectionOptions.withPreAndPostImages`](indexes-and-collections.md#creating-a-collection) does.
* **`clusterTime` and `wallTime`** answer different questions. The first is the logical timestamp the change is
  ordered by. The second is the server's wall clock when it was applied: useful for lag, useless for ordering.
* **`splitEvent`** is set only on the fragments of an event too large for one message, and says which fragment of how
  many. Without `$changeStreamSplitLargeEvent` in the pipeline you never see it.

## Options

Everything else is `WatchOptions[A]`:

```scala
import mongo4s.changestream.WatchOptions

collection.watch(
  WatchOptions
    .resumeAfter[User](token) // shorthand for default[User].resumingAfter(token)
    .withFullDocument(FullDocument.DEFAULT)
    .withMaxAwaitTime(2.seconds)
    .withBatchSize(64)
)

WatchOptions.default[User].startingAfter(token) // the other two starting points, same builder
WatchOptions.default[User].startingAt(timestamp)
```

| Option | What it does |
| --- | --- |
| `resumingAfter`, `startingAfter`, `startingAt` | where the stream starts |
| `withFullDocument`, `withFullDocumentBeforeChange` | which documents an event carries |
| `withPipeline` | filters the stream on the server |
| `withCollections(name, more*)` | keeps only these collections, for a database or client stream |
| `withMaxAwaitTime`, `withBatchSize` | cursor tuning |
| `withExpandedEvents` | the driver's `showExpandedEvents`: DDL events such as `createIndexes`, `drop` and `rename` are reported too |
| `withComment` | marks the stream in the server's logs, its profiler and `$currentOp` |
| `withCollation` | decides how the stream's own pipeline compares strings |
| `withCommandOption(name, value)` | sets a field of the underlying `aggregate` command that has no method, as [`commandOption`](aggregation.md#command-options) does on an aggregation |

* `resumingAfter` and `startingAfter` are alternatives. Each clears the other, since the server rejects a stream that
  carries both `resumeAfter` and `startAfter`.
* `withExpandedEvents` needs MongoDB 6.0. The flag is sent only when you ask for it, so an older server is not sent a
  default it would reject.

## Resuming

`resumeToken` is on every event. A consumer that dies mid-stream can restart from just after the last event it
handled, not from now:

```scala
collection.watch().evalTap(handle).evalTap(e => saveToken(e.resumeToken))
// later, on restart:
collection.watch(WatchOptions.resumeAfter[User](savedToken))
```

`MongoWatchPositions`, in `mongo4s-repositories`, does that for you. See
[Following a change stream](#following-a-change-stream).

## Filtering the stream

`WatchOptions.withPipeline` filters the change stream itself. It matches against the **change event's own shape**
(`{operationType, fullDocument, ns, ...}`), not the collection's document shape. A `Field.of` path is the wrong tool
there: it would render `"age"` where the event needs `"fullDocument.age"`. Use `Stage.raw`, or `Field.stored` for a
path under `fullDocument`:

```scala
val insertsOnly = WatchOptions
  .default[User]
  .withPipeline(Seq(Stage.raw(BsonDocument("$match", BsonDocument("operationType", BsonString("insert"))))))

collection.watch(insertsOnly)
```

## Ending a stream

A change stream never completes on its own. Take from it, or interrupt it. Interrupting one stops it at once, with
nothing more arriving, and closes its cursor on the server. That holds on all four runtimes.

## Events that do not decode

With `watch`, a document that does not decode ends the stream with an error. `watchAttempting` reports the failure
and carries on, which is what a long-lived subscription wants. At the client and database level it is
`watchAsAttempting`, where the element type is named at the call site.

Its elements are `ChangeEvent[DecodeResult[A]]`. The decode result sits *inside* the event, so an event whose
document does not decode still arrives whole: its operation, its namespace, its key and its resume token. A consumer
can set the bad document aside and still checkpoint past it, not read it again on every restart.

## Following a change stream

A consumer of a change stream has to remember how far it got. `MongoWatchPositions`, in `mongo4s-repositories`,
keeps that in a collection, one document per name:

```scala
import mongo4s.repositories.MongoWatchPositions

for
  positions <- MongoWatchPositions.create[IO, S](database)          // the "watch_positions" collection, or name your own
  _         <- positions.follow("orders-mailer", WatchOptions.default[Order])(orders.watch(_))(event => mail(event))
yield ()
```

`follow` opens the stream after the saved position, handles the events one at a time, and saves the position of each
one once it is handled.

### Delivery

* **At least once.** An event whose handler failed, or whose position was not saved in time, comes again after a
  restart. The handler has to tolerate a repeat.
* **`saveEvery`.** `saveEvery = 100` saves once per hundred events, and once more when the stream stops. That costs
  fewer writes and repeats more events after a crash.
* **Cost of a save.** Each save is a write the majority has to acknowledge, and the next event waits for it. Against
  a single local node, 2000 events took 5.7 seconds with every one saved and 1.2 to 1.4 with every tenth. A replica
  set across a network widens that gap.
* **The first run** saves the server's current time before it opens the stream, so a consumer that stops before its
  first event misses nothing.
* A start named in the options is used only while nothing is saved.

### Documents that may not decode

The stream is opened by a function, so `orders.watchAttempting(_)` fits as well. Use it if a document may fail to
decode: with `watch`, such an event fails `follow`, and fails it again after every restart.

### A whole database or client

To follow a whole database, or the whole client, name the collections you want. Without that, the stream also
carries every other collection there, leases included, and `watchAs[Order]` fails on the first document that is not
an `Order`:

```scala
positions.follow("all-orders", WatchOptions.default[Order].withCollections("orders", "archived_orders"))(
  database.watchAs[Order](_)
)(event => mail(event))
```

The server does the choosing, so nothing else is sent. `follow` leaves the collection it saves positions in out of
the stream by itself; otherwise each saved position would be an event to handle and save.

### When the history is gone

A position is good for as long as the server's oplog reaches back to it. On a collection that is quiet for longer
than that, `follow` fails with the server's error `286`, `ChangeStreamHistoryLost`. `positions.clear(name)` then
starts it from now. What happened in between has to be read from the collection itself.

### One consumer per name

A name belongs to one consumer at a time and to one stream.

* The consumer that began last owns the position. The one before it can no longer save, so it cannot put back an
  older position, and its `follow` fails with `WatchPositionTaken` at its next save.
* `clear` does the same to a consumer that is running.
* Use another name when you change what the stream selects.

### With a lease

With a [lease](counters-and-leases.md#leases), one replica follows the stream and another takes over when it stops.
Try again only after what can pass: a lost lease or an unreachable server. A document that does not decode, a missing
permission or a history that is gone fails the same way every time, so let it out:

```scala
def mailer(leases: Leases[IO], positions: WatchPositions[IO, S]): IO[Unit] =
  leases
    .hold("orders-mailer", pod, 30.seconds)(_ => positions.follow("orders-mailer")(orders.watch(_))(mail))
    .void
    .recover { case _: LeaseLost | _: WatchPositionTaken | _: MongoError.Unavailable => () } >>
    IO.sleep(5.seconds) >> mailer(leases, positions)
```

* The old holder may still be handling an event while the new one is at work. That event is handled twice, and none
  is skipped. Give what the handler does a key of its own, such as the event's `_id` for a mail, so that a repeat does
  nothing.
* Without a lease, do not retry on `WatchPositionTaken`: two consumers would keep taking the name from each other.

### A loop of your own, and tests

`begin`, `save`, `current` and `clear` are there for a loop of your own. `begin(name)` answers a `WatchRun` with the
position to start from. `save(run, position)` answers `false` once that run no longer owns the name.

`WatchPositions[F, S]` is the trait. `FakeWatchPositions` in the testkit keeps the positions in memory. Hand its
`follow` any stream of `ChangeEvent`s to test a handler.
