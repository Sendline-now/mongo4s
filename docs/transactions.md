# Transactions

[← back to the README](../README.md) · [all guides](README.md)

`client.withTransaction` opens a session, runs the body in a transaction on it, and closes the session on every path:

```scala
client.withTransaction {
  users.insertOne(User("2", "Bob", 41)) // Option[ClientSession] is already given here
}
```

The session is given implicitly to everything inside the body. A collection or repository call joins the transaction
without a `(using Some(session))` at each call site.

Transactions need a replica set or a sharded cluster.

* [Three ways to leave the transaction by accident](#three-ways-to-leave-the-transaction-by-accident)
* [Commit, rollback and cancellation](#commit-rollback-and-cancellation)
* [Retries](#retries)
* [Reusing a session](#reusing-a-session)
* [The manual path](#the-manual-path)
* [Sessions without a transaction](#sessions-without-a-transaction)

## Three ways to leave the transaction by accident

There is no warning for any of these, because a missing implicit is what the default (`None`) is there to supply.

**1. A helper defined elsewhere has to ask for the session.** The session reaches calls that are *written* inside the
body. A method compiled somewhere else was compiled against the default, no session. Its writes commit on their own,
outside the transaction, and a rollback does not undo them. Give the helper the parameter and it joins:

```scala
def register(users: MongoCollection[F, S, User], user: User)(using Option[ClientSession]): F[Unit] =
  users.insertOne(user).void          // joins the caller's transaction

def register(users: MongoCollection[F, S, User], user: User): F[Unit] =
  users.insertOne(user).void          // commits outside it, silently
```

The two shapes differ by one `using` clause. If you prefer passing a value, open the session yourself with
`client.startSession` and use `session.withTransaction`.

**2. A call built before the transaction and only run inside it.** A call takes its session when it is written, not
when it runs. `val write = users.insertOne(user)` outside the block commits on its own even when `write` runs inside
it. Write the call inside the body, or build it in a function that takes the session.

**3. A transaction does not nest.**

* A `client.withTransaction` inside another one starts a session and a transaction of its own, which commits when it
  ends. The outer rollback does not take its writes back.
* A `session.withTransaction` on a session that is already in a transaction is refused by the driver with an
  `IllegalStateException`, and the outer transaction rolls back.
* To make a helper part of the caller's transaction, give it the `using Option[ClientSession]` above, not a
  transaction of its own.

## Commit, rollback and cancellation

`withTransaction` commits on success and rolls back on failure **and on cancellation**. `Effect[F]` has a
`guaranteeCase` that sees how the action ended, so an interrupted transaction does not stay on the server until it
is reaped.

| Runtime | On cancellation |
| --- | --- |
| `cats`, `zio`, `kyo` | the transaction is rolled back, and the session is closed even when the interrupt lands as it is being started |
| `rapid` | the transaction is left to the server's timeout |

The `rapid` backend builds `guaranteeCase` from `attempt`, which sees success and failure only. An interrupt reaches a
`rapid` fiber at once from JDK 21 on; before that only a sleeping one notices it.

The rollback waits for an operation of the transaction that is still running, because the driver cannot run two at a
time in one session. So canceling a transaction takes as long as its current operation, but no more than 10 seconds:
after that the rollback is tried anyway, and if the driver refuses it, the server ends the transaction when
`transactionLifetimeLimitSeconds` runs out. An operation started after the rollback has begun fails with an
`IllegalStateException` and is not sent.

This covers the operations of `MongoClient`, `MongoDatabase` and `MongoCollection`. Calls you make on the driver's own
`underlying` with the session are not seen, so do not leave one running when the transaction ends.

A rollback that itself fails is attached to the original error as a suppressed exception. It does not replace the
error that caused it.

On `zio`, a defect (a `ZIO.die` of your own) rolls the transaction back on its way out and leaves `withTransaction`
still a defect. See [Runtimes](runtimes.md#what-counts-as-an-error).

## Retries

`withTransaction` retries the way the driver's own `withTransaction` does:

* A `TransientTransactionError` means nothing was committed. The whole transaction, body included, is started again.
* An `UnknownTransactionCommitResult` means the commit may already have landed. Only the commit is asked again; the
  work is not redone.
* Errors the server did not label are never retried. A failure in your own code fails the transaction immediately.

Both kinds of retry are bounded by one deadline taken before the first attempt, 120 seconds by default:

```scala
import mongo4s.operations.TransactionOptions

client.withTransaction(users.insertOne(User("2", "Bob", 41)), TransactionOptions.default.withRetryTimeout(10.seconds))

client.withTransaction(body, TransactionOptions.withoutRetries) // report the first failure, as 2.x did
```

`TransactionOptions` also carries the transaction's own `readConcern`, `writeConcern`, `readPreference` and
`maxCommitTime`.

Two rules follow the driver specification for this API:

* Between one attempt of the whole transaction and the next there is a short random pause: up to 5 ms, growing by half
  each attempt to a ceiling of 500 ms. Two clients that conflicted then do not retry in lockstep and conflict again.
* A commit that ran out of `maxCommitTime` is not asked again, even though the server labels it as possibly
  committed. A limit you set is not one to keep retrying past.

The deadline is measured with `Effect.monotonic`. Its default implementation reads `System.nanoTime`. The `cats` and
`zio` backends override it with their runtime's own clock, so `TestControl`/`TestClock` can drive the retry window in
a test without waiting on a real one.

Because the body can run more than once, keep side effects outside MongoDB out of it, or make them safe to repeat.

## Reusing a session

To run more than one transaction on one open session, use the extension on `ClientSession`. It commits, rolls back
and retries the same way, and leaves the session's lifetime to you:

```scala
import mongo4s.withTransaction // the extension on ClientSession

for
  session <- client.startSession
  _       <- session.withTransaction(users.insertOne(User("2", "Bob", 41)))
  _       <- session.withTransaction(users.insertOne(User("3", "Carol", 29))) // same session, second transaction
  _       <- IO.delay(session.close())
yield ()
```

## The manual path

`MongoSession.startTransaction`/`commitTransaction`/`abortTransaction` are there for the fully manual path, where you
pass the session explicitly with `(using Some(session))` at each call site. Nothing is automatic on that path,
including the rollback.

## Sessions without a transaction

A session is useful without a transaction too: to read your own writes causally, or to read one point in time from a
snapshot. `client.withSession` opens one, gives it to every call in the body the same way, and closes it however the
body ends:

```scala
import mongo4s.operations.SessionOptions

client.withSession(
  for
    before <- users.count()
    rows   <- users.find().all // the same point in time as the count, whatever is written meanwhile
  yield (before, rows),
  SessionOptions.snapshot,
)
```

* `SessionOptions` carries `causallyConsistent`, `snapshot` and the `TransactionOptions` a session's transactions
  start with.
* A session cannot be both a snapshot and causally consistent. Asking for both throws.
* `startSession` takes the same options when you want the session's lifetime in your own hands.

## In tests

The in-memory fake takes a session and ignores it. A `withTransaction` body over the fake runs, but an error in it
does not undo the writes that came before. A test of rollback needs a real replica set. See
[Testing](testing.md#sessions-and-transactions).
