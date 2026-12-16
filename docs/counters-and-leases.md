# Counters and leases

[← back to the README](../README.md) · [all guides](README.md)

Two small tools in `mongo4s-repositories`, each kept in a collection of its own: sequence numbers, and named locks
that expire.

* [Counters](#counters)
* [Leases](#leases)
* [Holding a lease around a job](#holding-a-lease-around-a-job)
* [The fencing token](#the-fencing-token)
* [How leases are stored](#how-leases-are-stored)

## Counters

MongoDB has no sequences. The usual stand-in is a collection of counters, one document per name, moved by a single
`findOneAndUpdate` that increments and upserts. That is one round trip, atomic on the server, and the first call
creates the counter. `MongoCounters` is that, given a database and a collection name:

```scala
import mongo4s.repositories.MongoCounters

for
  counters <- MongoCounters.create[IO, S](database)            // the "counters" collection, or name your own
  number   <- counters.next("orders")                           // 1, then 2, 3, …
  block    <- counters.next("ids", step = 100L)                 // reserve a block of 100: this is its last value
  current  <- counters.current("orders")                        // Option[Long], without moving it
  floor    <- counters.atLeast("orders", 500L)                  // raise to 500 or keep the higher value: the next is 501 or more
  _        <- counters.reset("orders", 1000L)                   // the next one is 1001
yield number
```

* Each counter is a document `{_id: name, value: n}`. The key is the counter's name, and the `_id` index is all it
  needs.
* `next` hands every value out exactly once, however many callers race for it. A `step` below one is refused.
* `atLeast` uses one atomic `$max` upsert and returns the resulting value. The floor counts as already handed out, as
  `reset`'s value does. An absent counter starts at the supplied floor, and retrying the call preserves any
  increments made in between.
* Every method takes a session, so a number can be drawn inside a transaction.
* `Counters[F]` is the trait, for a double of your own. `FakeCounters` in the testkit is the real implementation over
  a `FakeMongoCollection`.

## Leases

When several replicas run the same job, a lease picks which one does the work. It is a named lock that expires on its
own, so a replica that dies while holding it blocks the others for one ttl at most. `MongoLeases` keeps them in a
collection, one document per name:

```scala
import mongo4s.repositories.MongoLeases

for
  leases  <- MongoLeases.create[IO, S](database)                    // the "leases" collection, or name your own
  granted <- leases.acquire("nightly-digest", pod, 30.seconds)     // Some(lease) for one replica, None for the rest
  _       <- granted.fold(IO.unit)(lease => send(lease.token) >> leases.release(lease).void)
yield ()
```

| Call | What it does |
| --- | --- |
| `acquire(name, owner, ttl)` | one atomic upsert. It succeeds when the lease is free, has expired, or is already held by the same owner, which extends it |
| `renew(lease, ttl)` | extends the lease only while it is still held with that token. It answers `None` once the lease was released, ran out or was taken, which is the signal to stop working |
| `release(lease)` | ends it early, and answers whether there was still something to end |
| `current(name)` | reads who holds it now |

A ttl below a millisecond is refused.

## Holding a lease around a job

`hold` does all of that around a job that may outlast its ttl:

```scala
val sent: IO[Option[Unit]] = leases.hold("nightly-digest", pod, 30.seconds)(lease => send(lease.token))
```

What `hold` does:

1. It answers `None` without running the job when somebody else holds the lease.
2. If the grant arrives after its ttl has run out, the job does not start, and `hold` fails with `LeaseLost`.
3. Otherwise it renews the lease every third of the ttl while the job runs.
4. It releases the lease when the job ends, fails or is cancelled.

When things go wrong:

* **The lease is lost.** The job is interrupted, and `hold` fails with `LeaseLost`.
* **A renewal fails**, say because the network is down. It is tried again until the ttl has run out, and then
  `LeaseLost` carries that failure as its cause.
* **A release fails.** That does not fail `hold`: the job is done, and the lease runs out on its own. To hear about
  it, pass `onReleaseFailure`:

```scala
leases.hold("nightly-digest", pod, 30.seconds, onReleaseFailure = error => logger.warn(error)("lease not released"))(lease => send(lease.token))
```

Details that matter:

* `cats` and `zio` wait for the interrupted job to finish its finalizers. `kyo` and `rapid` do not, and `rapid`
  interrupts a thread, which a job busy on the CPU does not notice. So the fencing token still matters.
* A job that finished just after its lease ended has done its work, and `hold` returns its result.
* `lease.expiresAt` is the time of the first grant. The renewals do not change the object the job was given.
* Give each replica an `owner` of its own: two `hold`s under the same owner both run.

To keep one consumer of a change stream alive across replicas, combine `hold` with `follow`. See
[Change streams](change-streams.md#with-a-lease).

## The fencing token

`token` is a fencing token.

* It starts at 1 and goes up by one every time the lease is taken after it was released or ran out, by whichever
  owner.
* An owner that re-acquires while it still holds the lease keeps its token.

A replica that stalled past its ttl still believes it holds the lease. So pass the token along with the work, and
have the receiving side refuse anything older than the newest token it has seen.

## How leases are stored

* Expiry is judged by the server's clock (`$$NOW`), so clock skew between replicas does not matter.
* The collection is read and written with majority concern.
* `release` expires the lease; it does not delete it. The next owner still gets the next token. For the same reason
  there is no TTL index: one small document per lease name stays.
* Leases take no session. A lost race shows up on the server as a duplicate key, which would abort a surrounding
  transaction.
* `Leases[F]` is the trait. `FakeLeases` in the testkit implements the same rules in memory, with a clock you can
  move (`FakeLeases.withClock`).
