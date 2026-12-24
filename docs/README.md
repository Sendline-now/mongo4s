# mongo4s guides

[← back to the README](../README.md)

Each guide starts with a working example and then lists the details. Read [Getting started](getting-started.md)
first; the rest can be read in any order.

## Start here

| Guide | Read it when you want to |
| --- | --- |
| [Getting started](getting-started.md) | install the library, understand the quick start, or use another runtime or codec |
| [Connecting](connecting.md) | build the client from settings, use TLS, check health, set concerns and timeouts, add tracing |
| [Coming from mongo4cats](coming-from-mongo4cats.md) | move a service from `mongo4cats`, one collection at a time, over the data it already has |

## Reading and writing

| Guide | Read it when you want to |
| --- | --- |
| [Fields and filters](fields-and-filters.md) | name a field, reach into nested documents and arrays, or write a filter |
| [Updates and writes](updates.md) | change documents, insert, delete, bulk write, or read a write result |
| [Queries](queries.md) | sort, page and project a `find`, read a few fields, or read `explain` |
| [Aggregation](aggregation.md) | build a pipeline with typed stages and expressions |
| [Indexes and collections](indexes-and-collections.md) | create indexes, capped or time series collections, and views |
| [Atlas Search](atlas-search.md) | create search indexes and run `$search` or `$vectorSearch` |
| [Transactions](transactions.md) | run several writes atomically, or read from one session |
| [Change streams](change-streams.md) | watch for changes and continue after a restart |

## Models and repositories

| Guide | Read it when you want to |
| --- | --- |
| [BSON codecs](codecs.md) | derive or write a codec, rename fields, or use `medeia`, `zio-bson` or `calypso` |
| [Repositories](repositories.md) | define a primary key and use `BaseMongoRepository` |
| [Counters and leases](counters-and-leases.md) | hand out sequence numbers, or let one replica do a job |
| [Testing](testing.md) | unit-test code that uses a collection or a repository, with no server |

## Runtime and errors

| Guide | Read it when you want to |
| --- | --- |
| [Runtimes](runtimes.md) | compare the four backends, tune the stream bridge, or write a backend |
| [Errors](errors.md) | handle a `MongoError` or a decoding failure |

## Other documents

* [CHANGELOG.md](../CHANGELOG.md): what changed in each release.
* [COMPATIBILITY.md](../COMPATIBILITY.md): the compatibility policy and a migration guide for every release.
* [DESIGN.md](../DESIGN.md): why the API has the shape it has.
* [BENCHMARKS.md](../BENCHMARKS.md): `mongo4s` against mongo4cats, its codecs against the others, and the runtimes.
* [ROADMAP.md](../ROADMAP.md): what is not covered yet.
* [examples/](../examples/src/main/scala/mongo4s/examples): runnable applications, and
  [`ReadmeSnippets.scala`](../examples/src/main/scala/mongo4s/examples/ReadmeSnippets.scala), which compiles most of
  the code shown in these guides.
