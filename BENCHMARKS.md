# Benchmarks

[← back to the README](README.md)

What `mongo4s` costs next to mongo4cats and the plain Java driver, how its codecs compare with the others, and which
runtime is the fastest. Every number here is the time or the memory of **one operation, so lower is better**.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/clients-dark.svg">
  <img src="benchmarks/charts/clients-light.svg" width="480" alt="Reading 1,000 orders on cats-effect: mongo4s takes 2.9 ms and 6.7 MB, mongo4cats 9.2 to 9.9 ms and 36 to 49 MB, the plain Java driver 2.9 ms and 5.9 MB">
</picture>

* **Reading 1,000 documents takes 2.9 ms with `mongo4s` and 9.2–9.9 ms with mongo4cats.** The Java driver on its
  own, with a codec written by hand for this one class, takes 2.9 ms as well.
* **It allocates 6.7 MB, where mongo4cats allocates 36–49 MB.** Less garbage means fewer pauses under load.
* **A stream of 100,000 documents takes 256 ms, level with the plain driver.** mongo4cats takes 900–940 ms and
  allocates six to eight times the memory.
* **On a single document the clients are close in time.** Most of it is the round trip to the server.
* **The default codec reads as fast as one written by hand and writes about 12% slower.** It is three to four times
  as fast as the circe and zio-json codecs of mongo4cats.

On this page:

* [mongo4s, mongo4cats and the Java driver](#mongo4s-mongo4cats-and-the-java-driver)
* [Codecs](#codecs)
* [Choosing a runtime](#choosing-a-runtime)
* [Getting the most out of mongo4s](#getting-the-most-out-of-mongo4s)
* [How it was measured](#how-it-was-measured)

## mongo4s, mongo4cats and the Java driver

All of them talk to the same MongoDB on the same machine and work with the same document: an order of twelve fields with
a delivery address and ten items, 1.1 KB of BSON. `mongo4s` uses its default
[`WireCodec`](docs/codecs.md) through `getDirectCollection`. mongo4cats 0.8.0 is measured with both of its codec modules.

The plain Java driver shows what the work costs without any Scala library. The difference between its column and
another one is the overhead of that library.

### On cats-effect

Time:

| Operation | Plain Java driver | **mongo4s** | mongo4cats + circe | mongo4cats + zio-json |
| --- | ---: | ---: | ---: | ---: |
| Read one order by id | 0.15 ms | 0.19 ms | 0.20 ms | 0.21 ms |
| Read 100 orders | 0.44 ms | 0.48 ms | 1.08 ms | 1.16 ms |
| Read 1,000 orders | 2.88 ms | 2.92 ms | 9.17 ms | 9.87 ms |
| Stream 1,000 orders | 2.94 ms | 3.47 ms | 10.4 ms | 10.8 ms |
| Stream 100,000 orders | 253 ms | 256 ms | 897 ms | 943 ms |
| Insert one order | 0.18 ms | 0.22 ms | 0.23 ms | 0.23 ms |
| Insert 100 orders | 0.79 ms | 0.84 ms | 1.41 ms | 1.46 ms |
| Update one order | 0.25 ms | 0.29 ms | 0.29 ms | 0.30 ms |

Memory allocated in the JVM:

| Operation | Plain Java driver | **mongo4s** | mongo4cats + circe | mongo4cats + zio-json |
| --- | ---: | ---: | ---: | ---: |
| Read one order by id | 36.2 KB | 38.9 KB | 81.1 KB | 68.5 KB |
| Read 100 orders | 0.62 MB | 0.70 MB | 4.96 MB | 3.67 MB |
| Read 1,000 orders | 5.88 MB | 6.66 MB | 49.1 MB | 36.4 MB |
| Stream 1,000 orders | 5.88 MB | 6.76 MB | 52.3 MB | 39.2 MB |
| Stream 100,000 orders | 0.59 GB | 0.67 GB | 5.22 GB | 3.92 GB |
| Insert one order | 26.5 KB | 29.1 KB | 55.3 KB | 52.5 KB |
| Insert 100 orders | 0.33 MB | 0.36 MB | 3.01 MB | 2.80 MB |
| Update one order | 24.1 KB | 25.8 KB | 26.2 KB | 26.3 KB |

### On ZIO

Time:

| Operation | Plain Java driver | **mongo4s** | mongo4cats + circe | mongo4cats + zio-json |
| --- | ---: | ---: | ---: | ---: |
| Read one order by id | 0.15 ms | 0.17 ms | 0.19 ms | 0.19 ms |
| Read 100 orders | 0.44 ms | 0.47 ms | 1.07 ms | 1.13 ms |
| Read 1,000 orders | 2.88 ms | 2.95 ms | 9.02 ms | 9.71 ms |
| Stream 1,000 orders | 2.94 ms | 3.55 ms | 9.99 ms | 10.4 ms |
| Stream 100,000 orders | 253 ms | 250 ms | 901 ms | 978 ms |
| Insert one order | 0.18 ms | 0.21 ms | 0.22 ms | 0.22 ms |
| Insert 100 orders | 0.79 ms | 0.84 ms | 1.37 ms | 1.43 ms |
| Update one order | 0.25 ms | 0.27 ms | 0.27 ms | 0.26 ms |

Memory allocated in the JVM:

| Operation | Plain Java driver | **mongo4s** | mongo4cats + circe | mongo4cats + zio-json |
| --- | ---: | ---: | ---: | ---: |
| Read one order by id | 36.2 KB | 39.2 KB | 81.0 KB | 68.1 KB |
| Read 100 orders | 0.62 MB | 0.70 MB | 4.94 MB | 3.67 MB |
| Read 1,000 orders | 5.88 MB | 6.66 MB | 49.3 MB | 36.4 MB |
| Stream 1,000 orders | 5.88 MB | 6.79 MB | 49.3 MB | 36.5 MB |
| Stream 100,000 orders | 0.59 GB | 0.67 GB | 4.92 GB | 3.64 GB |
| Insert one order | 26.5 KB | 29.4 KB | 54.8 KB | 52.2 KB |
| Insert 100 orders | 0.33 MB | 0.36 MB | 3.01 MB | 2.80 MB |
| Update one order | 24.1 KB | 26.0 KB | 25.8 KB | 25.8 KB |

### What to take from it

* **The more documents an operation moves, the larger the difference.** Reading 1,000 orders takes `mongo4s` as
  long as the plain driver, within the error, and 13% more memory. mongo4cats takes more than three times as long as
  the driver, because it builds its own tree of values and then JSON between the bytes and your class.
* **Writes of many documents follow the same pattern.** Inserting 100 orders is about 1.7 times as fast as with
  mongo4cats, with an eighth of the garbage.
* **A long stream costs little more than the driver.** Every document goes through the runtime's own stream. On 1,000
  orders that adds about 20% to the driver's time. On 100,000 orders it is level with the driver, within the error,
  because a stream asks the server for larger batches as it goes: 256 documents first, then twice as many each time,
  up to 4,096. A stream of mongo4cats takes three and a half to four times as long as one of `mongo4s`.
* **On one document the differences are small.** Reading one order by id takes `mongo4s` 0.17–0.19 ms and mongo4cats
  0.19–0.21 ms. Single inserts and updates are within a few percent either way.
* **A network makes these differences smaller.** Here the server is on the same machine. The memory
  stays the same wherever the server is.

## Codecs

A codec turns the bytes of a document into your class and back. There is no server in this part.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/codecs-dark.svg">
  <img src="benchmarks/charts/codecs-light.svg" width="480" alt="Reading and writing one order: WireCodec takes 1.96 and 1.91 µs, the circe codec of mongo4cats 6.56 and 6.18 µs">
</picture>

The same order, twelve fields and ten items:

| Codec | Read: time | Read: memory | Write: time | Write: memory |
| --- | ---: | ---: | ---: | ---: |
| Hand-written code | 1.95 µs | 5.95 KB | 1.71 µs | 5.69 KB |
| **mongo4s WireCodec** | 1.96 µs | 6.73 KB | 1.91 µs | 5.97 KB |
| calypso | 3.52 µs | 16.5 KB | 3.01 µs | 13.6 KB |
| medeia | 3.54 µs | 17.1 KB | 4.24 µs | 21.7 KB |
| zio-bson | 3.31 µs | 15.7 KB | 4.81 µs | 22.0 KB |
| mongo4cats + zio-json | 7.99 µs | 42.6 KB | 6.64 µs | 30.1 KB |
| mongo4cats + circe | 6.56 µs | 43.4 KB | 6.18 µs | 30.9 KB |

A small document, a person of seven fields with an address:

| Codec | Read: time | Read: memory | Write: time | Write: memory |
| --- | ---: | ---: | ---: | ---: |
| Hand-written code | 0.34 µs | 1.09 KB | 0.25 µs | 1.75 KB |
| **mongo4s WireCodec** | 0.33 µs | 1.19 KB | 0.29 µs | 1.83 KB |
| calypso | 0.60 µs | 3.18 KB | 0.44 µs | 3.22 KB |
| medeia | 0.62 µs | 3.17 KB | 0.66 µs | 4.63 KB |
| zio-bson | 0.60 µs | 2.82 KB | 0.79 µs | 4.79 KB |
| mongo4cats + zio-json | 1.23 µs | 7.52 KB | 1.09 µs | 5.40 KB |
| mongo4cats + circe | 1.22 µs | 8.05 KB | 1.02 µs | 6.17 KB |

* **Hand-written code** is a codec for this one class on the driver's own reader and writer. It is the practical limit.
* **`WireCodec`** is what you get from `derives WireCodec`. It reads and writes the bytes directly, with nothing in
  between.
* **calypso, medeia and zio-bson** are other BSON libraries that [`mongo4s` can use](docs/codecs.md). They
  build a BSON value first.
* **circe and zio-json** are measured with mongo4cats, which goes through its own BSON values and then JSON.

## Choosing a runtime

The API is the same on all four, so this is a choice between effect systems and not between features. The same
operations as above:

| Operation | Plain Java driver | cats-effect | ZIO | rapid | Kyo |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read one order by id | 0.15 ms | 0.19 ms | 0.17 ms | 0.15 ms | 0.21 ms |
| Read 100 orders | 0.44 ms | 0.48 ms | 0.47 ms | 0.43 ms | 0.49 ms |
| Read 1,000 orders | 2.88 ms | 2.92 ms | 2.95 ms | 3.22 ms | 3.03 ms |
| Stream 1,000 orders | 2.94 ms | 3.47 ms | 3.55 ms | 3.65 ms | 3.83 ms |
| Stream 100,000 orders | 253 ms | 256 ms | 250 ms | 260 ms | 252 ms |
| Insert one order | 0.18 ms | 0.22 ms | 0.21 ms | 0.18 ms | 0.23 ms |
| Insert 100 orders | 0.79 ms | 0.84 ms | 0.84 ms | 0.82 ms | 0.86 ms |
| Update one order | 0.25 ms | 0.29 ms | 0.27 ms | 0.25 ms | 0.29 ms |

Memory is about the same on all four, within 10%.

* If your application already uses a runtime, stay with it. The differences are smaller than one query without an index.
* rapid has the shortest path for a single document, read or written, and takes a little longer than the others to
  read a large result.
* These are calls one at a time. They say nothing about how a runtime schedules thousands of fibers.

## Getting the most out of mongo4s

### Read large results directly

`getDirectCollection` and `aggregateDirect` read the bytes straight into your class. `getCollection` with another codec,
and `aggregate`, build a `BsonDocument` for each result first. One aggregation that returns small documents of seven fields:

| Output | 10 documents | 10,000 documents | Memory for 10,000 |
| --- | ---: | ---: | ---: |
| `aggregateDirect` | 0.27 ms | **9.64 ms** | **11.0 MB** |
| `aggregate`, the same `WireCodec` | 0.31 ms | 14.3 ms | 26.3 MB |
| `aggregate`, a medeia codec | 0.31 ms | 12.5 ms | 31.8 MB |

With ten documents the differences are within the noise.

The same holds for a wide entity of twenty fields, with options, a sum type and a map:

| Codec | Read | Write |
| --- | ---: | ---: |
| `WireCodec`, directly | **3.01 µs** | **2.69 µs** |
| `WireCodec`, through a `BsonDocument` | 5.30 µs | 4.60 µs |

### Build large filters at once

Each `&&` copies the conditions collected so far, which shows when a filter is built in a loop. With 250 conditions:

| Code | Time | Memory |
| --- | ---: | ---: |
| `Filter.and(conditions*)` | **0.85 µs** | **24 B** |
| `conditions.reduce(_ && _)` | 134 µs | 787 KB |

`Update.combine(changes*)` is the same for updates. For a handful of conditions written by hand, use whichever reads better.

## How it was measured

Measured with [JMH](https://github.com/openjdk/jmh) on December 20, 2026. The code is in
[benchmarks](benchmarks/src/main/scala/mongo4s/benchmarks): `ClientBenchmark` for the clients and the runtimes,
`OrderCodecBenchmark` and `WireFreeCodecBenchmark` for the codecs, and `AggregateBenchmark`, `WideEntityBenchmark` and
`RenderBenchmark` for the advice. The module has more suites, which guard against regressions.

* One call at a time, from one thread, on a connection that is already open. Each number is the mean of 3 JVMs with 5
  iterations each, after a warmup.
* JMH's 99.9% error is under 7% of the score for the clients and the codecs. For the aggregation of ten documents it
  reaches 18%. Read smaller differences as none.
* Each benchmark first checks that every library reads back equal documents.
* The memory is what the client allocates in the JVM. It leaves out the server.
  Memory is in decimal units: 1 KB is 1,000 bytes.
* MongoDB and the JVM run in two containers that share a loopback interface, on separate CPU sets.

| | |
| --- | --- |
| Machine | Intel Core i7-13700KF, 64 GB RAM, Ubuntu 24.04 in WSL 2 |
| MongoDB | 8.2.12, standalone, 2 GB cache |
| JVM | Temurin 25.0.5.1, G1, a 1 GB heap |
| Libraries | Java driver 5.17.0, mongo4cats 0.8.0, circe 0.14.17, zio-json 1.1.0, medeia 1.0.10, calypso 0.7.0, zio-bson 1.0.12 |
| Runtimes | cats-effect 3.7.1, fs2 3.16.0, ZIO 2.1.28, rapid 2.10.0, Kyo 1.0.0-RC7 |

### Reproducing the run

It needs Linux, JDK 25, sbt, Docker, Python 3 and curl. The [runner](benchmarks/run-linux.sh) starts a disposable MongoDB
and stops it at the end.

```bash
SMOKE=1 bash benchmarks/run-linux.sh                       # a few minutes: checks the setup
bash benchmarks/run-linux.sh                               # everything, about two hours
SUITES="OrderCodec Client" bash benchmarks/run-linux.sh    # only these suites
python3 benchmarks/report.py target/jmh-<date>             # the tables and charts of this page
```

By default the JVM takes CPUs 0–15 and MongoDB 16–23. On a smaller machine set `JVM_CPUS` and `DB_CPUS` to two sets that
do not overlap.
