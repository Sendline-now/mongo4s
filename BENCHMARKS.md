# Benchmarks

[← back to the README](README.md)

What `mongo4s` costs next to mongo4cats and the plain Java driver, how its codecs compare with the others, and which
runtime is the fastest. Every number here is the time or the memory of **one operation, so lower is better**.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/clients-dark.svg">
  <img src="benchmarks/charts/clients-light.svg" width="480" alt="Reading 1,000 orders on cats-effect: mongo4s takes 3.6 ms and 7.2 MB, mongo4cats 9.1 to 9.9 ms and 35 to 47 MB, the plain Java driver 3.2 ms and 5.6 MB">
</picture>

* **Reading 1,000 documents takes 3.6 ms with `mongo4s` and 9.1–9.9 ms with mongo4cats.** The Java driver on its
  own, with a codec written by hand for this one class, takes 3.2 ms.
* **It allocates 7.2 MB, where mongo4cats allocates 35–47 MB.** Less garbage means fewer pauses under load.
* **A stream of 100,000 documents takes 270 ms, 7% more than the plain driver.** mongo4cats takes about 870 ms and
  allocates five to seven times the memory.
* **On a single document the clients are close in time.** Most of it is the round trip to the server.
* **The default codec is nearly as fast as one written by hand**, and three to four times as fast as the
  circe and zio-json codecs of mongo4cats.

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
| Read one order by id | 0.14 ms | 0.21 ms | 0.21 ms | 0.22 ms |
| Read 100 orders | 0.40 ms | 0.46 ms | 1.00 ms | 1.07 ms |
| Read 1,000 orders | 3.23 ms | 3.58 ms | 9.13 ms | 9.88 ms |
| Stream 1,000 orders | 2.68 ms | 3.37 ms | 9.70 ms | 10.0 ms |
| Stream 100,000 orders | 251 ms | 270 ms | 873 ms | 868 ms |
| Insert one order | 0.16 ms | 0.19 ms | 0.21 ms | 0.21 ms |
| Insert 100 orders | 0.79 ms | 0.85 ms | 1.51 ms | 1.56 ms |
| Update one order | 0.18 ms | 0.22 ms | 0.22 ms | 0.22 ms |

Memory allocated in the JVM:

| Operation | Plain Java driver | **mongo4s** | mongo4cats + circe | mongo4cats + zio-json |
| --- | ---: | ---: | ---: | ---: |
| Read one order by id | 34.7 KB | 40.8 KB | 79.3 KB | 66.8 KB |
| Read 100 orders | 0.59 MB | 0.75 MB | 4.73 MB | 3.50 MB |
| Read 1,000 orders | 5.61 MB | 7.21 MB | 47.0 MB | 34.7 MB |
| Stream 1,000 orders | 5.61 MB | 7.30 MB | 49.8 MB | 37.4 MB |
| Stream 100,000 orders | 0.54 GB | 0.70 GB | 4.86 GB | 3.65 GB |
| Insert one order | 25.9 KB | 28.5 KB | 53.9 KB | 51.4 KB |
| Insert 100 orders | 0.31 MB | 0.34 MB | 2.88 MB | 2.67 MB |
| Update one order | 23.3 KB | 25.2 KB | 25.6 KB | 25.7 KB |

### On ZIO

Time:

| Operation | Plain Java driver | **mongo4s** | mongo4cats + circe | mongo4cats + zio-json |
| --- | ---: | ---: | ---: | ---: |
| Read one order by id | 0.14 ms | 0.24 ms | 0.23 ms | 0.23 ms |
| Read 100 orders | 0.40 ms | 0.44 ms | 1.00 ms | 1.08 ms |
| Read 1,000 orders | 3.23 ms | 3.48 ms | 9.18 ms | 9.57 ms |
| Stream 1,000 orders | 2.68 ms | 3.33 ms | 9.25 ms | 9.90 ms |
| Stream 100,000 orders | 251 ms | 262 ms | 858 ms | 926 ms |
| Insert one order | 0.16 ms | 0.19 ms | 0.20 ms | 0.19 ms |
| Insert 100 orders | 0.79 ms | 0.87 ms | 1.43 ms | 1.55 ms |
| Update one order | 0.18 ms | 0.21 ms | 0.21 ms | 0.21 ms |

Memory allocated in the JVM:

| Operation | Plain Java driver | **mongo4s** | mongo4cats + circe | mongo4cats + zio-json |
| --- | ---: | ---: | ---: | ---: |
| Read one order by id | 34.7 KB | 41.1 KB | 79.0 KB | 66.6 KB |
| Read 100 orders | 0.59 MB | 0.75 MB | 4.73 MB | 3.50 MB |
| Read 1,000 orders | 5.61 MB | 7.21 MB | 47.0 MB | 34.7 MB |
| Stream 1,000 orders | 5.61 MB | 7.33 MB | 47.1 MB | 34.8 MB |
| Stream 100,000 orders | 0.54 GB | 0.71 GB | 4.60 GB | 3.38 GB |
| Insert one order | 25.9 KB | 28.7 KB | 53.7 KB | 50.7 KB |
| Insert 100 orders | 0.31 MB | 0.34 MB | 2.86 MB | 2.67 MB |
| Update one order | 23.3 KB | 25.4 KB | 25.2 KB | 25.0 KB |

### What to take from it

* **The more documents an operation moves, the larger the difference.** Reading 1,000 orders costs `mongo4s`
  about 10% more time than the plain driver. mongo4cats takes about three times as long as the driver, because it
  builds its own tree of values and then JSON between the bytes and your class.
* **Writes of many documents follow the same pattern.** Inserting 100 orders is about 1.7 times as fast as with
  mongo4cats, with an eighth of the garbage.
* **A long stream costs little more than the driver.** Every document goes through the runtime's own stream. On 1,000
  orders that adds about 25% to the driver's time. On 100,000 orders it adds 4–9%, because a stream asks the server
  for larger batches as it goes: 256 documents first, then twice as many each time, up to 4,096. A stream of
  mongo4cats takes about three times as long as one of `mongo4s`.
* **On one document nobody stands out.** Reading one order by id takes `mongo4s` and mongo4cats 0.21–0.24 ms, and the
  differences between them are within the error of the measurement. Single inserts and updates are within a few percent
  either way.
* **A network makes these differences smaller.** Here the server is on the same machine. The memory
  stays the same wherever the server is.

## Codecs

A codec turns the bytes of a document into your class and back. There is no server in this part.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/charts/codecs-dark.svg">
  <img src="benchmarks/charts/codecs-light.svg" width="480" alt="Reading and writing one order: WireCodec takes 2.10 and 1.98 µs, the circe codec of mongo4cats 6.55 and 5.88 µs">
</picture>

The same order, twelve fields and ten items:

| Codec | Read: time | Read: memory | Write: time | Write: memory |
| --- | ---: | ---: | ---: | ---: |
| Hand-written code | 2.01 µs | 5.81 KB | 1.68 µs | 5.55 KB |
| **mongo4s WireCodec** | 2.10 µs | 7.45 KB | 1.98 µs | 5.84 KB |
| calypso | 3.55 µs | 16.2 KB | 2.95 µs | 13.3 KB |
| medeia | 3.52 µs | 16.7 KB | 4.27 µs | 21.3 KB |
| zio-bson | 3.33 µs | 15.4 KB | 4.89 µs | 21.5 KB |
| mongo4cats + zio-json | 7.95 µs | 41.6 KB | 6.70 µs | 29.3 KB |
| mongo4cats + circe | 6.55 µs | 42.4 KB | 5.88 µs | 30.1 KB |

A small document, a person of seven fields with an address:

| Codec | Read: time | Read: memory | Write: time | Write: memory |
| --- | ---: | ---: | ---: | ---: |
| Hand-written code | 0.34 µs | 1.06 KB | 0.26 µs | 1.72 KB |
| **mongo4s WireCodec** | 0.36 µs | 1.16 KB | 0.29 µs | 1.78 KB |
| calypso | 0.61 µs | 3.14 KB | 0.45 µs | 3.15 KB |
| medeia | 0.61 µs | 3.09 KB | 0.66 µs | 4.52 KB |
| zio-bson | 0.58 µs | 2.76 KB | 0.81 µs | 4.69 KB |
| mongo4cats + zio-json | 1.19 µs | 7.41 KB | 1.03 µs | 5.27 KB |
| mongo4cats + circe | 1.23 µs | 7.85 KB | 0.99 µs | 6.08 KB |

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
| Read one order by id | 0.14 ms | 0.21 ms | 0.24 ms | 0.22 ms | 0.27 ms |
| Read 100 orders | 0.40 ms | 0.46 ms | 0.44 ms | 0.48 ms | 0.52 ms |
| Read 1,000 orders | 3.23 ms | 3.58 ms | 3.48 ms | 3.76 ms | 3.62 ms |
| Stream 1,000 orders | 2.68 ms | 3.37 ms | 3.33 ms | 3.24 ms | 3.33 ms |
| Stream 100,000 orders | 251 ms | 270 ms | 262 ms | 274 ms | 263 ms |
| Insert one order | 0.16 ms | 0.19 ms | 0.19 ms | 0.16 ms | 0.22 ms |
| Insert 100 orders | 0.79 ms | 0.85 ms | 0.87 ms | 0.80 ms | 0.82 ms |
| Update one order | 0.18 ms | 0.22 ms | 0.21 ms | 0.18 ms | 0.27 ms |

Memory is about the same on all four, within 10%.

* If your application already uses a runtime, stay with it. The differences are smaller than one query without an index.
* rapid has the shortest path for a single write, and takes a little longer than the others to read a large result.
* These are calls one at a time. They say nothing about how a runtime schedules thousands of fibers.

## Getting the most out of mongo4s

### Read large results directly

`getDirectCollection` and `aggregateDirect` read the bytes straight into your class. `getCollection` with another codec,
and `aggregate`, build a `BsonDocument` for each result first. One aggregation that returns small documents of seven fields:

| Output | 10 documents | 10,000 documents | Memory for 10,000 |
| --- | ---: | ---: | ---: |
| `aggregateDirect` | 0.31 ms | **10.4 ms** | **11.7 MB** |
| `aggregate`, the same `WireCodec` | 0.35 ms | 15.2 ms | 27.2 MB |
| `aggregate`, a medeia codec | 0.35 ms | 13.9 ms | 29.9 MB |

With ten documents the differences are within the noise.

The same holds for a wide entity of twenty fields, with options, a sum type and a map:

| Codec | Read | Write |
| --- | ---: | ---: |
| `WireCodec`, directly | **3.72 µs** | **2.85 µs** |
| `WireCodec`, through a `BsonDocument` | 6.08 µs | 5.10 µs |

### Build large filters at once

Each `&&` copies the conditions collected so far, which shows when a filter is built in a loop. With 250 conditions:

| Code | Time | Memory |
| --- | ---: | ---: |
| `Filter.and(conditions*)` | **0.87 µs** | **24 B** |
| `conditions.reduce(_ && _)` | 139 µs | 768 KB |

`Update.combine(changes*)` is the same for updates. For a handful of conditions written by hand, use whichever reads better.

## How it was measured

Measured with [JMH](https://github.com/openjdk/jmh): the clients and the runtimes on December 19, 2026, the codecs and
the advice on December 17 and 18. The code is in
[benchmarks](benchmarks/src/main/scala/mongo4s/benchmarks): `ClientBenchmark` for the clients and the runtimes,
`OrderCodecBenchmark` and `WireFreeCodecBenchmark` for the codecs, and `AggregateBenchmark`, `WideEntityBenchmark` and
`RenderBenchmark` for the advice. The module has more suites, which guard against regressions.

* One call at a time, from one thread, on a connection that is already open. Each number is the mean of 3 JVMs with 5
  iterations each, after a warmup.
* JMH's 99.9% error is under 7% of the score for the clients, except for reading one order by id on cats-effect, where
  it reaches 11%. For the codecs it is under 4%. Read smaller differences as none.
* Each benchmark first checks that every library reads back equal documents.
* The memory is what the client allocates in the JVM. It leaves out the server.
* MongoDB and the JVM run in two containers that share a loopback interface, on separate CPU sets.

| | |
| --- | --- |
| Machine | Intel Core i7-13700KF, 64 GB RAM, Ubuntu 24.04 in WSL 2 |
| MongoDB | 8.2.12, standalone, 2 GB cache |
| JVM | Temurin 25.0.5.1, G1, a 1 GB heap |
| Libraries | Java driver 5.17.0, mongo4cats 0.8.0, circe 0.14.17, zio-json 1.1.0, medeia 1.0.10, calypso 0.7.0, zio-bson 1.0.12 |
| Runtimes | cats-effect 3.7.1, fs2 3.16.0, ZIO 2.1.27, rapid 2.10.0, Kyo 1.0.0-RC7 |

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
