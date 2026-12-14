# Benchmarks

[← back to the README](README.md)

Ten [JMH suites](benchmarks/src/main/scala/mongo4s/benchmarks) measured on 2026-12-14 on the way from 7.0.0 to 7.1.0.
The [query tests](#building-a-query) compare the published 7.0.0 core with the 7.1.0 one, named "current" below. The
[wire codec](#bson-bytes) and [runtime](#runtime-overhead) tables include mongo4cats 0.8.0.

**Reading the tables.** Each cell gives **ops/s ± JMH error / bytes allocated per operation**. For example,
`2,000 ± 100 / 512` means 2,000 operations per second and 512 bytes allocated per operation in the JVM. The error
is the half-width of JMH's 99.9% confidence interval for the throughput score. Small differences within the noise
need another run. Server memory, network traffic and disk writes are outside the JVM allocation figures.

## Talking to a server

[PingBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/PingBenchmark.scala) reuses a connected cats-effect
client and samples the elapsed time of `pingOrRaise`. **p50 135 µs, p95 176 µs, p99 219 µs**.
This includes the client runtime, driver, TCP, scheduling and the server command. Connection establishment is outside
the measurement.

MongoDB and JMH run in separate containers sharing a Linux network namespace. The server has `--network none`
and listens on `127.0.0.1:27018`. The worker joins it with `--network container:<id>`. Both saw only `lo`.
No packets cross a Docker bridge or a Windows port forward. WSL still schedules virtual CPUs, and both processes
share a physical machine. These numbers describe one client on loopback. Remote latency, TLS, replication and
concurrent clients can change the results.

## Building a query

[RenderBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/RenderBenchmark.scala) starts with 250 existing
predicates or changes in a Scala `List`. The batch methods pass the list to `Filter.and` or `Update.combine` once.
The chain methods reduce it with `&&` or `.and`. This times construction only. All 250 changes target
the same field. The benchmark never renders or submits them to MongoDB.

| Method | 7.0.0 core | Current core |
| --- | ---: | ---: |
| `buildFilterAtOnce` | 617,576 ± 25,965 / 12,024 | 1,188,354 ± 54,536 / 24.01 |
| `buildFilterByChain` | 7,451 ± 346 / 786,865 | 7,515 ± 377 / 786,769 |
| `buildUpdateAtOnce` | 496,030,979 ± 26,286,893 / 24.00 | 491,051,928 ± 22,516,746 / 24.00 |
| `buildUpdateByChain` | 12,127 ± 146 / 758,953 | 11,109 ± 314 / 758,953 |

For a dynamic list, prefer `Filter.and(terms*)` or `Update.combine(changes*)`. Repeated appends copy a growing
prefix. The current `Filter.and` can reuse an already flat list. `Update.combine` can wrap a list directly, so
its unusually high rate says little about preparing the changes themselves.

For the flat list, `Filter.and` reached 1.92× the 7.0.0 throughput and saved 12,000 bytes per operation.
Chaining `&&` still allocated about 787 kB per operation. The unchanged chained update control also ran
about 8% slower in this series. Repeat that comparison in alternating order before attributing it to a code change.

## Rendering a query

The first two rows render a five-condition filter and a ten-change update with snake_case field names.
The last two build and render an `$in` over 1,000 prebuilt IDs.

| Method | 7.0.0 core | Current core |
| --- | ---: | ---: |
| `renderFilter` | 2,433,944 ± 619,546 / 2,928 | 2,309,381 ± 352,113 / 2,960 |
| `renderUpdate` | 1,361,054 ± 42,096 / 3,808 | 1,130,595 ± 275,487 / 3,864 |
| `inThousandOpaqueIds` | 80,720 ± 18,349 / 48,544 | 82,951 ± 19,262 / 48,544 |
| `inThousandStrings` | 157,181 ± 9,191 / 48,512 | 155,386 ± 5,966 / 48,512 |

## Error translation

[ErrorTranslationBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/ErrorTranslationBenchmark.scala) drains
a synchronous publisher, with and without `RsBridgeSupport.translating`. Every subscription succeeds. These rows
measure the wrapper on the success path. They cannot show the cost of processing a failed bulk write.

| Elements | 7.0.0 plain | 7.0.0 wrapped | Current plain | Current wrapped |
| --- | ---: | ---: | ---: | ---: |
| 1 | 95,774,125 ± 3,239,461 / 24.00 | 98,329,621 ± 439,297 / 24.00 | 94,416,487 ± 6,119,391 / 24.00 | 95,745,095 ± 3,398,774 / 24.00 |
| 100 | 2,769,315 ± 79,277 / 24.00 | 2,800,173 ± 87,230 / 24.00 | 2,795,101 ± 103,709 / 24.00 | 2,712,269 ± 148,150 / 24.00 |
| 10,000 | 28,286 ± 1,154 / 24.25 | 29,402 ± 1,226 / 44.32 | 28,618 ± 1,263 / 24.25 | 30,255 ± 722 / 43.72 |

## BSON bytes

[WireFreeCodecBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/WireFreeCodecBenchmark.scala) writes a
seven-field person with a nested address to a byte array or reads it back from prepared bytes. The hand-written
codec is specific to this schema. The other rows include any intermediate representation each implementation needs.

| Codec | Encode | Decode |
| --- | ---: | ---: |
| WireCodec | 3,662,769 ± 50,457 / 1,824 | 2,937,641 ± 43,968 / 1,195 |
| Hand-written | 4,172,905 ± 245,083 / 1,755 | 3,107,736 ± 83,079 / 1,088 |
| medeia | 1,622,656 ± 67,287 / 4,645 | 1,713,144 ± 64,747 / 3,176 |
| calypso | 2,279,208 ± 61,871 / 3,224 | 1,651,881 ± 26,965 / 3,291 |
| zio-bson | 1,347,303 ± 56,975 / 4,792 | 1,830,872 ± 45,830 / 2,824 |
| mongo4cats + circe | 1,080,326 ± 44,498 / 6,168 | 855,526 ± 21,007 / 8,040 |
| mongo4cats + zio-json | 1,041,329 ± 29,077 / 5,403 | 880,781 ± 28,371 / 7,536 |

## In-memory documents

[CodecBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/CodecBenchmark.scala) stops at the library's
in-memory representation. mongo4s uses `org.bson.BsonDocument` and mongo4cats uses its own `BsonValue`. The
[byte benchmark](#bson-bytes) gives both libraries the same endpoint.

| Codec | Encode | Decode |
| --- | ---: | ---: |
| DocumentCodecBridge | 5,642,257 ± 168,432 / 1,344 | 4,536,591 ± 59,666 / 808 |
| medeia | 3,437,454 ± 47,798 / 2,760 | 6,700,822 ± 181,605 / 1,296 |
| calypso | 8,395,428 ± 188,573 / 1,365 | 7,814,984 ± 1,200,320 / 1,328 |
| zio-bson | 2,430,555 ± 29,490 / 2,808 | 6,804,134 ± 140,449 / 920 |
| mongo4cats + circe | 2,213,521 ± 53,159 / 3,184 | 1,731,390 ± 45,435 / 5,680 |
| mongo4cats + zio-json | 2,378,409 ± 108,500 / 2,384 | 1,654,044 ± 20,866 / 5,312 |

## Scalar fields

[ScalarWireCodecBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/ScalarWireCodecBenchmark.scala) changes
how four fields in one audit record reach BSON bytes. The bridge converts `ObjectId`, `UUID`, `Instant` and
`BigDecimal` through `BsonValueCodec`.

| Codec | Encode | Decode |
| --- | ---: | ---: |
| Native | 4,388,522 ± 95,991 / 1,800 | 3,763,602 ± 125,868 / 1,208 |
| Bridged | 3,807,751 ± 98,820 / 2,064 | 3,279,185 ± 101,961 / 1,568 |

## A consumer-shaped entity — wide, optional, nested

[WideEntityBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/WideEntityBenchmark.scala) uses a 20-field
event with optional values, a sum type, nested periods and a map of scores. Both paths use the same derived
codec. The bridged path goes through a BSON document.

| Codec | Encode | Decode |
| --- | ---: | ---: |
| WireCodec | 376,649 ± 21,060 / 5,816 | 293,224 ± 15,905 / 10,680 |
| Bridged | 224,853 ± 8,947 / 13,552 | 186,884 ± 2,985 / 19,123 |

## Effects

[EffectBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/EffectBenchmark.scala) builds and runs **1,000**
steps per operation. The brackets and guarantees use a trivial finalizer. There is no database I/O.

| Runtime | flatMap | bracket | guaranteeCase |
| --- | ---: | ---: | ---: |
| cats | 24,578 ± 1,770 / 80,764 | 5,561 ± 64.43 / 894,695 | 7,258 ± 376 / 576,766 |
| zio | 84,145 ± 2,445 / 118,600 | 6,929 ± 322 / 932,936 | 7,566 ± 123 / 775,009 |
| rapid | 71,377 ± 1,841 / 78,336 | 12,996 ± 315 / 516,302 | 19,004 ± 413 / 318,348 |
| kyo | 32,802 ± 1,692 / 15,619 | 303 ± 22.00 / 6,424,444 | 482 ± 36.64 / 4,618,435 |

## Aggregation through a cursor — real `MongoDB`

[AggregateBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/AggregateBenchmark.scala) runs a single
`$match` that selects every row. One operation drains the entire cursor into a collection and returns its size.
The direct and bridged rows use the same derived codec. The third path uses a medeia document codec.

| Output codec | 10 documents | 10,000 documents |
| --- | ---: | ---: |
| Direct | 4,483 ± 321 / 48,300 | 112 ± 2.59 / 12,285,370 |
| Bridged | 4,586 ± 158 / 62,402 | 76.52 ± 1.31 / 28,364,224 |
| medeia | 4,551 ± 190 / 67,631 | 86.96 ± 2.08 / 31,830,996 |

## Runtime overhead

[RuntimeBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/RuntimeBenchmark.scala) reuses connected clients
on the same driver. Each fork starts with fresh collections. mongo4s uses medeia except for **cats direct**
(`getDirectCollection`). mongo4cats uses circe except for **cats zio-json**.

**The `mongo4s · zio` rows are from before its last change in 7.1.0** and show the cost that change removed: every
single result went through a `ZStream`. In a before-and-after run on the same machine, `FindOneById` went from 88.8 to
38.9 kB per call, level with `cats`, and `FindAll` from 436 to 358 kB. `FindStream` did not change.

### Reads

Each read collection has 200 people. `FindOneById` rotates through an ordinary unindexed `id` field.
`FindOneByFilter` selects the first match for age 25. `Count` counts active people.

| Stack | FindOneById | FindOneByFilter | Count |
| --- | ---: | ---: | ---: |
| mongo4s · cats | 4,412 ± 281 / 37,759 | 4,847 ± 257 / 37,589 | 2,568 ± 103 / 33,825 |
| mongo4s · cats direct | 4,539 ± 301 / 35,721 | 4,949 ± 309 / 35,580 | 2,602 ± 106 / 33,793 |
| mongo4s · zio | 3,155 ± 450 / 85,983 | 3,334 ± 411 / 85,729 | 2,060 ± 199 / 82,569 |
| mongo4s · rapid | 5,557 ± 223 / 37,231 | 6,178 ± 216 / 37,147 | 2,936 ± 182 / 33,476 |
| mongo4s · kyo | 4,666 ± 262 / 38,810 | 5,107 ± 366 / 38,741 | 2,753 ± 185 / 34,967 |
| mongo4cats · cats | 4,639 ± 337 / 41,687 | 5,180 ± 180 / 41,651 | 2,739 ± 121 / 33,927 |
| mongo4cats · cats zio-json | 4,471 ± 222 / 39,009 | 4,799 ± 213 / 38,964 | 2,498 ± 102 / 33,975 |
| mongo4cats · zio | 4,758 ± 186 / 41,315 | 5,191 ± 268 / 41,258 | 2,801 ± 101 / 33,493 |

### Reading 100 people

Both methods materialize all 100 active people, including the stream consumer. The unit is one complete read.

| Stack | FindAll | FindStream |
| --- | ---: | ---: |
| mongo4s · cats | 3,099 ± 147 / 355,955 | 2,645 ± 236 / 374,907 |
| mongo4s · cats direct | 3,337 ± 138 / 157,965 | 2,946 ± 242 / 178,784 |
| mongo4s · zio | 2,434 ± 265 / 416,588 | 2,447 ± 254 / 414,399 |
| mongo4s · rapid | 3,450 ± 82.41 / 377,089 | 3,328 ± 96.20 / 377,667 |
| mongo4s · kyo | 3,191 ± 194 / 357,657 | 2,826 ± 231 / 390,036 |
| mongo4cats · cats | 2,411 ± 122 / 944,600 | 1,715 ± 140 / 1,261,782 |
| mongo4cats · cats zio-json | 2,495 ± 109 / 680,880 | 1,833 ± 129 / 1,000,948 |
| mongo4cats · zio | 2,500 ± 98.05 / 943,382 | 1,746 ± 165 / 997,620 |

### Writes

`InsertMany` inserts ten new people per call. `UpdateOne` rotates through 200 IDs and sets the same score
on each visit, so most updates match an unchanged document. `DeleteOne` includes an insert before the delete.

| Stack | InsertOne | InsertMany |
| --- | ---: | ---: |
| mongo4s · cats | 6,097 ± 307 / 28,239 | 4,291 ± 149 / 73,318 |
| mongo4s · cats direct | 5,731 ± 349 / 25,408 | 4,161 ± 321 / 43,309 |
| mongo4s · zio | 3,721 ± 495 / 76,606 | 2,977 ± 365 / 121,896 |
| mongo4s · rapid | 6,937 ± 270 / 27,867 | 4,648 ± 68.46 / 72,666 |
| mongo4s · kyo | 5,786 ± 355 / 29,515 | 4,155 ± 216 / 73,826 |
| mongo4cats · cats | 5,668 ± 269 / 29,320 | 4,001 ± 120 / 86,022 |
| mongo4cats · cats zio-json | 5,540 ± 284 / 28,619 | 3,937 ± 103 / 79,188 |
| mongo4cats · zio | 5,694 ± 338 / 28,876 | 4,372 ± 90.21 / 86,099 |

| Stack | UpdateOne | DeleteOne |
| --- | ---: | ---: |
| mongo4s · cats | 4,156 ± 269 / 25,934 | 2,320 ± 140 / 52,916 |
| mongo4s · cats direct | 3,900 ± 250 / 26,024 | 2,404 ± 140 / 49,947 |
| mongo4s · zio | 2,808 ± 386 / 74,679 | 1,629 ± 221 / 149,489 |
| mongo4s · rapid | 4,825 ± 197 / 25,645 | 2,887 ± 124 / 51,928 |
| mongo4s · kyo | 4,005 ± 223 / 27,304 | 2,444 ± 162 / 55,093 |
| mongo4cats · cats | 3,848 ± 206 / 26,320 | 2,455 ± 124 / 53,433 |
| mongo4cats · cats zio-json | 3,956 ± 210 / 26,468 | 2,299 ± 114 / 52,835 |
| mongo4cats · zio | 4,227 ± 177 / 25,970 | 2,538 ± 132 / 52,712 |

## Reproducing the run

Use a Linux checkout, a Linux JDK 25, sbt, Docker Engine, Python 3 and curl. In WSL, keep the checkout and
Docker data in the distribution's Linux filesystem. The [runner](benchmarks/run-linux.sh) starts a disposable
MongoDB instance, checks the network namespace and stops the two containers on exit. The runtime harness
drops its benchmark database during setup. Keep it isolated from existing databases.

```bash
SMOKE=1 bash benchmarks/run-linux.sh
COMPARE_700=1 bash benchmarks/run-linux.sh
```

The defaults use CPUs 0–15 for the JVM and 16–23 for MongoDB. On a smaller machine, supply two disjoint
sets and adjust the JVM processor count in the runner to match the worker. For example, to try a subset on
eight CPUs with the smoke settings, run `JVM_CPUS=0-5 DB_CPUS=6-7 SMOKE=1 bash benchmarks/run-linux.sh`.
The smoke run only checks the setup. The full comparison took 73 minutes on this machine.
To run selected suites, set `SUITES="Render Aggregate"`.
Each run writes JSON, logs, jar checksums and environment details under a new `target/jmh-*` directory
or a fresh path supplied as `RESULTS_DIR`.

| Setting | Value |
| --- | --- |
| Host | Intel Core i7-13700KF, 64 GiB RAM, WSL 2 with 24 logical CPUs and about 31 GiB RAM |
| Linux | Ubuntu 24.04.4, kernel `6.6.87.2-microsoft-standard-WSL2`, Docker Engine 29.10.2 in Ubuntu |
| MongoDB | 8.2.12 standalone, 2 GiB WiredTiger cache, image pinned by digest in the runner |
| Build | Scala 3.9.0, sbt 2.1.2, Temurin 25.0.5.1+2, JMH 1.37 |
| JVM | G1, fixed 1 GiB heap, `ActiveProcessorCount=16` |
| Sampling | 1 worker thread, 3 forks, 3 × 1 s warmup and 5 × 1 s measurement per fork |
| Profiling | JMH GC profiler for all throughput rows, sample time without the profiler for ping |
| Driver | MongoDB Reactive Streams 5.17.0 for both libraries |
| Codecs | medeia 1.0.10, calypso 0.7.0, zio-bson 1.0.12, zio-schema 1.9.2, circe 0.14.17, zio-json 1.1.0 |
| Runtimes | cats-effect 3.7.1, fs2 3.16.0, zio 2.1.27, rapid 2.10.0, kyo 1.0.0-RC7 |

The CPU sets separate virtual CPUs. WSL gives no guarantee about the underlying performance and efficiency
cores. With `COMPARE_700=1` the runner places the checksum-verified 7.0.0 core jar first on the classpath
for Render and ErrorTranslation, then repeats each suite with the current core. The harness and the other
dependencies stay fixed. This comparison covers those core paths only. Suites run sequentially, so changes
in host load and clock speed can affect the scores.
