# Benchmarks

[← back to the README](README.md)

Ten [JMH suites](benchmarks/src/main/scala/mongo4s/benchmarks) measured on 2026-12-14 on the way from 7.0.0 to 7.1.0.
The [query tests](#building-a-query) compare the published 7.0.0 core with the 7.1.0 one, named "current" below.
The ping and [runtime](#runtime-overhead) numbers come from a second run the same day, on the finished 7.1.0. The
[wire codec](#bson-bytes) and [runtime](#runtime-overhead) tables include mongo4cats 0.8.0.

**Reading the tables.** Each cell gives **ops/s ± JMH error / bytes allocated per operation**. For example,
`2,000 ± 100 / 512` means 2,000 operations per second and 512 bytes allocated per operation in the JVM. The error
is the half-width of JMH's 99.9% confidence interval for the throughput score. Small differences within the noise
need another run. Server memory, network traffic and disk writes are outside the JVM allocation figures.

## Talking to a server

[PingBenchmark](benchmarks/src/main/scala/mongo4s/benchmarks/PingBenchmark.scala) reuses a connected cats-effect
client and samples the elapsed time of `pingOrRaise`. **p50 131 µs, p95 169 µs, p99 226 µs**.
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

7.1.0 changed how `zio` waits for a single result. 7.0.0 ran a `ZStream` for each one, and the same suite measured it
at 3,155 ops/s and 85,983 bytes for `FindOneById`, 3,721 and 76,606 for `InsertOne`, and 2,434 and 416,588 for
`FindAll`. `FindStream` still goes through a `ZStream`.

### Reads

Each read collection has 200 people. `FindOneById` rotates through an ordinary unindexed `id` field.
`FindOneByFilter` selects the first match for age 25. `Count` counts active people.

| Stack | FindOneById | FindOneByFilter | Count |
| --- | ---: | ---: | ---: |
| mongo4s · cats | 4,328 ± 438 / 37,773 | 4,745 ± 361 / 37,554 | 2,528 ± 176 / 33,886 |
| mongo4s · cats direct | 4,492 ± 259 / 35,665 | 4,856 ± 332 / 35,485 | 2,548 ± 178 / 33,826 |
| mongo4s · zio | 5,165 ± 347 / 38,056 | 5,632 ± 218 / 37,764 | 2,779 ± 126 / 34,156 |
| mongo4s · rapid | 5,308 ± 394 / 37,395 | 6,029 ± 238 / 37,088 | 2,945 ± 72.08 / 33,430 |
| mongo4s · kyo | 4,467 ± 303 / 39,584 | 4,199 ± 405 / 39,435 | 2,588 ± 188 / 35,866 |
| mongo4cats · cats | 4,501 ± 274 / 41,696 | 4,946 ± 327 / 41,669 | 2,547 ± 124 / 33,925 |
| mongo4cats · cats zio-json | 4,402 ± 310 / 38,996 | 4,885 ± 233 / 38,981 | 2,425 ± 165 / 33,992 |
| mongo4cats · zio | 4,615 ± 373 / 41,357 | 5,147 ± 414 / 41,182 | 2,687 ± 197 / 33,598 |

### Reading 100 people

Both methods materialize all 100 active people, including the stream consumer. The unit is one complete read.

| Stack | FindAll | FindStream |
| --- | ---: | ---: |
| mongo4s · cats | 2,958 ± 157 / 356,540 | 2,683 ± 229 / 371,801 |
| mongo4s · cats direct | 3,254 ± 127 / 157,890 | 2,853 ± 261 / 175,667 |
| mongo4s · zio | 3,287 ± 159 / 356,460 | 2,355 ± 232 / 416,737 |
| mongo4s · rapid | 3,402 ± 81.48 / 377,566 | 3,356 ± 83.60 / 374,967 |
| mongo4s · kyo | 3,031 ± 167 / 358,297 | 2,710 ± 334 / 392,026 |
| mongo4cats · cats | 2,318 ± 133 / 946,346 | 1,681 ± 163 / 1,259,678 |
| mongo4cats · cats zio-json | 2,361 ± 179 / 685,463 | 1,831 ± 134 / 1,000,977 |
| mongo4cats · zio | 2,443 ± 108 / 950,534 | 1,761 ± 153 / 1,001,665 |

### Writes

`InsertMany` inserts ten new people per call. `UpdateOne` rotates through 200 IDs and sets the same score
on each visit, so most updates match an unchanged document. `DeleteOne` includes an insert before the delete.

| Stack | InsertOne | InsertMany |
| --- | ---: | ---: |
| mongo4s · cats | 5,602 ± 339 / 28,104 | 4,159 ± 114 / 72,060 |
| mongo4s · cats direct | 5,297 ± 309 / 25,460 | 3,801 ± 295 / 42,815 |
| mongo4s · zio | 6,008 ± 440 / 28,442 | 4,494 ± 110 / 72,075 |
| mongo4s · rapid | 6,826 ± 483 / 27,867 | 4,436 ± 289 / 71,644 |
| mongo4s · kyo | 5,286 ± 353 / 30,175 | 3,837 ± 241 / 73,984 |
| mongo4cats · cats | 5,544 ± 301 / 29,155 | 4,005 ± 145 / 86,048 |
| mongo4cats · cats zio-json | 5,497 ± 407 / 28,569 | 3,983 ± 254 / 78,934 |
| mongo4cats · zio | 5,973 ± 387 / 28,805 | 4,329 ± 104 / 86,450 |

| Stack | UpdateOne | DeleteOne |
| --- | ---: | ---: |
| mongo4s · cats | 3,922 ± 204 / 26,093 | 2,086 ± 183 / 52,833 |
| mongo4s · cats direct | 3,899 ± 210 / 26,034 | 2,323 ± 145 / 49,677 |
| mongo4s · zio | 4,130 ± 274 / 26,213 | 2,635 ± 141 / 53,335 |
| mongo4s · rapid | 4,536 ± 284 / 25,625 | 2,860 ± 161 / 51,813 |
| mongo4s · kyo | 3,583 ± 308 / 28,227 | 2,237 ± 178 / 56,387 |
| mongo4cats · cats | 3,820 ± 254 / 26,434 | 2,310 ± 196 / 53,444 |
| mongo4cats · cats zio-json | 3,977 ± 192 / 26,338 | 2,240 ± 133 / 52,860 |
| mongo4cats · zio | 3,937 ± 272 / 26,033 | 2,477 ± 192 / 52,560 |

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
