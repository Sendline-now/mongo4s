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
client and samples the elapsed time of `pingOrRaise`. **p50 120 µs, p95 155 µs, p99 188 µs**.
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
| mongo4s · cats | 4,567 ± 276 / 37,763 | 5,005 ± 253 / 37,629 | 2,664 ± 132 / 33,831 |
| mongo4s · cats direct | 4,503 ± 340 / 34,985 | 4,909 ± 367 / 35,526 | 2,557 ± 170 / 33,289 |
| mongo4s · zio | 4,950 ± 268 / 37,108 | 5,350 ± 285 / 37,355 | 2,863 ± 128 / 33,547 |
| mongo4s · rapid | 5,403 ± 295 / 37,370 | 5,902 ± 360 / 37,079 | 2,855 ± 101 / 33,453 |
| mongo4s · kyo | 4,532 ± 277 / 38,829 | 4,812 ± 375 / 38,630 | 2,548 ± 107 / 34,985 |
| mongo4cats · cats | 4,159 ± 310 / 41,670 | 4,927 ± 239 / 41,710 | 2,680 ± 124 / 33,946 |
| mongo4cats · cats zio-json | 4,487 ± 232 / 39,043 | 4,995 ± 337 / 38,969 | 2,597 ± 142 / 33,911 |
| mongo4cats · zio | 4,853 ± 254 / 41,248 | 5,347 ± 233 / 41,248 | 2,773 ± 83.11 / 33,582 |

### Reading 100 people

Both methods materialize all 100 active people, including the stream consumer. The unit is one complete read.

| Stack | FindAll | FindStream |
| --- | ---: | ---: |
| mongo4s · cats | 3,133 ± 141 / 355,688 | 2,688 ± 248 / 375,230 |
| mongo4s · cats direct | 3,379 ± 126 / 157,853 | 2,971 ± 240 / 178,636 |
| mongo4s · zio | 3,319 ± 86.31 / 356,049 | 2,309 ± 229 / 417,620 |
| mongo4s · rapid | 3,389 ± 86.40 / 376,618 | 3,287 ± 91.38 / 375,825 |
| mongo4s · kyo | 3,048 ± 183 / 356,264 | 2,830 ± 241 / 390,954 |
| mongo4cats · cats | 2,292 ± 124 / 948,644 | 1,676 ± 148 / 1,263,959 |
| mongo4cats · cats zio-json | 2,525 ± 122 / 688,067 | 1,815 ± 124 / 1,001,091 |
| mongo4cats · zio | 2,462 ± 125 / 943,323 | 1,785 ± 108 / 996,774 |

### Writes

`InsertMany` inserts ten new people per call. `UpdateOne` rotates through 200 IDs and sets the same score
on each visit, so most updates match an unchanged document. `DeleteOne` includes an insert before the delete.

| Stack | InsertOne | InsertMany |
| --- | ---: | ---: |
| mongo4s · cats | 5,555 ± 239 / 28,266 | 4,245 ± 148 / 72,650 |
| mongo4s · cats direct | 5,781 ± 363 / 24,770 | 4,157 ± 355 / 42,426 |
| mongo4s · zio | 5,984 ± 367 / 27,951 | 4,452 ± 209 / 71,575 |
| mongo4s · rapid | 7,188 ± 484 / 27,878 | 4,896 ± 69.74 / 71,981 |
| mongo4s · kyo | 5,688 ± 323 / 29,315 | 3,959 ± 261 / 73,075 |
| mongo4cats · cats | 5,502 ± 319 / 29,207 | 4,050 ± 149 / 85,510 |
| mongo4cats · cats zio-json | 5,556 ± 298 / 28,566 | 3,853 ± 204 / 79,241 |
| mongo4cats · zio | 5,981 ± 252 / 28,835 | 4,375 ± 122 / 86,018 |

| Stack | UpdateOne | DeleteOne |
| --- | ---: | ---: |
| mongo4s · cats | 3,778 ± 220 / 26,159 | 2,340 ± 171 / 52,800 |
| mongo4s · cats direct | 3,929 ± 230 / 26,105 | 2,331 ± 197 / 49,840 |
| mongo4s · zio | 4,270 ± 234 / 25,735 | 2,500 ± 178 / 52,078 |
| mongo4s · rapid | 4,688 ± 184 / 25,607 | 2,843 ± 139 / 51,662 |
| mongo4s · kyo | 3,818 ± 283 / 27,348 | 2,264 ± 169 / 55,122 |
| mongo4cats · cats | 3,992 ± 186 / 26,410 | 2,299 ± 161 / 53,573 |
| mongo4cats · cats zio-json | 3,976 ± 206 / 26,371 | 2,349 ± 135 / 52,587 |
| mongo4cats · zio | 4,108 ± 256 / 26,052 | 2,542 ± 148 / 52,555 |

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
