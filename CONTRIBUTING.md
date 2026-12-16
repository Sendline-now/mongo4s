# Contributing to mongo4s

Thanks for taking the time to contribute! This document covers what you need to build the project,
run its tests, and where to make changes for common kinds of contributions.

## Documentation

The documentation has three layers:

| Where | What goes there |
| --- | --- |
| [README.md](README.md) | the landing page: what the library is, the quick start, a short tour, the module table and links. Keep it short |
| [docs/](docs/README.md) | one guide per topic, with an index in `docs/README.md`. Every behaviour, limit, default and refusal a user can meet is documented here |
| [DESIGN.md](DESIGN.md), [COMPATIBILITY.md](COMPATIBILITY.md), [BENCHMARKS.md](BENCHMARKS.md), [ROADMAP.md](ROADMAP.md), [CHANGELOG.md](CHANGELOG.md) | the reasons behind the API, the migration guides, the measurements, the gaps and the history |

A new feature gets its reference text in the guide for its topic. It is mentioned in the README only if a first-time
reader needs it. Each guide leads with what the reader wants to do and a working example, then lists the details, and
links back to the README at the top.

The README and the guides are checked two ways. `ReadmeSnippets.scala` under `examples/` re-types most of their Scala
blocks so they compile, under a marker that names the document and the section. `ReadmeReferencesSpec` reads
`README.md` and every `docs/*.md` and asserts that every `Object.member` they name is defined in the source that owns
it.

The second exists because the first is a copy: a snippet re-typed in `examples/` can be corrected there while the
document keeps the old spelling, which is how a `geo2dsphere` that no code has ever had survived in the README next to
a `geo2DSphere` that compiles. The reference check reads the documents, so a rename in the code fails it.

It is a guard, not a compiler — it verifies names, not that a block would type-check. Adding a new AST object to the
documentation means adding it to that spec's map; a mapped source that goes missing fails the check rather than
silently skipping it.

The `consumer` job in CI takes the second `scala` block under the heading `## Quick start` in `README.md` and compiles
it against the published artifacts. Keep that block a complete application with `object Main extends IOApp`, and keep
the sbt dependency as the first block there.

## Building

**JDK 25 (LTS) is required**, and the build checks it before doing anything: on an older JDK it stops with a
message naming the version it found rather than letting four modules compile and `mongo4s-kyo` fail with
`UnsupportedClassVersionError: class file version 69.0`. `Scala 3.9` itself would run on JDK 17, but kyo ships
Java 25 class files and its `Frame` macro loads them inside the compiler, so the whole build follows the module with
the highest floor rather than publishing artifacts built against different JDKs. What the build publishes targets
Java 17 regardless; only an application on `mongo4s-kyo` needs JDK 25 at runtime, for kyo's sake.
`cs java --jvm 25` or `brew install openjdk@25` gets you one; CI uses the same.

Publishing credentials live in `~/.sbt/sonatype_credentials`, outside the repository: one file for every project
that publishes, out of reach of `git clean -xfd`, and with no ignore rule that has to be right. A checkout without
it builds and tests exactly the same — the build only adds the credentials when the file is there.

The project is built with [sbt](https://www.scala-sbt.org/). Every module targets the same Scala
version, `3.9 LTS` — set once as `Versions.scala3` in `project/Dependencies.scala`. Until `3.0.0` the
build was split across two Scala versions, because `kyo`, `rapid` and `bson-calypso` needed a compiler
newer than the then-current LTS; `3.9` being an LTS is what removed that split.

`it` is the exception, on purpose: it compiles on `Versions.scala3Next` (`3.10`) against the library compiled by
`3.9`. Inline code and macros expand in their caller, so what a user on a newer compiler sees is only visible from a
module built by that compiler — the `ArrowAssoc` deprecation `5.0.1` fixed passed every check on `3.9`, and on a
`3.10` build of the library's own sources too. Keep `scala3Next` on the newest Scala 3 release.

```bash
sbt compile                 # compile everything
sbt "testOnly *"            # run the unit tests of every aggregated module
sbt "it/testOnly *"         # run the integration tests — needs Docker
sbt "scalafmtCheckAll; scalafmtSbtCheck; it/scalafmtCheck; it/Test/scalafmtCheck"  # verify formatting, as CI does
```

sbt 2 takes several tasks as one quoted string separated by `;` — `sbt scalafmtCheckAll test` is parsed as one
command and rejected. It also caches test runs and replays a cached run's log, so a repeated `test` with unchanged
inputs runs nothing; `testOnly *` is what CI uses, and varying the filter (`testOnly mongo4s.*`) forces a real run.
`scalafmtCheckAll` does not cover `it/` — it is not aggregated — nor the `.sbt` files, which is why the format check
above names them.

The library supports JDK 17, and its tests run there too, all but those of `kyo`. Point `MONGO4S_TEST_JAVA_HOME` at a
JDK 17 or 21 and run `sbt "testOnly *"`: the build still runs on JDK 25, and the tests run on the other. CI does both.

The integration tests take the server image from `MONGO4S_TEST_MONGO`, `mongo:8.2` unless you set it. CI runs them on
the oldest and the newest server the README names as well. A test of something older servers do not have says
so with `MongoImage.needs`, and one of something a newer server does differently with `MongoImage.precedes`; it is
cancelled there.

`consumer` is a separate build, outside this one: a small application that depends on the published artifacts the way
a user does. It catches what the modules cannot see about themselves, such as a dependency missing from a POM or a
warning that a macro leaves in the caller's code. CI publishes to a folder and runs it on JDK 17 with Scala 3.9 and 3.10,
together with the Quick start taken from `README.md`. The version there is one that exists nowhere else: sbt asks Maven
Central first, so under the number of a release it would test that release instead of your change.

```bash
sbt 'set every version := "0.0.0-consumer"; set every publishTo := Some(MavenCache("consumer", file("target/consumer-repository"))); publish'
cd consumer && MONGO4S_VERSION=0.0.0-consumer MONGO4S_REPOSITORY=../target/consumer-repository sbt run
```

`sbt checkVulnerabilities` asks [osv.dev](https://osv.dev) about every dependency the published modules bring in, and
fails if one has a known vulnerability. CI does it once a week. It does not look at the build's own plugins: `sbt-pgp`
brings older versions of OkHttp and Bouncy Castle that have advisories. Neither reaches a user, and a release is signed
by the `gpg` program, so the build does not use them.

To run a single module's tests:

```bash
sbt core/test
sbt "repositoriesTests/testOnly mongo4s.repositories.CodecRepositorySpec"
```

## Project layout

| Path | What lives there |
| --- | --- |
| `bson/core` | `BsonEncoder`/`BsonDecoder`/`BsonDocumentCodec` — the scalar + document codec seam every bridge targets |
| `bson/medeia`, `bson/zio`, `bson/calypso` | bridges from a third-party codec library into `mongo4s.bson.BsonDocumentCodec` |
| `bson/direct` | `WireCodec` — mongo4s's own AST-free codec, no third-party dependency |
| `core` | `MongoClient`/`MongoDatabase`/`MongoCollection`, `Field`/`Filter`/`Update`/`PrimaryKey`/`WithId` — runtime- and codec-agnostic |
| `runtime/cats`, `runtime/zio`, `runtime/kyo`, `runtime/rapid` | `given Effect[F]` + `given RsBridge[F, S]` per runtime |
| `repositories` | `BaseMongoRepository`, `Repository`, `Page`, `Counters`, `Leases`, `WatchPositions` |
| `testkit` | `FakeMongoCollection`, `FakeRepository` and the other in-memory doubles, published so consumers can unit-test against them too |
| `repositories-tests` | cross-cutting tests that need more than one runtime or codec bridge in scope at once |
| `it` | tests against a real MongoDB via [Testcontainers](https://testcontainers.com/) — needs Docker |
| `examples` | runnable end-to-end examples, one per runtime/codec combination, and `ReadmeSnippets.scala` |
| `docs` | the topic guides the README links to |
| `consumer` | a build of its own that uses the published artifacts |
| `benchmarks` | JMH benchmarks comparing runtimes, codecs, and mongo4s against `mongo4cats` |

## Adding a new BSON codec bridge

A bridge only needs to produce `mongo4s.bson.BsonEncoder[A]` / `BsonDecoder[A]` for scalars, and
`BsonDocumentCodec[A]` for whole documents, from whatever typeclasses the target library already
exposes — see `bson/medeia`, `bson/zio`, or `bson/calypso` for the pattern. Each bridge module also
gets a `domain.scala` exposing `type`/`val` aliases for the target library's own types (e.g.
`mongo4s.bson.calypso.CalypsoEncoder`), so users importing `mongo4s.bson.<bridge>.*` never need to
write `import some.library.Encoder as ...` themselves.

## Adding a new runtime backend

A runtime backend needs a `given Effect[F]` (`pure`/`delay`/`map`/`flatMap`/`raiseError`/
`handleErrorWith`/`guaranteeCase`/`race` — those eight are the abstract members; everything else has a
default and may be overridden) and a `given RsBridge[F, S]` (`one`/`option`/`list`/`unit`/`stream`,
bridging a `org.reactivestreams.Publisher[A]` into `F[A]`/`S[A]`, and `foldChunks`, which reads a stream
in chunks) — see `runtime/cats` for the reference implementation.
[Runtimes](docs/runtimes.md#a-runtime-of-your-own) says what `race` and `foldChunks` have to guarantee.

**Override `bracketCase` if the runtime has a real bracket primitive.** Its default is
`flatMap(acquire)(a => guaranteeCase(use(a))(…))`, which registers the finalizer only *after*
acquisition has already returned — a fiber cancelled in that window drops the resource. `cats` and
`zio` override it with primitives that acquire uninterruptibly, and `kyo` installs its guard first and
acquires in an uninterruptible fiber. `rapid` keeps the default, because its own `guarantee` is built the
same `acquire.map(register)` way, so overriding would buy nothing. Check what the runtime actually offers
before assuming the default is safe there. If the runtime can't derive a `Tag`-like witness for a fully generic
type parameter (as with kyo), gate `stream` behind `mongo4s.Streamable[S, A]` rather than throwing — see
`runtime/kyo/KyoBridgeInstance.scala` for how that constraint is satisfied and threaded through.

## Tests

- Unit tests for `core` and the repository layer run against `FakeMongoCollection`, an in-memory
  implementation interpreting the same `Filter`/`Update` AST the real driver does - no MongoDB
  required. The repository specs live in `repositories-tests` rather than `repositories`, because
  `testkit` depends on `repositories` and a test dependency the other way would be a cycle.
- `it/` and the `*DirectRepositoryItSpec`/`RepositoryItSpec` families run against a real MongoDB
  started via Testcontainers - you need Docker running locally to execute these
  (`sbt "it/testOnly *"`). The Atlas Search specs pull `mongodb/mongodb-atlas-local` (about 700 MB) the first
  time. Testcontainers finds Docker by itself, on Windows through Docker Desktop's named pipe; set `DOCKER_HOST` if
  yours listens elsewhere.
- New runtime backends or codec bridges should be exercised through the shared spec traits
  (`RepositoryBackendSpec` in `repositories-tests`, `DirectRepositoryItSpec` in `it`) rather than
  one-off tests, so they get the same coverage as every existing backend for free.

## Code style

Formatting is enforced by [scalafmt](https://scalameta.org/scalafmt/) (`.scalafmt.conf`) and checked
in CI. Run `sbt scalafmtAll` before opening a PR.

The code carries no comments and no scaladoc. Make it type-safe and obvious instead; where the logic is subtle
enough that it needs explaining, the explanation belongs in the docs — the [guides](docs/README.md),
[DESIGN.md](DESIGN.md) or [COMPATIBILITY.md](COMPATIBILITY.md) — not in a comment nobody reading the docs will
find. `examples/` is the exception: its section markers are what tie the code to the README and the guides.

The build turns on more warnings than the compiler does by default, because "the compiler is the test" only holds
if it is asked. Beyond `-Wunused:all` and `-Wvalue-discard`: `-WunstableInlineAccessors` (the one that guards the
binary-compatibility promise — see [DESIGN.md](DESIGN.md)), `-Wshadow:all`, `-Winfer-union`,
`-Wimplausible-patterns` and `-Wrecurse-with-default`. Any warning fails the build (`-Werror`), except under the
`-source:future` check, whose point is to see what a future compiler will say. One message is silenced: kyo's
`Frame` macro expands to `@nowarn` annotations that suppress nothing, which is kyo's to fix, not ours.

## Releasing

Three steps are easy to forget because nothing fails when they are missed:

- **Move the MiMa baseline.** `binaryCompatibleWith` in `build.sbt` names the releases the artifacts are checked
  against. It is `Set.empty` while a major version is being prepared, because there is nothing compatible to compare
  to; the moment that version is on Maven Central it must become `Set("<that version>")`, or the compatibility
  promise is asserted and never checked.
- **Record any deliberate break.** A break inside a major version needs a MiMa exclusion in `build.sbt` and an entry in
  [COMPATIBILITY.md](COMPATIBILITY.md). A major release needs no filters, but its migration guide still belongs
  there.
- **Add the release to [CHANGELOG.md](CHANGELOG.md)**, in Added / Changed / Fixed order. The GitHub release notes
  can be the same content in prose; the changelog is the version that stays with the source.

The site at [oss.sendline.now/mongo4s](https://oss.sendline.now/mongo4s/) is built in its own repository from this
README and the documents it links, so a change to the docs here is what the site picks up. The README links the guides
under `docs/`. When a guide is added, renamed or removed, check the site build as well.

`6.0.0` goes to Central twice, as two deployments. The first is the release itself under `now.sendline`
(`publishSigned`). The second is a relocation under `org.mongo4s` (`publishRelocation`): it sets `relocated` for every
module, publishes a `pom` naming `now.sendline` and no jars, and then unsets it. Both stage into `target/sona-staging`,
which keeps whatever earlier releases left there, so empty it before each deployment. No later release publishes
under `org.mongo4s`.

## Opening a pull request

- Keep PRs focused - one runtime backend, one codec bridge, or one bug fix per PR is easier to review
  than a mix.
- Add or extend tests for anything behavioral you change.
- The format check and `sbt "testOnly *"` should pass locally before you push (integration tests need Docker and
  aren't required for most changes, but CI will run them too).
