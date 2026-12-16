# Atlas Search

[← back to the README](../README.md) · [all guides](README.md)

Full-text and vector search run on Atlas Search indexes, which live beside the collection and not in it.

## Search indexes

A collection creates, lists, redefines and drops them:

```scala
collection.createSearchIndexes(
  List(
    SearchIndex.dynamic[Movie](),                                                       // named "default", every field mapped
    SearchIndex.vector("plots", embeddingField, 1536, VectorSimilarity.Cosine).filteringOn(yearField),
  )
)
collection.listSearchIndexes // F[List[BsonDocument]], each with its status and whether it is queryable
collection.dropSearchIndex("plots")
```

* `createSearchIndex` creates one index, and `updateSearchIndex` redefines an existing one.
* An index builds in the background. A search against it finds nothing until `listSearchIndexes` reports it
  `queryable`.
* `SearchIndex.of(name, definition)` takes a mapping you write yourself.
* The vector index compiles only on a numeric array field.
* These methods take no session, because the driver has no session overload for them.

## `$search`

`$search` takes a `SearchOperator`. The common ones are typed: the text ones on text fields, and
`between`/`atLeast`/`below` on fields the server orders. `compound` combines them, and `SearchOperator.raw` carries
the rest:

```scala
val matrix = SearchOperator.compound[Movie](
  must = List(SearchOperator.text(plotField, "hacker").orIn(titleField).fuzzy(1)),
  filter = List(SearchOperator.atLeast(yearField, 1999)),
)

collection.aggregate[Movie](
  Seq(
    Stage.search(matrix, SearchOptions.default.withCount(SearchCount.total)),
    Stage.project(Projection.empty[Movie].include(titleField).compute("score" := Expr.searchScore)),
  )
)
```

* `SearchOptions.default.withIndex("movies")` names the search index when it is not `default`.
* `SearchOperator` also has `phrase`, `autocomplete`, `wildcard`, `regex`, `equalTo`, `below` and `exists`.
* `$searchMeta` takes the same operator and answers with counts instead of documents.

## `$vectorSearch`

`$vectorSearch` finds the nearest documents to a vector, among `numCandidates` approximate ones or exactly with
`exactVectorSearch`. A `Filter` can narrow it, on the fields the index declared with `filteringOn`:

```scala
Stage.vectorSearch("plots", embeddingField, queryVector, limit = 10, numCandidates = 200, filter = Some(yearField.gte(2000)))
```

## Running it locally, and in tests

All of this runs against a local `mongodb/mongodb-atlas-local` container as well as against Atlas. Testcontainers
ships `MongoDBAtlasLocalContainer` for it, which is how this library's own tests exercise it.

The [fake](testing.md) has no search index, so it refuses both the index calls and the stages by name.

What the typed API does not cover yet is listed in the [roadmap](../ROADMAP.md).
