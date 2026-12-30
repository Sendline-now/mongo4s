package mongo4s

import java.nio.file.{Files, Path}

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

object ReadmeReferencesSpec:

  /** The library objects whose members the README and the guides name, and the source that defines them. */
  val known: Map[String, String] = Map(
    "Accumulator"              -> "core/src/main/scala/mongo4s/operations/Accumulator.scala",
    "BulkWriteOptions"         -> "core/src/main/scala/mongo4s/operations/BulkWriteOptions.scala",
    "BucketGranularity"        -> "core/src/main/scala/mongo4s/operations/BucketGranularity.scala",
    "CountOptions"             -> "core/src/main/scala/mongo4s/operations/CountOptions.scala",
    "CreateCollectionOptions"  -> "core/src/main/scala/mongo4s/operations/CreateCollectionOptions.scala",
    "DeleteOptions"            -> "core/src/main/scala/mongo4s/operations/DeleteOptions.scala",
    "DensifyBounds"            -> "core/src/main/scala/mongo4s/operations/DensifyRange.scala",
    "DensifyRange"             -> "core/src/main/scala/mongo4s/operations/DensifyRange.scala",
    "Effect"                   -> "core/src/main/scala/mongo4s/runtime.scala",
    "EstimatedCountOptions"    -> "core/src/main/scala/mongo4s/operations/EstimatedCountOptions.scala",
    "ExplainSummary"           -> "core/src/main/scala/mongo4s/results/ExplainSummary.scala",
    "Field"                    -> "core/src/main/scala/mongo4s/Field.scala",
    "Expr"                     -> "core/src/main/scala/mongo4s/operations/Expr.scala",
    "FieldNaming"              -> "bson/core/src/main/scala/mongo4s/bson/FieldNaming.scala",
    "Filter"                   -> "core/src/main/scala/mongo4s/operations/Filter.scala",
    "FindOneAndDeleteOptions"  -> "core/src/main/scala/mongo4s/operations/FindOneAndDeleteOptions.scala",
    "FindOneAndReplaceOptions" -> "core/src/main/scala/mongo4s/operations/FindOneAndReplaceOptions.scala",
    "FillOutput"               -> "core/src/main/scala/mongo4s/operations/FillOutput.scala",
    "FindOneAndUpdateOptions"  -> "core/src/main/scala/mongo4s/operations/FindOneAndUpdateOptions.scala",
    "GeoNearOptions"           -> "core/src/main/scala/mongo4s/operations/GeoNearOptions.scala",
    "Index"                    -> "core/src/main/scala/mongo4s/operations/Index.scala",
    "InsertManyOptions"        -> "core/src/main/scala/mongo4s/operations/InsertManyOptions.scala",
    "InsertOneOptions"         -> "core/src/main/scala/mongo4s/operations/InsertOneOptions.scala",
    "MergeOptions"             -> "core/src/main/scala/mongo4s/operations/MergeOptions.scala",
    "MongoClient"              -> "core/src/main/scala/mongo4s/MongoClient.scala",
    "MongoCounters"            -> "repositories/src/main/scala/mongo4s/repositories/Counters.scala",
    "OutOptions"               -> "core/src/main/scala/mongo4s/operations/OutOptions.scala",
    "PrimaryKey"               -> "core/src/main/scala/mongo4s/PrimaryKey.scala",
    "Projection"               -> "core/src/main/scala/mongo4s/operations/Projection.scala",
    "PushOptions"              -> "core/src/main/scala/mongo4s/operations/PushOptions.scala",
    "ReplaceOptions"           -> "core/src/main/scala/mongo4s/operations/ReplaceOptions.scala",
    "RsBridgeConfig"           -> "core/src/main/scala/mongo4s/RsBridgeConfig.scala",
    "SearchCount"              -> "core/src/main/scala/mongo4s/operations/SearchOptions.scala",
    "SearchIndex"              -> "core/src/main/scala/mongo4s/operations/SearchIndex.scala",
    "SearchOperator"           -> "core/src/main/scala/mongo4s/operations/SearchOperator.scala",
    "SearchOptions"            -> "core/src/main/scala/mongo4s/operations/SearchOptions.scala",
    "Sort"                     -> "core/src/main/scala/mongo4s/operations/Sort.scala",
    "Stage"                    -> "core/src/main/scala/mongo4s/operations/Stage.scala",
    "TransactionOptions"       -> "core/src/main/scala/mongo4s/operations/TransactionOptions.scala",
    "Update"                   -> "core/src/main/scala/mongo4s/operations/Update.scala",
    "UpdateOptions"            -> "core/src/main/scala/mongo4s/operations/UpdateOptions.scala",
    "VectorSimilarity"         -> "core/src/main/scala/mongo4s/operations/SearchIndex.scala",
    "WatchOptions"             -> "core/src/main/scala/mongo4s/changestream/WatchOptions.scala",
    "BaseMongoRepository"      -> "repositories/src/main/scala/mongo4s/repositories/BaseMongoRepository.scala",
    "DocumentCodecBridge"      -> "bson/direct/src/main/scala/mongo4s/bson/direct/DocumentCodecBridge.scala",
    "FakeMongoCollection"      -> "testkit/src/main/scala/mongo4s/testkit/FakeMongoCollection.scala",
    "FakeRepository"           -> "testkit/src/main/scala/mongo4s/testkit/FakeRepository.scala",
    "KeyCodec"                 -> "bson/direct/src/main/scala/mongo4s/bson/direct/KeyCodec.scala",
    "MongoClientResource"      -> "runtime/cats/src/main/scala/mongo4s/cats/MongoClientResource.scala",
    "ScalarWireCodec"          -> "bson/direct/src/main/scala/mongo4s/bson/direct/ScalarWireCodec.scala",
    "WireCodec"                -> "bson/direct/src/main/scala/mongo4s/bson/direct/WireCodec.scala",
    "WindowFunction"           -> "core/src/main/scala/mongo4s/operations/Window.scala",
    "WireCodecConfig"          -> "bson/direct/src/main/scala/mongo4s/bson/direct/WireCodecConfig.scala",
    "WriteCommand"             -> "core/src/main/scala/mongo4s/operations/WriteCommand.scala",
    "BsonTypeName"             -> "bson/core/src/main/scala/mongo4s/bson/BsonTypeName.scala",
    "ClusteredIndex"           -> "core/src/main/scala/mongo4s/operations/CreateCollectionOptions.scala",
    "CreateIndexesOptions"     -> "core/src/main/scala/mongo4s/operations/CreateIndexesOptions.scala",
    "FakeLeases"               -> "testkit/src/main/scala/mongo4s/testkit/FakeLeases.scala",
    "GraphLookupOptions"       -> "core/src/main/scala/mongo4s/operations/GraphLookupOptions.scala",
    "Leases"                   -> "repositories/src/main/scala/mongo4s/repositories/Leases.scala",
    "MongoLeases"              -> "repositories/src/main/scala/mongo4s/repositories/Leases.scala",
    "MongoSession"             -> "core/src/main/scala/mongo4s/MongoSession.scala",
    "MongoTls"                 -> "core/src/main/scala/mongo4s/MongoTls.scala",
    "MongoWatchPositions"      -> "repositories/src/main/scala/mongo4s/repositories/WatchPositions.scala",
    "Page"                     -> "repositories/src/main/scala/mongo4s/repositories/Page.scala",
    "Repository"               -> "repositories/src/main/scala/mongo4s/repositories/Repository.scala",
    "RsBridge"                 -> "core/src/main/scala/mongo4s/RsBridge.scala",
    "SessionOptions"           -> "core/src/main/scala/mongo4s/operations/SessionOptions.scala",
    "TextSearchOptions"        -> "core/src/main/scala/mongo4s/operations/TextSearchOptions.scala",
    "TimeSeries"               -> "core/src/main/scala/mongo4s/operations/CreateCollectionOptions.scala",
    "WatchPositions"           -> "repositories/src/main/scala/mongo4s/repositories/WatchPositions.scala",
    "Window"                   -> "core/src/main/scala/mongo4s/operations/Window.scala",
  )

  /** Members that come from a trait of bridge4s, which has no source here. */
  val inherited: Map[String, Set[String]] =
    Map("Effect" -> classOf[bridge4s.AsyncEffect[?]].getMethods.map(_.getName).toSet)

  /** Names of mongo4cats, which the guide for moving from it sets beside the names of this library. */
  val ofMongo4cats: Set[String] = Set("Filter.eq", "Filter.gte")

  val fromMongo4cats: Path = Path.of("docs", "coming-from-mongo4cats.md")

  /** The README and every guide under `docs/`: the documents whose names are checked. */
  val documents: List[Path] =
    Path.of("README.md") :: Option(Path.of("docs").toFile.listFiles).toList.flatten.map(_.toPath).filter(_.toString.endsWith(".md")).sortBy(_.toString)

final class ReadmeReferencesSpec extends AnyWordSpec, Matchers:
  import ReadmeReferencesSpec.{documents, fromMongo4cats, inherited, known, ofMongo4cats}

  private val fence     = "```scala"
  private val reference = raw"\b([A-Z][A-Za-z0-9]*)\.([a-z][A-Za-z0-9]*)".r

  private def codeBlocks(markdown: String): List[String] =
    markdown
      .split("\n")
      .foldLeft((List.empty[String], false, StringBuilder())) { case ((blocks, inside, current), line) =>
        if line.startsWith(fence) then (blocks, true, StringBuilder())
        else if inside && line.startsWith("```") then (blocks :+ current.toString, false, StringBuilder())
        else if inside then (blocks, true, current.append(line).append("\n"))
        else (blocks, inside, current)
      }
      ._1

  private val definition = raw"\b(?:inline\s+)?(?:def|val|case)\s+([a-zA-Z][A-Za-z0-9]*)".r

  private def members(source: String): Set[String] =
    val file = Path.of(source)

    if !Files.exists(file)
    then Set.empty
    else definition.findAllMatchIn(Files.readString(file)).map(_.group(1)).toSet

  private val inlineCode = raw"`([^`\n]+)`".r

  private def undefined(snippets: List[String]): List[String] =
    (for
      snippet  <- snippets
      m        <- reference.findAllMatchIn(snippet).toList
      source   <- known.get(m.group(1)).toList
      available = members(source) ++ inherited.getOrElse(m.group(1), Set.empty)
      if !available.contains(m.group(2))
    yield s"${m.group(1)}.${m.group(2)}").distinct

  private def undefinedIn(snippetsOf: String => List[String]): List[String] =
    for
      document <- documents
      name     <- undefined(snippetsOf(Files.readString(document)))
      if document != fromMongo4cats || !ofMongo4cats.contains(name)
    yield s"$name in $document"

  "the documents this check reads" should {

    "be the README and the guides" in {
      withClue("docs/ holds no guide, which would leave what moved there unchecked — ") {
        documents.map(_.toString.replace('\\', '/')) should contain allOf ("README.md", "docs/README.md", "docs/getting-started.md")
      }

      withClue("a mapped source is missing, which would make this check pass on nothing — ") {
        known.values.filterNot(source => Files.exists(Path.of(source))) shouldBe empty
      }
    }
  }

  "every mongo4s name the documents' Scala blocks mention" should {

    "exist in the code" in {
      documents.flatMap(document => codeBlocks(Files.readString(document))) should not be empty

      val missing = undefinedIn(codeBlocks)

      withClue(s"named in a Scala block but not defined in the source that owns it: ${missing.mkString(", ")} — ") {
        missing shouldBe empty
      }
    }
  }

  "every mongo4s name the documents' prose mentions" should {

    "exist in the code too" in {
      val prose = (markdown: String) => inlineCode.findAllMatchIn(markdown).map(_.group(1)).toList

      documents.flatMap(document => prose(Files.readString(document))) should not be empty

      val missing = undefinedIn(prose)

      withClue(s"named in the prose but not defined in the source that owns it: ${missing.mkString(", ")} — ") {
        missing shouldBe empty
      }
    }
  }
