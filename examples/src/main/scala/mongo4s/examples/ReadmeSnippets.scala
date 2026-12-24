package mongo4s.examples

import java.util.UUID
import java.nio.file.Path
import java.time.{Instant, LocalDate, LocalDateTime}

import scala.util.Try

import cats.effect.{IO, IOLocal, Resource}
import org.bson.types.ObjectId
import org.bson.{BsonArray, BsonBoolean, BsonDocument, BsonInt32, BsonString, BsonTimestamp}
import com.mongodb.{ConnectionString, ExplainVerbosity, MongoClientSettings, WriteConcern}
import com.mongodb.client.model.{Collation, TimeSeriesGranularity}
import com.mongodb.reactivestreams.client.MongoClient as RSMongoClient
import com.mongodb.client.model.changestream.FullDocument
import com.mongodb.observability.micrometer.MicrometerObservabilitySettings
import io.micrometer.observation.{Observation, ObservationRegistry, ObservationTextPublisher}

import mongo4s.cats.{CatsStream, MongoClientResource}
import mongo4s.results.{BulkWriteResult, ExplainSummary, UpdateResult}
import mongo4s.changestream.{ChangeEvent, WatchOptions}
import mongo4s.repositories.{
  BaseMongoRepository,
  LeaseLost,
  Leases,
  MongoCounters,
  MongoLeases,
  MongoWatchPositions,
  Page,
  Repository,
  WatchPositionTaken,
  WatchPositions,
}
import mongo4s.bson.{BsonCodec, BsonDocumentCodec, BsonEncoder, BsonTypeName, DecodeResult, FieldNaming}
import mongo4s.bson.direct.{notStored, stored, DocumentCodecBridge, ScalarWireCodec, WireCodec, WireCodecConfig}
import mongo4s.operations.*
import mongo4s.operations.geometry.Geometry
import mongo4s.{Field, MongoClient, MongoCollection, MongoDatabase, MongoError, MongoTls, PrimaryKey, RsBridgeConfig, WithId, withTransaction}

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given
import mongo4s.bson.BsonInstances.given

object ReadmeSnippets:

  private type S[A] = CatsStream[IO][A]

  final case class User(id: String, name: String, age: Int, tags: List[String], score: Option[Long]) derives WireCodec

  object User:
    given PrimaryKey[User, String] = PrimaryKey.single("id")(_.id)
    given BsonDocumentCodec[User]  = DocumentCodecBridge.toDocumentCodec[User]

  final case class Address(city: String, zip: String) derives WireCodec

  object Address:
    given BsonCodec[Address] = WireCodec[Address].toBsonCodec

  final case class Period(@stored("from_") from: Instant, @stored("to_") to: Instant, totalDays: Int) derives WireCodec

  final case class Trainer(name: String)

  final case class Runner(name: String, @notStored trainer: Option[Trainer], @notStored attempts: Int = 0) derives WireCodec

  val periodsFrom = Field.of[Period, Instant](_.from).gte(Instant.EPOCH)
  final case class Item(sku: String, quantity: Int) derives WireCodec

  object Item:
    given BsonDocumentCodec[Item] = DocumentCodecBridge.toDocumentCodec[Item]

  final case class Order(userId: String, seq: Int, address: Address, items: List[Item], totals: Map[String, Int]) derives WireCodec

  object Order:
    given PrimaryKey[Order, (userId: String, seq: Int)] =
      PrimaryKey.compound(o => (userId = o.userId, seq = o.seq), FieldNaming.snakeCase)

  // --- README.md: Quick start ---

  def quickStart: IO[Unit] =
    MongoClientResource.fromConnectionString[IO]("mongodb://localhost:27017").use { client =>
      for
        db         <- client.getDatabase("myapp")
        collection <- db.getDirectCollection[User]("users")
        users       = BaseMongoRepository(collection)
        _          <- users.ensureKeyIndex
        _          <- users.upsert(User("1", "Alice", 30, Nil, None))
        alice      <- users.findOne("1")
        adults     <- users.findByFilter(Field.of[User, Int](_.age).gte(18))
        _          <- IO.println((alice, adults))
      yield ()
    }

  // --- README.md: A short tour ---

  def tour(client: MongoClient[IO, S], collection: MongoCollection[IO, S, User], users: BaseMongoRepository[IO, S, User, String]): IO[Unit] =
    val name = Field.of[User](_.name)
    val age  = Field.of[User](_.age)

    val adults   = age.gte(18) && name.regex("^A")
    val birthday = age.inc(1)

    val together = client.withTransaction {
      for
        _ <- users.insertOne(User("3", "Carol", 29, Nil, None))
        _ <- users.updateOne("1", birthday)
      yield ()
    }

    for
      _ <- collection.updateMany(adults, birthday)
      _ <- collection.find(adults).sort(Sort.asc(name)).limit(10).all
      _ <- collection.find(adults).selectAs[(name: String, age: Int)].all
      _ <- users.findOne("1")
      _ <- users.insertIfAbsent(User("2", "Bob", 41, Nil, None))
      _ <- users.updateOne("1", birthday)
      _ <- users.findPage(100)
      _ <- together
      _ <- collection.watch().evalMap(event => IO.println((event.operationType, event.fullDocument))).compile.drain
    yield ()
  end tour

  // --- docs/connecting.md: Building a client, Health checks ---

  def usersOf(uri: String): IO[MongoCollection[IO, S, User]] =
    MongoClientResource.fromConnectionString[IO](uri).use { client =>
      client.getDatabase("myapp").flatMap(_.getDirectCollection[User]("users"))
    }

  def readiness(client: MongoClient[IO, S]): IO[Unit] =
    MongoClientResource.reachability(client, 5.seconds).use { reachable =>
      reachable.flatMap(up => IO.println(s"mongo reachable: $up"))
    }

  def startupCheck(client: MongoClient[IO, S]): IO[Unit] =
    client.pingOrRaise(5.seconds)

  // --- docs/connecting.md: A private certificate authority, Mutual TLS, TLS with settings of your own ---

  def privateCa(uri: String): IO[Boolean] =
    MongoClientResource.fromConnectionStringWithCa[IO](uri, caFile = Path.of("/etc/mongo-tls/ca.crt")).use(_.ping(5.seconds))

  def privateCaWithSettings(uri: String): IO[Boolean] =
    val settings = IO.blocking {
      MongoClientSettings
        .builder()
        .applyConnectionString(ConnectionString(uri))
        .applicationName("orders")
        .applyToSslSettings(_.enabled(true).context(MongoTls.trustingCa(Path.of("/etc/mongo-tls/ca.crt"))): Unit)
        .build()
    }

    Resource.eval(settings).flatMap(MongoClientResource.fromSettings[IO]).use(_.ping(5.seconds))

  def mutualTls(uri: String): IO[Boolean] =
    val tls = Path.of("/etc/mongo-tls")
    MongoClientResource
      .fromConnectionStringWithMutualTls[IO](uri, caFile = tls.resolve("ca.crt"), certificateFile = tls.resolve("tls.crt"), keyFile = tls.resolve("tls.key"))
      .use(_.ping(5.seconds))

  // --- docs/fields-and-filters.md: Field selectors ---

  val adults = Field.of[User, Int](_.age).gte(18)
  val named  = Field.of[User, String](_.name).equalTo("Alice") && adults
  val city   = Field.of[Order, String](_.address.city).equalTo("Berlin")

  // --- docs/fields-and-filters.md: Filter operators, Matching array elements ---

  val ageField   = Field.of[User, Int](_.age)
  val tagsField  = Field.of[User, List[String]](_.tags)
  val scoreField = Field.of[User, Option[Long]](_.score)
  val itemsField = Field.of[Order, List[Item]](_.items)

  val urgent    = tagsField.contains("urgent")
  val everyTag  = tagsField.containsAll(List("urgent", "vip"))
  val threeTags = tagsField.hasSize(3)
  val teens     = ageField.gte(13) && ageField.lte(19)
  val notListed = ageField.notIn(List(40, 41, 42))

  // One element has to satisfy every condition, which `&&` on the array path alone does not require.
  val bigOrder = itemsField.elemMatch(
    Field.of[Item, String](_.sku).equalTo("abc") && Field.of[Item, Int](_.quantity).gt(2)
  )

  val search   = Filter.text[User]("scala")
  val cased    = Filter.text[User]("Café", TextSearchOptions.default.withCaseSensitive(true))
  val accented = Filter.text[User]("café", TextSearchOptions.default.withLanguage("french").withDiacriticSensitive(true))
  val sameAs   = Filter.expr[User](BsonDocument("$gt", BsonDocument()))
  val startsA  = Field.of[User, String](_.name).regex("^A")
  val hasScore = scoreField.exists
  val isWhole  = ageField.hasType(BsonTypeName.Int) && ageField.mod(2, 0)

  // --- docs/fields-and-filters.md: Stored names, Reaching into nested documents and arrays ---

  val totals                                   = Field.of[Order, Map[String, Int]](_.totals)
  val eur                                      = totals.at("EUR")
  val first: Field[Order, Item]                = itemsField / "0"
  val anySku: Field[Order, String]             = itemsField / Field.of[Item, String](_.sku)
  val itemKey: PrimaryKey[Item, (String, Int)] = PrimaryKey.of(_.sku, _.quantity)
  val inParis                                  = Field.of[Order, Address](_.address).equalTo(Address("Paris", "75001"))
  val orderId                                  = Field.stored[Order, ObjectId]("_id")

  // --- docs/updates.md: Update operators, Combining updates, Pushing onto arrays ---

  val setAge   = Field.of[User, Int](_.age).set(31)
  val birthday = ageField.inc(1)
  val bestYet  = scoreField.max(100L) // an Option[Long] field takes a plain Long
  val tagged   = tagsField.push("vip")

  // None is written the way the codec writes it: the field goes. setNull is the explicit null.
  val scoreCleared = scoreField.set(None)
  val scoreNulled  = scoreField.setNull

  // $each modifiers keep the array capped and ordered on the server rather than in the application.
  val recentTags = tagsField.pushAll(List("vip"), PushOptions.default[String].sortedAscending.withSlice(10))
  val combined   = Update.combine(setAge, tagged)

  // Raw carries operators the AST does not model, and merges with the typed ones rather than replacing them.
  val withBit = Update
    .set(Field.of[User, String](_.name), "bob")
    .and(
      Update.Raw[User](BsonDocument("$unset", BsonDocument("legacyNickname", BsonString(""))))
    )

  // A pipeline computes from the document's own values, which operators cannot.
  val exclaimed = Update.pipeline(
    Stage.addFields[User]("name" := Field.of[User, String](_.name).expr ++ Expr.lit("!"))
  )

  val scoreDropped = Update.pipeline(Stage.unset(Field.of[User, Option[Long]](_.score)))

  val renamedAndOlder = Update.combine(Field.of[User, String](_.name).set("bob"), birthday)

  def renameAndAge(collection: MongoCollection[IO, S, User]): IO[UpdateResult] =
    collection.updateOne(Field.of[User, String](_.id).equalTo("1"), renamedAndOlder)

  // --- docs/updates.md: Updating array elements ---

  val quantity = Field.of[Item, Int](_.quantity)

  def resetEveryQuantity(collection: MongoCollection[IO, S, Order]): IO[UpdateResult] =
    collection.updateOne(Field.of[Order, Int](_.seq).equalTo(1), Update.set(itemsField.each / quantity, 0))

  def bumpMatched(collection: MongoCollection[IO, S, Order]): IO[UpdateResult] =
    collection.updateOne(itemsField.elemMatch(Field.of[Item, String](_.sku).equalTo("abc")), Update.inc(itemsField.matched / quantity, 1))

  def raiseLowQuantities(collection: MongoCollection[IO, S, Order]): IO[UpdateResult] =
    val low = Field.element[Item]("low")

    collection.updateOne(
      Field.of[Order, Int](_.seq).equalTo(1),
      Update.set(itemsField.where(low) / quantity, 100),
      UpdateOptions.default.withArrayFilters(Seq((low / quantity).lt(3))),
    )

  val emptied   = itemsField.pullWhere(quantity.lt(1))
  val inRange   = tagsField.elemMatch(Field.self[String].gte("a") && Field.self[String].lt("n"))
  val anyNumber = ageField.hasAnyType(BsonTypeName.Int, BsonTypeName.Long)
  val synced    = Update.currentTimestamp(Field.stored[User, BsonTimestamp]("syncedAt"))

  // --- docs/connecting.md: Read and write concerns, Timeouts ---

  def durableWrite(collection: MongoCollection[IO, S, User], user: User, other: User): IO[Unit] =
    val durable = collection.withWriteConcern(WriteConcern.MAJORITY)
    durable.insertOne(user) *> collection.insertOne(other).void

  def boundedRead(collection: MongoCollection[IO, S, User], adults: Filter[User]): IO[List[User]] =
    collection.withTimeout(500.millis).find(adults).all

  // --- docs/updates.md: Write results, Bulk writes ---

  def upsertedId(collection: MongoCollection[IO, S, User]): IO[Option[org.bson.BsonValue]] =
    collection.updateOne(named, setAge, UpdateOptions.upsert).map(r => if r.wasUpserted then r.upsertedId else None)

  def bulk(collection: MongoCollection[IO, S, User]): IO[BulkWriteResult] =
    collection.bulkWrite(
      Seq(
        WriteCommand.InsertOne(User("2", "Bob", 41, Nil, None)),
        WriteCommand.updateOne(named, setAge),
        WriteCommand.DeleteMany(ageField.lt(0)),
      )
    )

  // --- docs/queries.md: Running a query, Options, distinct ---

  def tunedQuery(collection: MongoCollection[IO, S, User]): IO[List[User]] =
    collection
      .find(adults)
      .sort(Sort.asc(Field.of[User, String](_.name)))
      .projection(Projection.empty[User].include(ageField).withoutId)
      .skip(20)
      .limit(10)
      .hint(BsonDocument("age", BsonString("1")))
      .collation(Collation.builder().locale("en").build())
      .maxTime(5.seconds)
      .batchSize(100)
      .comment("adults page 3")
      .all

  def names(collection: MongoCollection[IO, S, User]): IO[List[String]] =
    collection.distinct(Field.of[User, String](_.name)).all

  // --- docs/queries.md: Reads that survive bad documents ---

  def readable(collection: MongoCollection[IO, S, User]): IO[List[User]] =
    collection.find().attempting.all.map(_.collect { case Right(user) => user })

  def reportBroken(collection: MongoCollection[IO, S, User]): S[DecodeResult[User]] =
    collection.find().attempting.stream

  // --- docs/transactions.md ---

  def transactions(client: MongoClient[IO, S], users: BaseMongoRepository[IO, S, User, String]): IO[Unit] =
    client.withTransaction {
      users.insertOne(User("2", "Bob", 41, Nil, None)) *> users.insertOne(User("3", "Carol", 29, Nil, None)).void
    }

  def manualSession(client: MongoClient[IO, S], users: BaseMongoRepository[IO, S, User, String]): IO[Unit] =
    for
      session <- client.startSession
      _       <- session.withTransaction(users.insertOne(User("4", "Dan", 33, Nil, None)))
      _       <- IO.delay(session.close())
    yield ()

  def snapshotRead(client: MongoClient[IO, S], users: MongoCollection[IO, S, User]): IO[(Long, List[User])] =
    client.withSession(
      for
        before <- users.count()
        rows   <- users.find().all
      yield (before, rows),
      SessionOptions.snapshot,
    )

  // --- docs/aggregation.md: Stages, Grouping and accumulators, Lookups, Bucketing, Filling gaps and windows ---

  val pipeline = Seq(
    Stage.matching(adults),
    Stage.sortBy(Sort.asc(Field.of[User, String](_.name))),
    Stage.limit(10),
  )

  val byAge = Seq(
    Stage.groupBy(ageField)(
      "count" -> Accumulator.count[User],
      "names" -> Accumulator.push(Field.of[User, String](_.name)),
    )
  )

  val split = Seq(
    Stage.facet[User](
      "adults" -> List(Stage.matching(adults), Stage.count("n")),
      "minors" -> List(Stage.matching(ageField.lt(18)), Stage.count("n")),
    )
  )

  val trimmed = Seq(Stage.unset(ageField).and(Field.of[User, List[String]](_.tags)))

  val nearest = Seq(
    Stage.geoNear(
      Field.stored[User, Geometry.Point]("location"),
      Geometry.Point(13.405, 52.52),
      "km",
      GeoNearOptions.default[User].where(adults).withMaxDistance(5000).withDistanceMultiplier(0.001),
    )
  )

  val spread  = Seq(Stage.bucketAuto(Field.of[User, String](_.name), 4)("count" -> Accumulator.count[User]))
  val rounded = Seq(Stage.bucketAutoRounded(ageField, 5, BucketGranularity.R10)())
  val popular = Seq(Stage.sortByCount(Field.of[User, String](_.name)))

  private val nameField = Field.of[User, String](_.name)

  val ranked = Seq(
    Stage.groupBy(Field.of[User, List[String]](_.tags))(
      "best"   -> Accumulator.topN(Sort.desc(scoreField), nameField, 3),
      "eldest" -> Accumulator.top(Sort.desc(ageField), nameField),
      "recent" -> Accumulator.lastN(nameField, 2),
      "oldest" -> Accumulator.maxN(ageField, 2),
      "median" -> Accumulator.median(ageField),
      "p90"    -> Accumulator.percentile(ageField, 0.9),
      "spread" -> Accumulator.stdDevPop(ageField),
    )
  )

  val windowed = Seq(
    Stage.setWindowFields(Sort.asc(ageField))(
      "total" -> WindowOutput(Accumulator.sum(ageField)),
      "place" -> WindowFunction.rank[User],
      "prev"  -> WindowFunction.shift(ageField, by = -1, default = Some(0)),
      "kept"  -> WindowFunction.locf(scoreField),
      "area"  -> WindowFunction.integral(ageField, Window.documents(WindowBound.Unbounded, WindowBound.Current)),
      "trend" -> WindowFunction.expMovingAvg(ageField, 7),
    )
  )

  val filled = Seq(Stage.fill(Sort.asc(ageField))(FillOutput.linear(scoreField), FillOutput.value(nameField, "none")))

  val pruned = Seq(Stage.redact(Expr.cond(ageField.expr === Expr.lit(1), Expr.prune, Expr.descend)))

  val adultOwner = Stage.lookupWithKeys[Order, User, String](
    from = "users",
    localField = Field.of[Order, String](_.userId),
    foreignField = Field.of[User, String](_.id),
    pipeline = List(Stage.matching(adults)),
    as = "adultOwner",
  )

  // Given the foreign collection, the join spells the foreign side through that collection's naming.
  def adultOwnerOf(users: MongoCollection[IO, S, User]): Stage[Order] =
    Stage.lookupWithKeys(users, Field.of[Order, String](_.userId), Field.of[User, String](_.id), List(Stage.matching(adults)), "adultOwner")

  val flagged    = scoreField.bitsAllSet(4) && Filter.jsonSchema[User](BsonDocument("required", BsonArray(java.util.List.of(BsonString("age")))))
  val flagRaised = scoreField.bitOr(4L)
  val ageMasked  = Update.bitAnd(ageField, 6)

  def aggregated(collection: MongoCollection[IO, S, User]): IO[List[User]] =
    collection.aggregate[User](pipeline).allowDiskUse(true).maxTime(10.seconds).all

  def storedBuckets(measurements: MongoCollection[IO, S, BsonDocument]): IO[List[BsonDocument]] =
    measurements.aggregate[BsonDocument](Nil).commandOption("rawData", BsonBoolean(true)).all

  // --- docs/indexes-and-collections.md: Indexes ---

  def indexes(collection: MongoCollection[IO, S, User]): IO[List[BsonDocument]] =
    for
      _      <- collection.createIndex(Index.ascending(Field.of[User, String](_.name)).descending(ageField).named("name_age"))
      _      <- collection.createIndex(Index.unique(Field.of[User, String](_.id)))
      _      <- collection.createIndex(Index.ascending(ageField).expiringAfter(30.days))
      _      <- collection.createIndex(Index.ascending(Field.stored[User, java.time.Instant]("expiresAt")).expiringAtFieldTime)
      _      <- collection.createIndex(Index.ascending(ageField).where(adults))
      _      <- collection.createIndex(Index.empty[User].text(Field.of[User, String](_.name)).withSparse)
      _      <- collection.createIndex(Index.hashed(Field.of[User, String](_.id)))
      _      <- collection.createIndex(Index.geo2DSphere(Field.stored[User, Any]("location")))
      _      <- collection.createIndex(Index.ascending(ageField).withHidden)
      _      <- collection.createIndex(Index.ascending(Field.stored[User, Any]("$**")))
      listed <- collection.listIndexes
      _      <- collection.dropIndex("name_age")
      _      <- collection.createIndexes(List(Index.ascending(Field.of[User, String](_.name)), Index.descending(ageField)))
      _      <- collection.createIndexesWith(List(Index.hashed(Field.of[User, String](_.id))), CreateIndexesOptions.default.withMaxTime(10.minutes))
      _      <- collection.dropIndexes
    yield listed

  // --- docs/repositories.md: Reading, Writing, upsertKeeping, Keyset paging ---

  def handRolledNoMore(users: Repository[IO, S, User, String], fresh: List[User]): IO[Unit] =
    val ageOf = Field.of[User](_.age)

    for
      _ <- users.findOneByFilter(ageOf.gte(18))
      _ <- users.estimatedCount
      _ <- users.updateByKeys(List("1", "2"), ageOf.inc(1))
      _ <- users.updateEach(List("1" -> Field.of[User](_.name).set("al"), "2" -> ageOf.inc(1)))
      _ <- users.upsertKeeping(fresh, List(Field.of[User](_.score).path))
      _ <- users.findOneAndReplace(fresh.head)
      _ <- users.findOneAndDelete("1")
    yield ()
  end handRolledNoMore

  val userKey: PrimaryKey[User, String] = PrimaryKey.of(_.id)

  def readsAndWrites(users: Repository[IO, S, User, String], user: User): IO[Unit] =
    for
      _ <- users.exists("1")
      _ <- users.findOne("1")
      _ <- users.findMany(List("1", "2"))
      _ <- users.getAll.compile.drain
      _ <- users.findByField(nameField, "alice")
      _ <- users.getByField(nameField, "alice").compile.drain
      _ <- users.findByFilter(adults)
      _ <- users.count(adults)
      _ <- users.insertOne(user)
      _ <- users.insertMany(List(user))
      _ <- users.upsert(user)
      _ <- users.upsertMany(List(user))
      _ <- users.updateField("1", ageField, 31)
      _ <- users.updateOne("1", birthday)
      _ <- users.updateByField(ageField, 30, birthday)
      _ <- users.updateByFilter(adults, birthday)
      _ <- users.findOneAndUpdate("1", birthday)
      _ <- users.deleteOne("1")
      _ <- users.deleteMany(List("1", "2"))
      _ <- users.deleteByField(ageField, 30)
      _ <- users.deleteByFilter(adults)
    yield ()
  end readsAndWrites

  def walk(users: BaseMongoRepository[IO, S, User, String]): IO[List[User]] =
    def from(after: Option[String]): IO[List[User]] =
      users.findPage(100, after).flatMap { page =>
        page.next.fold(IO.pure(page.items))(next => from(Some(next)).map(page.items ++ _))
      }

    from(None)
  end walk

  def newestFirst(users: BaseMongoRepository[IO, S, User, String]): IO[List[User]] =
    users.findPage(20, descending = true).map(_.items)

  // --- docs/aggregation.md: Decoding the output ---

  final case class ByAge(_id: Int, total: Int) derives WireCodec

  def byAge(collection: MongoCollection[IO, S, User]): IO[List[ByAge]] =
    collection.aggregateDirect[ByAge](Seq(Stage.groupBy(ageField)("total" -> Accumulator.count[User]))).all

  // --- docs/queries.md: Partial reads ---

  def summaries(collection: MongoCollection[IO, S, User]): IO[List[(name: String, age: Int)]] =
    collection.find(adults).sort(Sort.asc(Field.of[User, String](_.name))).selectAs[(name: String, age: Int)].all

  def summaryNames(collection: MongoCollection[IO, S, User]): IO[List[String]] =
    summaries(collection).map(_.map(_.name))

  // --- docs/indexes-and-collections.md: Creating a collection, Views, Renaming a collection ---

  def createCollections(database: MongoDatabase[IO, S], jsonSchema: BsonDocument): IO[Unit] =
    for
      _ <- database.createCollection("events", CreateCollectionOptions.capped(8 * 1024 * 1024).withMaxDocuments(10000))
      _ <- database.createCollection(
             "readings",
             CreateCollectionOptions.default
               .withTimeSeries(TimeSeries.on("recordedAt").withMetaField("sensor").withGranularity(TimeSeriesGranularity.MINUTES))
               .expiringAfter(30.days),
           )
      _ <- database.createCollection("people", CreateCollectionOptions.default.withValidator(jsonSchema))
      _ <- database.createCollection("orders", CreateCollectionOptions.default.withClusteredIndex(ClusteredIndex.onId))
      _ <- database.createCollection("accounts", CreateCollectionOptions.default.withPreAndPostImages)
    yield ()

  def adultsView(database: MongoDatabase[IO, S], users: MongoCollection[IO, S, User]): IO[List[User]] =
    for
      _      <- database.createView("adults", users, Seq(Stage.matching(ageField.gte(18))))
      adults <- database.getCollection[User]("adults")
      found  <- adults.find().all
    yield found

  def runningOperations(admin: MongoDatabase[IO, S]): IO[List[BsonDocument]] =
    admin.aggregate[BsonDocument](Seq(Stage.raw[BsonDocument](BsonDocument.parse("""{"$currentOp": {"allUsers": true}}""")))).all

  def archive(collection: MongoCollection[IO, S, User]): IO[Unit] = collection.renameCollection("people_archive")

  def archiveOver(collection: MongoCollection[IO, S, User]): IO[Unit] = collection.renameCollection("people_archive", dropTarget = true)

  // --- docs/aggregation.md: How a pipeline is typed ---

  val buckets = Seq(
    Stage.groupBy(ageField)("count" -> Accumulator.count[User]),
    Stage.raw[User](BsonDocument("$sort", BsonDocument("_id", BsonInt32(1)))),
  )

  def rawShape(collection: MongoCollection[IO, S, User]): IO[Option[BsonDocument]] =
    collection.aggregate[BsonDocument](split).first

  // --- docs/repositories.md: Paging, The key index ---

  def indexAndPage(users: BaseMongoRepository[IO, S, User, String]): IO[List[User]] =
    for
      _      <- users.ensureKeyIndex
      result <- users.findByFilter(adults, Page.sortedBy(Sort.asc(Field.of[User, String](_.name))).skipping(20).taking(10))
    yield result

  def pagedStream(users: BaseMongoRepository[IO, S, User, String]): S[User] =
    users.getByFilter(adults, Page.first(100))

  def atomically(users: BaseMongoRepository[IO, S, User, String]): IO[Option[User]] =
    users.findOneAndUpdate("1", birthday)

  // --- docs/repositories.md: Conditional writes ---

  final case class Account(id: String, name: String, version: Long) derives WireCodec

  object Account:
    given PrimaryKey[Account, String] = PrimaryKey.single("id")(_.id)
    given BsonDocumentCodec[Account]  = DocumentCodecBridge.toDocumentCodec[Account]

  def claimed(users: BaseMongoRepository[IO, S, User, String]): IO[Boolean] =
    users.insertIfAbsent(User("1", "alice", 30, Nil, None))

  def renamed(accounts: BaseMongoRepository[IO, S, Account, String], account: Account): IO[UpdateResult] =
    val versionField = Field.of[Account, Long](_.version)
    accounts.replace(account.copy(name = "alicia", version = account.version + 1), versionField.equalTo(account.version))

  def itemAdded(orders: BaseMongoRepository[IO, S, Order, (userId: String, seq: Int)], item: Item): IO[UpdateResult] =
    orders.updateByFilter(
      Field.of[Order, String](_.userId).equalTo("1") && !itemsField.elemMatch(Field.of[Item, String](_.sku).equalTo("abc")),
      Update.push(itemsField, item)
    )

  // --- docs/counters-and-leases.md: Counters ---

  def numbered(database: MongoDatabase[IO, S]): IO[Long] =
    for
      counters <- MongoCounters.create[IO, S](database)
      number   <- counters.next("orders")
      _        <- counters.next("ids", step = 100L)
      _        <- counters.current("orders")
      _        <- counters.atLeast("orders", 500L)
      _        <- counters.reset("orders", 1000L)
    yield number

  // --- docs/counters-and-leases.md: Leases, Holding a lease around a job ---

  def nightlyDigest(database: MongoDatabase[IO, S], pod: String, send: Long => IO[Unit]): IO[Unit] =
    for
      leases  <- MongoLeases.create[IO, S](database)
      granted <- leases.acquire("nightly-digest", pod, 30.seconds)
      _       <- granted.fold(IO.unit)(lease => send(lease.token) >> leases.release(lease).void)
    yield ()

  def heldDigest(leases: Leases[IO], pod: String, send: Long => IO[Unit]): IO[Option[Unit]] =
    leases.hold("nightly-digest", pod, 30.seconds)(lease => send(lease.token))

  def reportedDigest(leases: Leases[IO], pod: String, send: Long => IO[Unit], report: Throwable => IO[Unit]): IO[Option[Unit]] =
    leases.hold("nightly-digest", pod, 30.seconds, onReleaseFailure = error => report(error))(lease => send(lease.token))

  // --- docs/change-streams.md: Following a change stream ---

  def followOrders(database: MongoDatabase[IO, S], orders: MongoCollection[IO, S, Order], mail: ChangeEvent[Order] => IO[Unit]): IO[Unit] =
    for
      positions <- MongoWatchPositions.create[IO, S](database)
      _         <- positions.follow("orders-mailer", WatchOptions.default[Order])(orders.watch(_))(event => mail(event))
    yield ()

  def mailer(leases: Leases[IO], positions: WatchPositions[IO, S], orders: MongoCollection[IO, S, Order], pod: String, mail: ChangeEvent[Order] => IO[Unit]): IO[Unit] =
    leases
      .hold("orders-mailer", pod, 30.seconds)(_ => positions.follow("orders-mailer")(orders.watch(_))(mail))
      .void
      .recover { case _: LeaseLost | _: WatchPositionTaken | _: MongoError.Unavailable => () } >>
      IO.sleep(5.seconds) >> mailer(leases, positions, orders, pod, mail)

  def followDatabase(database: MongoDatabase[IO, S], positions: WatchPositions[IO, S], greet: ChangeEvent[User] => IO[Unit]): IO[Unit] =
    positions.follow("all-users", WatchOptions.default[User].withCollections("users", "archived_users"))(
      database.watchAs[User](_)
    )(event => greet(event))

  def followAttempting(orders: MongoCollection[IO, S, Order], positions: WatchPositions[IO, S], mail: ChangeEvent[DecodeResult[Order]] => IO[Unit]): IO[Unit] =
    positions.follow("orders-mailer")(orders.watchAttempting(_))(mail)

  // --- docs/connecting.md: Tracing ---

  def printingRegistry: ObservationRegistry =
    val registry = ObservationRegistry.create()
    registry.observationConfig().observationHandler(ObservationTextPublisher(println(_))): Unit
    registry

  final class FiberObservationRegistry(scope: ThreadLocal[Observation.Scope]) extends ObservationRegistry:
    private val config = ObservationRegistry.ObservationConfig()

    def observationConfig(): ObservationRegistry.ObservationConfig   = config
    def getCurrentObservationScope: Observation.Scope                = scope.get
    def setCurrentObservationScope(current: Observation.Scope): Unit = scope.set(current)
    def getCurrentObservation: Observation                           = Option(scope.get).map(_.getCurrentObservation).orNull

  val registry: IO[ObservationRegistry] =
    IOLocal[Observation.Scope](null).map(local => FiberObservationRegistry(local.unsafeThreadLocal()))

  def traced[A](registry: ObservationRegistry, name: String)(fa: IO[A]): IO[A] =
    IO(Observation.start(name, registry)).bracket { observation =>
      IO(observation.openScope()).bracket(_ => fa)(scope => IO(scope.close()))
    }(observation => IO(observation.stop()))

  def tracedSettings(uri: String, registry: ObservationRegistry): MongoClientSettings =
    MongoClientSettings
      .builder()
      .applyConnectionString(ConnectionString(uri))
      .observabilitySettings(MicrometerObservabilitySettings.builder().observationRegistry(registry).build())
      .build()

  // --- docs/change-streams.md: Options, Resuming, Filtering the stream, Events that do not decode ---

  def allEvents(collection: MongoCollection[IO, S, User]): S[ChangeEvent[User]] =
    collection.watch()

  val insertsOnly = WatchOptions
    .default[User]
    .withPipeline(Seq(Stage.raw(BsonDocument("$match", BsonDocument("operationType", BsonString("insert"))))))

  def inserts(collection: MongoCollection[IO, S, User]): S[ChangeEvent[User]] =
    collection.watch(insertsOnly)

  def resumed(collection: MongoCollection[IO, S, User], token: BsonDocument): S[ChangeEvent[User]] =
    collection.watch(
      WatchOptions
        .resumeAfter[User](token)
        .withFullDocument(FullDocument.DEFAULT)
        .withMaxAwaitTime(2.seconds)
        .withBatchSize(64)
    )

  def startedAfter(collection: MongoCollection[IO, S, User], token: BsonDocument): S[ChangeEvent[User]] =
    collection.watch(WatchOptions.default[User].startingAfter(token))

  def startedAt(collection: MongoCollection[IO, S, User], timestamp: BsonTimestamp): S[ChangeEvent[User]] =
    collection.watch(WatchOptions.default[User].startingAt(timestamp))

  def survivingBadDocuments(collection: MongoCollection[IO, S, User]): S[ChangeEvent[DecodeResult[User]]] =
    collection.watchAttempting()

  def databaseWide(db: MongoDatabase[IO, S]): S[ChangeEvent[User]] = db.watchAs[User]()

  // --- docs/repositories.md: Entities without an id field ---

  final case class Note(text: String) derives WireCodec

  object Note:
    given BsonDocumentCodec[Note] = DocumentCodecBridge.toDocumentCodec[Note]

  def objectIdRepository(db: MongoDatabase[IO, S]): IO[Option[WithId[ObjectId, Note]]] =
    val id = ObjectId.get()

    for
      notes <- BaseMongoRepository.objectId[IO, S, Note](db, "notes")
      _     <- notes.insertOne(WithId(id, Note("remember this")))
      found <- notes.findOne(id)
    yield found

  // --- docs/codecs.md: Writing a codec by hand, Built-in types, Field naming, cats.data support, Sealed traits and enums ---

  enum Provider(val value: String):
    case Stripe extends Provider("stripe")
    case Adyen  extends Provider("adyen")

  object Provider:
    given ScalarWireCodec[Provider] = ScalarWireCodec.byValue(Provider.values)(_.value)

  val readOnlyCount: WireCodec[Int] = WireCodec.decodeOnly[Int](reader => reader.readInt32())

  final case class Ledger(byProvider: Map[Provider, Int]) derives WireCodec

  val stripeTotal = Field.of[Ledger, Map[Provider, Int]](_.byProvider).at(Provider.Stripe).gt(0)

  object storedOtherwise:
    given ScalarWireCodec[Instant]             = ScalarWireCodec.instantAsEpochSeconds
    given BsonEncoder[Instant]                 = ScalarWireCodec.instantAsEpochSeconds.toBsonEncoder
    given ScalarWireCodec[java.time.LocalDate] = ScalarWireCodec.localDateAsDate()

    final case class Booking(at: Instant, day: java.time.LocalDate) derives WireCodec

    val since = Field.of[Booking, Instant](_.at).gte(Instant.EPOCH)

  object snakeCased:
    given WireCodecConfig = WireCodecConfig.SnakeCase.withDiscriminatorNaming(FieldNaming.snakeCase)

    final case class Person(firstName: String, lastName: String) derives WireCodec

  object catsData:
    import cats.data.NonEmptyList

    import mongo4s.bson.catsdata.CatsDataWireInstances.given
    import mongo4s.bson.catsdata.CatsDataBsonInstances.given

    final case class Team(members: NonEmptyList[String]) derives WireCodec

    val alone = Field.of[Team](_.members).equalTo(NonEmptyList.one("ann"))

  object shapedSums:
    given WireCodecConfig = WireCodecConfig.Default
      .withDiscriminatorField("kind")
      .withWrappedCases(true)
      .withFallbackCase("Unknown")

    sealed trait Shape derives WireCodec

    object Shape:
      final case class Circle(radius: Double) extends Shape derives WireCodec
      case object Unknown                     extends Shape

  // --- docs/codecs.md: Absent Option fields ---

  final case class Contact(name: String, email: Option[String]) derives WireCodec

  val omitted: Contact = Contact("bob", None)

  object nullsKept:
    given WireCodecConfig = WireCodecConfig.Default.withOmitNoneFields(false)

    final case class LegacyContact(name: String, email: Option[String]) derives WireCodec

  // --- docs/codecs.md: Missing fields and case-class defaults ---

  object defaultsFilled:
    given WireCodecConfig = WireCodecConfig.Default.withDecodeMissingAsDefault(true)

    enum Status derives WireCodec:
      case Active, Closed

    final case class Account(name: String, status: Status = Status.Active) derives WireCodec

  // --- docs/runtimes.md: Bridge configuration ---

  object tuned:
    given RsBridgeConfig = RsBridgeConfig.default.withBufferSize(512).withTimeout(5.seconds).withStrictSingleResult

    def client: IO[MongoClient[IO, S]] = MongoClient.fromConnectionString[IO, S]("mongodb://localhost:27017")

  // --- docs/queries.md: Slicing an array, Text search, explain ---

  object slicing:
    final case class Post(title: String, comments: List[String])

    val titleField: Field[Post, String]          = Field.of[Post, String](_.title)
    val commentsField: Field[Post, List[String]] = Field.of[Post, List[String]](_.comments)

    val lastFive: Projection[Post]  = Projection.empty[Post].slice(commentsField, -5)
    val aWindow: Projection[Post]   = Projection.empty[Post].sliceFrom(commentsField, skip = 20, count = 10)
    val withTitle: Projection[Post] = Projection.empty[Post].include(titleField).slice(commentsField, 5)

  def ranked(collection: MongoCollection[IO, S, User]): IO[List[User]] =
    collection.find(Filter.text("mongodb")).sort(Sort.byTextScore()).all

  def queryPlan(collection: MongoCollection[IO, S, User], adults: Filter[User], nameField: Field[User, String]): IO[BsonDocument] =
    collection.find(adults).sort(Sort.asc(nameField)).explain()

  def planSummary(collection: MongoCollection[IO, S, User], adults: Filter[User]): IO[ExplainSummary] =
    collection.find(adults).explain(ExplainVerbosity.EXECUTION_STATS).map(ExplainSummary.of)

  def measuredPlan(collection: MongoCollection[IO, S, User], adults: Filter[User]): IO[BsonDocument] =
    collection.find(adults).explain(ExplainVerbosity.EXECUTION_STATS)

  // --- docs/errors.md ---

  def insertOrReplace(
      collection: MongoCollection[IO, S, User],
      user: User,
      byEmail: Filter[User],
      retry: IO[Unit],
  ): IO[Unit] =
    collection.insertOne(user).void.recoverWith {
      case MongoError.DuplicateKey(_)  => collection.replaceOne(byEmail, user).void
      case MongoError.WriteConflict(_) => retry
    }

  // --- docs/updates.md: Write results ---

  def report(result: UpdateResult): String =
    if result.wasUpserted then s"inserted ${result.upsertedId}"
    else if result.wasApplied then s"matched ${result.matchedCount}, changed ${result.modifiedCount}"
    else "nothing matched"

  // --- docs/updates.md: Write options, Inserts, Bulk writes, Writing across collections at once ---

  def oldestRenamed(collection: MongoCollection[IO, S, User]): IO[UpdateResult] =
    collection.updateOne(Filter.all, Update.set(nameField, "oldest"), UpdateOptions.default.withSort(Sort.asc(ageField)))

  def importUsers(collection: MongoCollection[IO, S, User], users: List[User]): IO[Unit] =
    collection.insertMany(users, InsertManyOptions.unordered).void

  def importStream(collection: MongoCollection[IO, S, User], users: S[User]): IO[Long] =
    collection.insertAll(users, chunkSize = 1000)

  def bulkUnordered(collection: MongoCollection[IO, S, User]): IO[BulkWriteResult] =
    collection.bulkWrite(
      Seq(WriteCommand.deleteOne(ageField.lt(0), DeleteOptions.default.withComment("cleanup"))),
      BulkWriteOptions.unordered.withComment("nightly"),
    )

  def acrossCollections(client: MongoClient[IO, S], users: MongoCollection[IO, S, User], orders: MongoCollection[IO, S, Order]) =
    client.bulkWrite(
      List(
        users.write(WriteCommand.InsertOne(User("3", "Cleo", 28, Nil, None))),
        orders.write(WriteCommand.updateOne(Field.of[Order, Int](_.seq).equalTo(1), Update.inc(Field.of[Order, Map[String, Int]](_.totals).at("EUR"), 5))),
      )
    )

  // --- docs/queries.md: Tailable cursors ---

  def tail(collection: MongoCollection[IO, S, User]): S[User] =
    collection.find().cursorType(com.mongodb.CursorType.TailableAwait).maxAwaitTime(1.second).stream

  // --- docs/aggregation.md: Aggregation expressions, Computed fields ---

  final case class Line(price: Double, qty: Int, discount: Option[Double], createdAt: java.time.Instant, city: String) derives WireCodec

  private val price     = Field.of[Line, Double](_.price)
  private val qty       = Field.of[Line, Int](_.qty)
  private val discount  = Field.of[Line, Option[Double]](_.discount)
  private val createdAt = Field.of[Line, java.time.Instant](_.createdAt)
  private val lineCity  = Field.of[Line, String](_.city)

  val total: Expr[Line, Double] = price.expr * qty.expr
  val net                       = total - discount.expr.orElse(Expr.lit(0.0))
  val size                      = Expr.cond(qty.expr > Expr.lit(10), Expr.lit("bulk"), Expr.lit("single"))
  val sized                     = Expr.switch((qty.expr > Expr.lit(100)) -> Expr.lit("huge"), (qty.expr > Expr.lit(10)) -> Expr.lit("big"))(Expr.lit("small"))

  val computedLines = Seq(
    Stage.addFields[Line]("total"                                                             := total, "size" := size),
    Stage.groupByExpr(createdAt.expr.year)("revenue"                                          -> Accumulator.sum(price.expr * qty.expr)),
    Stage.groupByKeys[Line]("city" := lineCity.expr, "month" := createdAt.expr.month)("lines" -> Accumulator.count[Line]),
    Stage.replaceWith(Expr.mergeObjects(Expr.root[Line], Expr.document("total" := total))),
  )

  val expensive = Filter.expr(total > Expr.lit(100.0))
  val initials  = Projection.empty[User].include(nameField).compute("initial" := nameField.expr.substring(0, 1))

  val manyItems = itemsField.expr.filter(item => item.get(quantity) > Expr.lit(1))
  val itemSizes = itemsField.expr.map(item => item.get(quantity) * Expr.lit(2))

  // --- docs/atlas-search.md ---

  final case class Movie(title: String, plot: String, year: Int, embedding: List[Double]) derives WireCodec

  private val title     = Field.of[Movie, String](_.title)
  private val plot      = Field.of[Movie, String](_.plot)
  private val year      = Field.of[Movie, Int](_.year)
  private val embedding = Field.of[Movie, List[Double]](_.embedding)

  def searchIndexes(collection: MongoCollection[IO, S, Movie]): IO[List[String]] =
    collection.createSearchIndexes(
      List(
        SearchIndex.dynamic[Movie](),
        SearchIndex.vector("plots", embedding, 1536, VectorSimilarity.Cosine).filteringOn(year),
      )
    )

  val matrix = SearchOperator.compound[Movie](
    must = List(SearchOperator.text(plot, "hacker").orIn(title).fuzzy(1)),
    filter = List(SearchOperator.atLeast(year, 1999)),
  )

  val searched = Seq(
    Stage.search(matrix, SearchOptions.default.withCount(SearchCount.total)),
    Stage.project(Projection.empty[Movie].include(title).compute("score" := Expr.searchScore)),
  )

  def nearest(queryVector: List[Double]) =
    Stage.vectorSearch("plots", embedding, queryVector, limit = 10, numCandidates = 200, filter = Some(year.gte(2000)))

  def weighted(collection: MongoCollection[IO, S, Movie]): IO[String] =
    collection.createIndex(Index.text(title).text(plot).withWeight(title, 10).withDefaultLanguage("spanish"))

  // --- docs/coming-from-mongo4cats.md: One collection at a time, The calls, What behaves differently, Transactions ---

  object ComingFromMongo4cats:

    given WireCodecConfig            = WireCodecConfig.Default.withWrappedCases(true)
    given ScalarWireCodec[UUID]      = ScalarWireCodec.uuidAsBinary
    given BsonEncoder[UUID]          = ScalarWireCodec.uuidAsBinary.toBsonEncoder
    given ScalarWireCodec[LocalDate] = ScalarWireCodec.localDateAsDate()

    final case class Account(_id: ObjectId, token: UUID, birthday: LocalDate, nickname: Option[String], payment: Payment) derives WireCodec

    sealed trait Payment derives WireCodec
    final case class Card(last4: String)    extends Payment
    final case class Cash(currency: String) extends Payment

    final case class Visitor(name: String, age: Int, visits: Long, nickname: Option[String], address: Address) derives WireCodec

    private val name     = Field.of[Visitor](_.name)
    private val age      = Field.of[Visitor](_.age)
    private val visits   = Field.of[Visitor](_.visits)
    private val nickname = Field.of[Visitor](_.nickname)

    val naming = WireCodecConfig.Default.withFieldNaming(FieldNaming.overrides(Map("userID" -> "user_id"), fallback = FieldNaming.snakeCase))

    val asStrings: (ScalarWireCodec[Instant], BsonEncoder[Instant]) =
      (ScalarWireCodec.instantAsIsoString, ScalarWireCodec.instantAsIsoString.toBsonEncoder)

    val dateTimes: ScalarWireCodec[LocalDateTime] =
      ScalarWireCodec[String].iemap(text => Try(LocalDateTime.parse(text)).toEither.left.map(_.getMessage))(_.toString)

    val bigInts: ScalarWireCodec[BigInt] = ScalarWireCodec[BigDecimal].iemap(_.toBigIntExact.toRight("not a whole number"))(BigDecimal(_))

    def shared(driverClient: RSMongoClient): IO[MongoCollection[IO, S, Account]] =
      for
        client   <- MongoClient.fromClient[IO, CatsStream[IO]](driverClient)
        db       <- client.getDatabase("myapp")
        accounts <- db.getDirectCollection[Account]("accounts")
      yield accounts

    def undecodable(accounts: MongoCollection[IO, S, Account]) =
      accounts.find().attempting.stream.collect { case Left(error) => error }

    def calls(users: MongoCollection[IO, S, Visitor], user: Visitor, token: BsonDocument) =
      val filter = name.equalTo("Alice") && age.gte(18) && Field.of[Visitor](_.address.city).equalTo("Riga")
      val legacy = Field.stored[Visitor, String]("legacyName").exists

      (
        users.find(filter).sort(Sort.desc(age)).limit(10).all,
        users.find(legacy).stream,
        users.count(filter),
        users.distinct(name).all,
        users.updateOne(filter, name.set("Bob").and(visits.inc(1L)), UpdateOptions.upsert),
        users.findOneAndUpdate(filter, nickname.set(None), FindOneAndUpdateOptions.default[Visitor].returningPrevious),
        users.updateOne(filter, nickname.setNull),
        users.createIndex(Index.unique(name)),
        users.aggregateDirect[Visitor](Seq(Stage.matching(filter), Stage.sortBy(Sort.desc(age)))).all,
        users.bulkWrite(List(WriteCommand.InsertOne(user))),
        users.watch(),
        users.watch(WatchOptions.resumeAfter[Visitor](token)),
      )
    end calls

    def together(client: MongoClient[IO, S], users: MongoCollection[IO, S, Visitor], events: MongoCollection[IO, S, Account], user: Visitor, event: Account) =
      client.withTransaction {
        users.insertOne(user) *> events.insertOne(event)
      }

  end ComingFromMongo4cats
