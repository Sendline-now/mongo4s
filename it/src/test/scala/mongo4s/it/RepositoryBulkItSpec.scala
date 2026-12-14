package mongo4s.it

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.mongodb.MongoDBContainer

import cats.effect.IO
import org.bson.BsonDocument

import mongo4s.bson.direct.WireCodec
import mongo4s.cats.CatsStream
import mongo4s.testkit.FakeRepository
import mongo4s.repositories.BaseMongoRepository
import mongo4s.{Field, MongoClient, MongoError, PrimaryKey}
import mongo4s.operations.{BulkWriteOptions, Index, InsertManyOptions, WriteCommand}

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given
import mongo4s.bson.BsonInstances.given

object RepositoryBulkItSpec:

  final case class Person(id: String, email: String) derives WireCodec

  object Person:
    given PrimaryKey[Person, String] = PrimaryKey.single("id")(_.id)

final class RepositoryBulkItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:
  import RepositoryBulkItSpec.Person
  import RepositoryBulkItSpec.Person.given

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  type S[A] = CatsStream[IO][A]

  private val email = Field.of[Person, String](_.email)

  private def repository(name: String): IO[BaseMongoRepository[IO, S, Person, String]] =
    for
      client     <- MongoClient.fromConnectionString[IO, S](container.getConnectionString)
      database   <- client.getDatabase("repository_bulk_it")
      collection <- database.getDirectCollection[Person](name)
      _          <- collection.createIndex(Index.ascending(email).withUnique)
    yield BaseMongoRepository(collection, batchSize = 2)

  private def inserts(ids: String*): Seq[WriteCommand[Person]] =
    ids.map(id => WriteCommand.InsertOne(Person(id, s"$id@x")))

  "upsertKeeping over a key on _id, with every other field kept" should {

    "only make sure the key exists, the way the fake does" in {
      given PrimaryKey[org.bson.BsonDocument, String] = PrimaryKey.storedId(_.getString("_id").getValue)

      def doc(id: String, who: String) = org.bson.BsonDocument("_id", org.bson.BsonString(id)).append("name", org.bson.BsonString(who))

      val program =
        for
          client     <- MongoClient.fromConnectionString[IO, S](container.getConnectionString)
          database   <- client.getDatabase("repository_bulk_it")
          collection <- database.getCollection[org.bson.BsonDocument]("keeping_id")
          repo        = BaseMongoRepository[IO, S, org.bson.BsonDocument, String](collection)
          _          <- repo.insertOne(doc("1", "bob"))
          _          <- repo.upsertKeeping(List(doc("1", "x"), doc("2", "y")), List(Field.stored[org.bson.BsonDocument, String]("name").path))
          stored     <- collection.find().all
        yield stored

      program.timeout(30.seconds).asserting(_ should contain theSameElementsAs List(doc("1", "bob"), org.bson.BsonDocument("_id", org.bson.BsonString("2"))))
    }
  }

  "upsertKeeping a nested field" should {

    "reject a dotted root name in a later batch before any write reaches the server" in {
      given PrimaryKey[BsonDocument, String] = PrimaryKey.storedId(_.getString("_id").getValue)

      val original = BsonDocument.parse("""{"_id": "1", "profile": {"score": 7}}""")
      val fine     = BsonDocument.parse("""{"_id": "2", "profile": {"name": "eve"}}""")
      val dotted   = BsonDocument.parse("""{"_id": "1", "profile.score": 99}""")
      val kept     = List(Field.stored[BsonDocument, Int]("profile.score").path)

      val program = MongoClient
        .fromConnectionString[IO, S](container.getConnectionString)
        .bracket { client =>
          for
            database   <- client.getDatabase("repository_bulk_it")
            collection <- database.getCollection[BsonDocument]("keeping_dotted")
            repo        = BaseMongoRepository[IO, S, BsonDocument, String](collection, batchSize = 1)
            _          <- repo.insertOne(original)
            result     <- repo.upsertKeeping(List(fine, dotted), kept).attempt
            stored     <- collection.find().all
          yield (result, stored)
        }(_.close)

      program.timeout(30.seconds).asserting { (result, stored) =>
        stored shouldBe List(original)
        result.left.toOption.get shouldBe an[IllegalArgumentException]
      }
    }

    "set the fields beside it and leave it as stored, the way the fake does" in {
      given PrimaryKey[BsonDocument, String] = PrimaryKey.storedId(_.getString("_id").getValue)

      val kept = List("profile.score", "profile.address.zip").map(Field.stored[BsonDocument, Any](_).path)

      def doc(id: String, name: String, score: Int) = BsonDocument.parse(
        s"""{"_id": "$id", "level": $score, "profile": {"name": "$name", "score": $score, "address": {"city": "$name", "zip": $score}}}"""
      )

      def run(repo: BaseMongoRepository[IO, S, BsonDocument, String], all: IO[List[BsonDocument]]): IO[List[BsonDocument]] =
        repo.insertOne(doc("1", "old", 7)) >> repo.upsertKeeping(List(doc("1", "new", 99), doc("2", "eve", 1)), kept) >> all

      val program =
        for
          client     <- MongoClient.fromConnectionString[IO, S](container.getConnectionString)
          database   <- client.getDatabase("repository_bulk_it")
          collection <- database.getCollection[BsonDocument]("keeping_nested")
          server     <- run(BaseMongoRepository(collection), collection.find().all)
          fake        = FakeRepository[IO, S, BsonDocument, String]()
          double     <- run(fake, IO(fake.fake.snapshot))
        yield (server, double)

      val expected = List(
        BsonDocument.parse(
          """{"_id": "1", "level": 99, "profile": {"name": "new", "score": 7, "address": {"city": "new", "zip": 7}}}"""
        ),
        BsonDocument.parse("""{"_id": "2", "level": 1, "profile": {"name": "eve", "address": {"city": "eve"}}}"""),
      )

      program.timeout(30.seconds).asserting { (server, double) =>
        server should contain theSameElementsAs expected
        double should contain theSameElementsAs expected
      }
    }

    "keep a key that lies beside the fields it sets, and insert under it" in {
      given PrimaryKey[BsonDocument, String] = PrimaryKey.single("profile.id")(_.getDocument("profile").getString("id").getValue)

      def doc(id: String, name: String) = BsonDocument.parse(s"""{"profile": {"id": "$id", "name": "$name"}}""")

      val program =
        for
          client     <- MongoClient.fromConnectionString[IO, S](container.getConnectionString)
          database   <- client.getDatabase("repository_bulk_it")
          collection <- database.getCollection[BsonDocument]("keeping_nested_key")
          repo        = BaseMongoRepository[IO, S, BsonDocument, String](collection)
          _          <- repo.upsertKeeping(List(doc("a", "one")), Nil)
          _          <- repo.upsertKeeping(List(doc("a", "two"), doc("b", "eve")), Nil)
          stored     <- collection.find().all
        yield stored.map(_.getDocument("profile"))

      program.timeout(30.seconds).asserting(_ should contain theSameElementsAs List(doc("a", "two"), doc("b", "eve")).map(_.getDocument("profile")))
    }
  }

  "an unordered bulk write" should {

    "apply every command the server could apply, not stop at the first failing batch" in {
      val program =
        for
          repo    <- repository("unordered")
          _       <- repo.insertOne(Person("dup", "clash@x"))
          failed  <- repo
                       .bulkWrite(
                         Seq(WriteCommand.InsertOne(Person("a", "clash@x"))) ++ inserts("b", "c", "d"),
                         BulkWriteOptions.unordered,
                       )
                       .attempt
          present <- repo.count()
        yield (failed.isLeft, present)

      program.timeout(30.seconds).asserting { result =>
        val (failed, present) = result
        failed shouldBe true
        present shouldBe 4L
      }
    }
  }

  "an unordered insertMany" should {

    "insert every entity the server could, past a failing batch" in {
      val program =
        for
          repo    <- repository("unordered_inserts")
          _       <- repo.insertOne(Person("dup", "clash@x"))
          failed  <- repo
                       .insertMany(List(Person("a", "clash@x"), Person("b", "b@x"), Person("c", "c@x"), Person("d", "d@x")), InsertManyOptions.unordered)
                       .attempt
          present <- repo.count()
        yield (failed.isLeft, present)

      program.timeout(30.seconds).asserting(_ shouldBe (true, 4L))
    }
  }

  "an ordered bulk write" should {

    "stop at the first failure, leaving what came before it applied" in {
      val program =
        for
          repo    <- repository("ordered")
          _       <- repo.insertOne(Person("dup", "clash@x"))
          failed  <- repo
                       .bulkWrite(inserts("a", "b") ++ Seq(WriteCommand.InsertOne(Person("c", "clash@x"))) ++ inserts("d"))
                       .attempt
          present <- repo.count()
        yield (failed.isLeft, present)

      program.timeout(30.seconds).asserting { result =>
        val (failed, present) = result
        failed shouldBe true
        present shouldBe 3L
      }
    }

    "report a failure in a later batch by its position in the whole write, with what the earlier batches wrote" in {
      val program =
        for
          repo   <- repository("ordered_positions")
          _      <- repo.insertOne(Person("dup", "clash@x"))
          failed <- repo.bulkWrite(inserts("a", "b") ++ Seq(WriteCommand.InsertOne(Person("c", "clash@x"))) ++ inserts("d")).attempt
        yield failed

      program.timeout(30.seconds).asserting {
        case Left(failed: MongoError.BulkWriteFailed) =>
          failed.failures.map(_.index) shouldBe List(2)
          failed.result.insertedCount shouldBe 2
        case other                                    => fail(s"expected a BulkWriteFailed, got $other")
      }
    }

    "report an insertMany failure in a later batch by the entity's position in the whole list" in {
      val program =
        for
          repo   <- repository("insert_many_positions")
          _      <- repo.insertOne(Person("dup", "clash@x"))
          failed <- repo.insertMany(List(Person("a", "a@x"), Person("b", "b@x"), Person("c", "c@x"), Person("d", "clash@x"))).attempt
        yield failed

      program.timeout(30.seconds).asserting {
        case Left(failed: MongoError.BulkWriteFailed) =>
          failed.failures.map(_.index) shouldBe List(3)
          failed.result.insertedCount shouldBe 3
        case other                                    => fail(s"expected a BulkWriteFailed, got $other")
      }
    }
  }
