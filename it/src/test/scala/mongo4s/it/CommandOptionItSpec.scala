package mongo4s.it

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.mongodb.MongoDBContainer

import cats.effect.IO
import org.bson.{BsonBoolean, BsonDocument, BsonInt32, BsonTimestamp}

import mongo4s.cats.CatsStream
import mongo4s.operations.Stage
import mongo4s.queries.AggregateQuery
import mongo4s.changestream.WatchOptions
import mongo4s.{MongoClient, MongoCollection, MongoError}
import mongo4s.bson.direct.{DocumentCodecBridge, WireCodec}

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given

object CommandOptionItSpec:
  final case class Person(name: String, age: Int) derives WireCodec

final class CommandOptionItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:
  import CommandOptionItSpec.Person

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  type S[A] = CatsStream[IO][A]

  private val olderThanVariable =
    Seq(Stage.raw[Person](BsonDocument.parse("""{"$match": {"$expr": {"$gt": ["$age", "$$limit"]}}}""")))

  private def limit(value: Int): BsonDocument = BsonDocument("limit", BsonInt32(value))

  private def seeded(name: String): IO[(MongoCollection[IO, S, Person], MongoCollection[IO, S, Person], BsonTimestamp)] =
    for
      client   <- MongoClient.fromConnectionString[IO, S](container.getConnectionString)
      database <- client.getDatabase("command_option_it")
      direct   <- database.getDirectCollection[Person](name)
      decoded  <- database.getCollection[Person](name)(using DocumentCodecBridge.toDocumentCodec[Person])
      now      <- database.runCommand(BsonDocument("hello", BsonInt32(1))).map(_.getTimestamp("operationTime"))
      _        <- direct.insertMany(List(Person("bob", 30), Person("alice", 40), Person("carol", 25)))
    yield (direct, decoded, now)

  private def rejectedField(result: Either[Throwable, ?]): Option[String] =
    result.left.toOption.collect { case error: MongoError => error.getMessage }

  "commandOption on an aggregation" should {

    "reach the server with its value, whichever codec path the collection takes" in {
      def names(query: AggregateQuery[IO, S, Person]): IO[(Set[String], Set[String], Option[String])] =
        val limited = query.commandOption("let", limit(28))

        for
          all       <- limited.all
          streamed  <- limited.stream.compile.toList
          attempted <- limited.commandOption("let", limit(35)).first
        yield (all.map(_.name).toSet, streamed.map(_.name).toSet, attempted.map(_.name))

      val program =
        for
          (direct, decoded, _) <- seeded("let")
          throughWire          <- names(direct.aggregateDirect[Person](olderThanVariable))
          throughDocument      <- names(decoded.aggregate[Person](olderThanVariable)(using None)(using DocumentCodecBridge.toDocumentCodec[Person]))
        yield (throughWire, throughDocument)

      val expected = (Set("bob", "alice"), Set("bob", "alice"), Some("alice"))

      program.timeout(30.seconds).asserting(_ shouldBe (expected, expected))
    }

    "fail in F, rather than where it is written, on a name the driver keeps for itself" in {
      val program =
        for
          (direct, _, _) <- seeded("reserved")
          refused        <- direct.aggregateDirect[Person](Nil).commandOption("cursor", BsonDocument()).all.attempt
        yield refused

      program.timeout(30.seconds).asserting(_.left.toOption.get shouldBe an[IllegalArgumentException])
    }
  }

  "withCommandOption on a change stream" should {

    "reach the server, which names the field it does not know" in {
      val program =
        for
          (direct, _, now) <- seeded("watched")
          options           = WatchOptions.default[Person].startingAt(now)
          seen             <- direct.watch(options.withCommandOption("allowDiskUse", BsonBoolean(true))).take(1).compile.toList
          refused          <- direct.watch(options.withCommandOption("notAnOption", BsonBoolean(true))).take(1).compile.toList.attempt
        yield (seen.flatMap(_.fullDocument).map(_.name), rejectedField(refused))

      program.timeout(30.seconds).asserting { (seen, refused) =>
        seen shouldBe List("bob")
        refused.get should include("notAnOption")
      }
    }
  }
