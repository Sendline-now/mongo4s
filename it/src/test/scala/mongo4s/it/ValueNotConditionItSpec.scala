package mongo4s.it

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.mongodb.MongoDBContainer

import cats.effect.IO
import org.bson.{BsonDocument, BsonDouble, BsonInt32, BsonInt64, BsonRegularExpression, BsonString, BsonValue}

import mongo4s.cats.CatsStream
import mongo4s.operations.UpdateOptions
import mongo4s.testkit.FakeMongoCollection
import mongo4s.bson.{BsonDocumentCodec, BsonEncoder}
import mongo4s.{Field, MongoClient, MongoCollection}

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given
import mongo4s.bson.BsonInstances.given

final class ValueNotConditionItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  type S[A] = CatsStream[IO][A]
  type Coll = MongoCollection[IO, S, BsonDocument]

  private given anything: BsonEncoder[BsonValue] = value => value

  private val held  = Field.stored[BsonDocument, BsonValue]("value")
  private val touch = Field.stored[BsonDocument, Int]("touched")

  private def agree[A](name: String, seed: BsonValue*)(read: Coll => IO[A])(expected: A) =
    val documents = seed.toList.zipWithIndex.map((value, index) => BsonDocument("_id", BsonString(index.toString)).append("value", value))

    def seeded(collection: Coll): IO[A] = collection.insertMany(documents) >> read(collection)

    val program =
      for
        client     <- MongoClient.fromConnectionString[IO, S](container.getConnectionString)
        database   <- client.getDatabase("value_not_condition_it")
        collection <- database.getCollection[BsonDocument](name)
        server     <- seeded(collection)
        double     <- seeded(FakeMongoCollection[IO, S, BsonDocument](summon[BsonDocumentCodec[BsonDocument]]))
        _          <- client.close
      yield (server, double)

    program.timeout(30.seconds).asserting(_ shouldBe (expected, expected))
  end agree

  private def ids(collection: Coll, equalTo: BsonValue): IO[List[String]] =
    collection.find(held.equalTo(equalTo)).all.map(_.map(_.getString("_id").getValue))

  "equality" should {

    "not match everything because a value from outside spells an operator" in {
      agree("operator", BsonString("a"), BsonDocument("a", BsonString("b")))(ids(_, BsonDocument("$ne", BsonString("x"))))(Nil)
    }

    "still find an equal document" in {
      agree("document", BsonDocument("a", BsonString("b")), BsonDocument("a", BsonString("c")))(ids(_, BsonDocument("a", BsonString("b"))))(List("0"))
    }

    "compare a document's numbers across widths and its fields in order" in {
      def pair(first: (String, BsonValue), second: (String, BsonValue)) = BsonDocument(first._1, first._2).append(second._1, second._2)

      agree("widths", pair("a" -> BsonInt32(1), "b" -> BsonInt32(2)), pair("b" -> BsonInt32(2), "a" -> BsonInt32(1))) {
        ids(_, pair("a" -> BsonInt64(1L), "b" -> BsonDouble(2.0)))
      }(List("0"))
    }

    "find a stored regular expression, not the strings it matches" in {
      agree("regex", BsonString("abc"), BsonRegularExpression("a.*"))(ids(_, BsonRegularExpression("a.*")))(List("1"))
    }

    "seed an upsert with the document it looked for" in {
      val wanted = BsonDocument("a", BsonString("b"))

      agree("upsert", BsonString("other")) { collection =>
        collection.updateOne(held.equalTo(wanted), touch.set(1), UpdateOptions.upsert) >>
          collection.find(touch.equalTo(1)).first.map(_.map(_.get("value")))
      }(Some(wanted))
    }
  }
