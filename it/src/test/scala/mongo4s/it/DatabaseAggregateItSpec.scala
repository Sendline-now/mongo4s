package mongo4s.it

import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.testcontainers.mongodb.MongoDBContainer

import cats.effect.IO
import org.bson.BsonDocument
import com.mongodb.client.model.{Collation, CollationStrength}

import mongo4s.cats.CatsStream
import mongo4s.bson.{BsonDocumentCodec, FieldNaming}
import mongo4s.operations.{Projection, Sort, Stage}
import mongo4s.bson.direct.{DocumentCodecBridge, WireCodec}
import mongo4s.{Field, MongoClient, MongoDatabase}

import scala.concurrent.duration.given
import mongo4s.cats.CatsInstances.given
import mongo4s.bson.BsonInstances.given

object DatabaseAggregateItSpec:
  final case class Person(fullName: String, age: Int) derives WireCodec

  object Person:
    given BsonDocumentCodec[Person] = DocumentCodecBridge.toDocumentCodec[Person]

final class DatabaseAggregateItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:
  import DatabaseAggregateItSpec.Person

  private val container = new MongoDBContainer(MongoImage.Name).withReplicaSet()

  override def beforeAll(): Unit = container.start()
  override def afterAll(): Unit  = container.stop()

  type S[A] = CatsStream[IO][A]

  private val nameField = Field.of[Person, String](_.fullName)
  private val ageField  = Field.of[Person, Int](_.age)

  private def database(name: String): IO[MongoDatabase[IO, S]] =
    MongoClient.fromConnectionString[IO, S](container.getConnectionString).flatMap(_.getDatabase(name))

  "aggregate on a database" should {

    "run a pipeline that starts from no collection, with typed stages after the first" in {
      val documents = Stage.raw[Person](BsonDocument.parse("""{"$documents": [{"fullName": "bob", "age": 30}, {"fullName": "alice", "age": 40}]}"""))

      val program =
        for
          db    <- database("database_aggregate")
          query  = db.aggregate[Person](Seq(documents, Stage.matching(ageField.gt(20)), Stage.sortBy(Sort.asc(nameField))))
          all   <- query.all
          first <- query.first
        yield (all, first)

      program.timeout(30.seconds).asserting(_ shouldBe (List(Person("alice", 40), Person("bob", 30)), Some(Person("alice", 40))))
    }

    "render typed stages through the naming it is given" in {
      val documents = Stage.raw[Person](BsonDocument.parse("""{"$documents": [{"full_name": "bob"}, {"full_name": "alice"}]}"""))

      val program =
        for
          db    <- database("database_aggregate")
          found <- db.aggregate[BsonDocument](Seq(documents, Stage.matching(nameField.equalTo("bob"))), FieldNaming.snakeCase).all
        yield found.map(_.toJson)

      program.timeout(30.seconds).asserting(_ shouldBe List("""{"full_name": "bob"}"""))
    }
  }

  "createView" should {

    "open as a collection that reads what the pipeline leaves, as the source stores it" in {
      val program =
        for
          db     <- database("views")
          people <- db.getCollection[Person]("people", FieldNaming.identity)
          _      <- people.insertMany(List(Person("bob", 30), Person("alice", 15)))
          _      <- db.createView("adults", people, Seq(Stage.matching(ageField.gte(18)), Stage.project(Projection.excludeId[Person])))
          adults <- db.getCollection[Person]("adults")
          before <- adults.find().all
          _      <- people.insertOne(Person("carol", 50))
          after  <- adults.find().sort(Sort.asc(ageField)).all
          failed <- adults.insertOne(Person("dave", 60)).attempt
        yield (before, after, failed.isLeft)

      program.timeout(30.seconds).asserting(_ shouldBe (List(Person("bob", 30)), List(Person("bob", 30), Person("carol", 50)), true))
    }

    "compare strings by the collation it was created with" in {
      val ignoringCase = Collation.builder().locale("en").collationStrength(CollationStrength.SECONDARY).build()

      val program =
        for
          db     <- database("views")
          people <- db.getCollection[Person]("mixed_case")
          _      <- people.insertMany(List(Person("Bob", 30), Person("alice", 15)))
          _      <- db.createView("bobs", people, Seq(Stage.matching(nameField.equalTo("bob"))), Some(ignoringCase))
          bobs   <- db.getCollection[Person]("bobs")
          found  <- bobs.find().all
        yield found

      program.timeout(30.seconds).asserting(_.map(_.fullName) shouldBe List("Bob"))
    }

    "refuse a source in another database, which the server would look for in this one" in {
      val program =
        for
          here     <- database("views")
          there    <- database("elsewhere")
          people   <- there.getCollection[Person]("people")
          refused  <- here.createView("stray", people, Nil).attempt
          existing <- here.listCollectionNames.compile.toList
        yield (refused.left.toOption.map(_.getMessage), existing)

      program.timeout(30.seconds).asserting { (refused, existing) =>
        refused.get should include("elsewhere.people")
        existing should not contain "stray"
      }
    }
  }
