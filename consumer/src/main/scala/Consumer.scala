import scala.concurrent.duration.given

import cats.effect.{IO, IOApp}

import mongo4s.bson.direct.WireCodec
import mongo4s.cats.CatsStream
import mongo4s.operations.{Stage, Update}
import mongo4s.testkit.{FakeLeases, FakeMongoCollection}
import mongo4s.repositories.BaseMongoRepository
import mongo4s.{Field, PrimaryKey}

import mongo4s.cats.CatsInstances.given

final case class Address(city: String, zip: Option[String]) derives WireCodec

enum Plan derives WireCodec:
  case Free
  case Paid(seats: Int)

final case class User(id: String, name: String, age: Int, address: Address, plan: Plan) derives WireCodec

object User:
  given PrimaryKey[User, String] = PrimaryKey.single("id")(_.id)

object Consumer extends IOApp.Simple:
  private def expecting[A](what: String)(actual: A, expected: A): IO[Unit] =
    IO.raiseUnless(actual == expected)(AssertionError(s"$what: expected $expected, got $actual"))

  def run: IO[Unit] =
    val collection = FakeMongoCollection.direct[IO, CatsStream[IO], User]()
    val users      = BaseMongoRepository(collection)

    val alice = User("1", "Alice", 30, Address("Riga", None), Plan.Paid(3))
    val bob   = User("2", "Bob", 17, Address("Oslo", Some("0150")), Plan.Free)

    val city   = Field.of[User](_.address.city)
    val adults = Field.of[User](_.age).gte(18) && city.equalTo("Riga")

    for
      _       <- users.ensureKeyIndex
      _       <- users.insertMany(List(alice, bob))
      _       <- users.updateOne("2", Update.combine(Field.of[User](_.age).inc(1), city.set("Bergen")))
      found   <- users.findByFilter(adults)
      updated <- users.findOne("2")
      picked  <- collection.find(adults).selectAs[(id: String, name: String)].all
      sorted  <- collection.aggregate[org.bson.BsonDocument](Seq(Stage.limit(1))).all.attempt
      held    <- FakeLeases[IO]().hold("digest", "pod-a", 30.seconds)(lease => IO.pure(lease.token))
      _       <- expecting("findByFilter")(found, List(alice))
      _       <- expecting("updateOne")(updated, Some(bob.copy(age = 18, address = Address("Bergen", Some("0150")))))
      _       <- expecting("selectAs")(picked, List((id = "1", name = "Alice")))
      _       <- expecting("aggregate")(sorted.map(_.size), Right(1))
      _       <- expecting("hold")(held, Some(1L))
      _       <- IO.println(s"mongo4s works on Java ${Runtime.version}")
    yield ()
