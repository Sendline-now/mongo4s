package mongo4s.examples

import java.time.Instant

import ox.{par, supervised, timeout}

import mongo4s.Field
import mongo4s.ox.MongoClientResource

import scala.concurrent.duration.given
import mongo4s.ox.OxInstances.given
import mongo4s.bson.BsonInstances.given
import bsonDirectCodecs.given

object CoreOxDirectApp:

  private val id  = Field.of[User, UserId](_.id)
  private val age = Field.of[User, Int](_.age)

  private def user(id: String, name: String, age: Int): User =
    User(
      UserId(id),
      name,
      s"${name.toLowerCase}@example.com",
      age,
      Role.Admin,
      Address("New York", "10001"),
      List("vip", "beta"),
      active = true,
      Instant.now(),
    )

  def main(args: Array[String]): Unit =
    supervised {
      val client = MongoClientResource.fromConnectionString("mongodb://localhost:27018")
      val users  = client.getDatabase("mongo4s_examples").getDirectCollection[User]("core_ox_direct_users")

      users.drop

      timeout(5.seconds) {
        client.withTransaction {
          val _ = users.insertOne(user("1", "Alice", 30))
          val _ = users.insertOne(user("2", "Bob", 41))
          val _ = users.updateOne(id.equalTo(UserId("1")), age.inc(1))
        }
      }

      val (alice, adults) = par(
        users.find(id.equalTo(UserId("1"))).first,
        users.find(age.gte(18)).all,
      )

      println(s"found: $alice")
      println(s"adults: ${adults.size}")

      users.find(age.gte(18)).stream.take(10).runForeach(found => println(found.name))
    }
