package mongo4s.benchmarks

import java.nio.file.{Files, Path}

import cats.effect.IO
import org.bson.types.ObjectId
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

// format: off
object Mongo4catsSideBySideSpec:

  object Before:
    import io.circe.Codec
    import mongo4cats.circe.given
    import mongo4cats.circe.deriveCirceCodecProvider
    import mongo4cats.codecs.MongoCodecProvider

    final case class Order(
        _id: ObjectId,
        customer: String,
        status: String,
        total: Int,
    ) derives Codec.AsObject

    given MongoCodecProvider[Order] =
      deriveCirceCodecProvider[Order]

    import mongo4cats.client.MongoClient
    import mongo4cats.collection.MongoCollection
    import mongo4cats.operations.*
    import mongo4cats.models.collection.*
    import com.mongodb.client.model.ReturnDocument
    import com.mongodb.client.model.changestream.FullDocument

    type Orders = MongoCollection[IO, Order]

    def connect(uri: String)(program: Orders => IO[Unit]): IO[Unit] =
      MongoClient
        .fromConnectionString[IO](uri)
        .use { client =>
          for
            db     <- client.getDatabase("shop")
            orders <-
              db.getCollectionWithCodec[Order]("orders")
            _      <- program(orders)
          yield ()
        }

    def insert(orders: Orders, order: Order) =
      orders.createIndex(
        Index.ascending("customer").descending("total")
      ) *>
        orders.insertOne(order)

    def find(orders: Orders) =
      orders
        .find(
          Filter.eq("status", "paid") &&
            Filter.gte("total", 100)
        )
        .sortByDesc("total")
        .limit(10)
        .all

    def update(orders: Orders, orderId: ObjectId) =
      orders.updateOne(
        Filter.eq("_id", orderId),
        Update.set("status", "shipped").inc("total", 5)
      )

    def updated(orders: Orders, orderId: ObjectId) =
      orders.findOneAndUpdate(
        Filter.eq("_id", orderId),
        Update.set("status", "delivered"),
        FindOneAndUpdateOptions(
          returnDocument = ReturnDocument.AFTER
        )
      )

    final case class Spent(_id: String, total: Int)
        derives Codec.AsObject

    given MongoCodecProvider[Spent] =
      deriveCirceCodecProvider[Spent]

    def aggregate(orders: Orders) =
      orders
        .aggregateWithCodec[Spent](
          Aggregate
            .matchBy(Filter.eq("status", "paid"))
            .group(
              "$customer",
              Accumulator.sum("total", "$total")
            )
            .sort(Sort.desc("total"))
        )
        .all

    def watch(orders: Orders) =
      orders.watch
        .fullDocument(FullDocument.UPDATE_LOOKUP)
        .stream
        .map(change => change.fullDocument)

    def transaction(client: MongoClient[IO], orders: Orders, archive: Orders, order: Order) =
      client.transact { session =>
        orders.insertOne(session, order) *>
          archive.insertOne(session, order)
      }
  end Before

  object After:
    import mongo4s.Field
    import mongo4s.bson.direct.WireCodec

    final case class Order(
        _id: ObjectId,
        customer: String,
        status: String,
        total: Int,
    ) derives WireCodec

    val id       = Field.of[Order](_._id)
    val customer = Field.of[Order](_.customer)
    val status   = Field.of[Order](_.status)
    val total    = Field.of[Order](_.total)

    import mongo4s.{MongoClient, MongoCollection}
    import mongo4s.cats.{CatsStream, MongoClientResource}
    import mongo4s.operations.*
    import mongo4s.cats.CatsInstances.given

    type Orders = MongoCollection[IO, CatsStream[IO], Order]

    def connect(uri: String)(program: Orders => IO[Unit]): IO[Unit] =
      MongoClientResource
        .fromConnectionString[IO](uri)
        .use { client =>
          for
            db     <- client.getDatabase("shop")
            orders <-
              db.getDirectCollection[Order]("orders")
            _      <- program(orders)
          yield ()
        }

    def insert(orders: Orders, order: Order) =
      orders.createIndex(
        Index.ascending(customer).descending(total)
      ) *>
        orders.insertOne(order)

    def find(orders: Orders) =
      orders
        .find(
          status.equalTo("paid") &&
            total.gte(100)
        )
        .sort(Sort.desc(total))
        .limit(10)
        .all

    def update(orders: Orders, orderId: ObjectId) =
      orders.updateOne(
        id.equalTo(orderId),
        status.set("shipped").and(total.inc(5)),
      )

    def updated(orders: Orders, orderId: ObjectId) =
      orders.findOneAndUpdate(
        id.equalTo(orderId),
        status.set("delivered"),
      )

    final case class Spent(_id: String, total: Int)
        derives WireCodec

    def aggregate(orders: Orders) =
      orders
        .aggregateDirect[Spent](
          Seq(
            Stage.matching(status.equalTo("paid")),
            Stage.groupBy(customer)(
              "total" -> Accumulator.sum(total)
            ),
            Stage.sortBy(Sort.desc(total)),
          )
        )
        .all

    def watch(orders: Orders) =
      orders
        .watch()
        .map(change => change.fullDocument)

    def transaction(client: MongoClient[IO, CatsStream[IO]], orders: Orders, archive: Orders, order: Order) =
      client.withTransaction {
        orders.insertOne(order) *>
          archive.insertOne(order)
      }
  end After
  // format: on

  private val spec  = Path.of("benchmarks", "src", "test", "scala", "mongo4s", "benchmarks", "Mongo4catsSideBySideSpec.scala")
  private val guide = Path.of("docs", "coming-from-mongo4cats.md")

  private def lines(text: String): List[String] = text.linesIterator.map(_.trim).filter(_.nonEmpty).toList

  private def program(name: String): List[String] =
    lines(Files.readString(spec)).dropWhile(_ != s"object $name:").takeWhile(_ != s"end $name")

  private def examples(library: String): List[String] =
    raw"(?s)```scala $library\r?\n(.*?)```".r.findAllMatchIn(Files.readString(guide)).map(_.group(1)).toList

  private def missing(library: String, name: String): List[String] =
    examples(library).flatMap(_.split(raw"\r?\n\r?\n")).filterNot(part => program(name).containsSlice(lines(part)))

end Mongo4catsSideBySideSpec

final class Mongo4catsSideBySideSpec extends AnyWordSpec, Matchers:
  import Mongo4catsSideBySideSpec.{examples, missing}

  "the guide's examples" should {

    "come in pairs" in {
      examples("mongo4cats") should not be empty
      examples("mongo4cats") should have size examples("mongo4s").size
    }

    "be the mongo4cats code compiled here" in {
      missing("mongo4cats", "Before") shouldBe empty
    }

    "be the mongo4s code compiled here" in {
      missing("mongo4s", "After") shouldBe empty
    }
  }
