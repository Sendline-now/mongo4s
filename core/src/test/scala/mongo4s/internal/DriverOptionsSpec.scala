package mongo4s.internal

import java.util.concurrent.TimeUnit

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import com.mongodb.CreateIndexCommitQuorum
import org.bson.{BsonDocument, BsonInt32, BsonString}

import mongo4s.Field
import mongo4s.operations.*
import mongo4s.bson.FieldNaming

import scala.concurrent.duration.given

object DriverOptionsSpec:
  final case class Order(itemCount: Int)

final class DriverOptionsSpec extends AnyWordSpec, Matchers:
  import DriverOptionsSpec.Order

  private val itemCount = Field.of[Order, Int](_.itemCount)
  private val variables = BsonDocument("limit", BsonInt32(3))

  "insert options" should {
    "keep inserts ordered unless asked otherwise" in {
      DriverOptions.insertMany(InsertManyOptions.default).isOrdered shouldBe true
      DriverOptions.insertMany(InsertManyOptions.unordered).isOrdered shouldBe false
    }

    "carry a comment and bypassDocumentValidation, one and many" in {
      val one  = DriverOptions.insertOne(InsertOneOptions.default.withComment("one").withBypassDocumentValidation(true))
      val many = DriverOptions.insertMany(InsertManyOptions.default.withComment("many").withBypassDocumentValidation(true))

      (one.getComment, one.getBypassDocumentValidation) shouldBe (BsonString("one"), true)
      (many.getComment, many.getBypassDocumentValidation) shouldBe (BsonString("many"), true)
    }
  }

  "bulk write options" should {
    "carry ordering, a comment, bypassDocumentValidation and let variables" in {
      val options = DriverOptions.bulkWrite(BulkWriteOptions.unordered.withComment("bulk").withBypassDocumentValidation(true).withLet(variables))

      (options.isOrdered, options.getComment, options.getBypassDocumentValidation, options.getLet) shouldBe (false, BsonString("bulk"), true, variables)
    }
  }

  "update and replace options" should {
    "render a sort through the collection's naming, and carry let variables" in {
      val update  = DriverOptions.update(UpdateOptions.default.withSort(Sort.asc(itemCount)).withLet(variables), FieldNaming.snakeCase)
      val replace = DriverOptions.replace(ReplaceOptions.default.withSort(Sort.desc(itemCount)).withLet(variables), FieldNaming.snakeCase)

      (update.getSort, update.getLet) shouldBe (BsonDocument("item_count", BsonInt32(1)), variables)
      (replace.getSort, replace.getLet) shouldBe (BsonDocument("item_count", BsonInt32(-1)), variables)
    }

    "refuse a sort on updateMany, which would otherwise be dropped" in {
      an[IllegalArgumentException] should be thrownBy
        DriverOptions.updateMany(UpdateOptions.default.withSort(Sort.asc(itemCount)), FieldNaming.identity)
    }
  }

  "a time series bucket span" should {
    "be a whole number of seconds, since the server stores one" in {
      an[IllegalArgumentException] should be thrownBy TimeSeries.on("at").withBucketSpan(1500.millis)
      an[IllegalArgumentException] should be thrownBy TimeSeries.on("at").withBucketSpan(0.seconds)
      TimeSeries.on("at").withBucketSpan(90.seconds).toDriver.getBucketRounding(TimeUnit.SECONDS) shouldBe 90L
    }
  }

  "2d index options" should {
    "be refused on an index that is not 2d, where the server drops them" in {
      val flat = Index.geo2D(itemCount).withGeoBits(20).withGeoBounds(-5, 5)

      DriverOptions.index(flat, FieldNaming.identity).getBits shouldBe 20
      an[IllegalArgumentException] should be thrownBy DriverOptions.index(Index.ascending(itemCount).withGeoBits(20), FieldNaming.identity)
      an[IllegalArgumentException] should be thrownBy DriverOptions.index(Index.geo2DSphere(itemCount).withGeoBounds(0, 5), FieldNaming.identity)
    }

    "be checked where they are written" in {
      an[IllegalArgumentException] should be thrownBy Index.geo2D(itemCount).withGeoBits(33)
      an[IllegalArgumentException] should be thrownBy Index.geo2D(itemCount).withGeoBounds(5, 5)
    }
  }

  "create indexes options" should {
    "carry a time limit and a commit quorum" in {
      val options = DriverOptions.createIndexes(CreateIndexesOptions.default.withMaxTime(2.seconds).withCommitQuorum(CreateIndexCommitQuorum.MAJORITY))

      (options.getMaxTime(TimeUnit.MILLISECONDS), options.getCommitQuorum) shouldBe (2000L, CreateIndexCommitQuorum.MAJORITY)
    }
  }

  "text index options" should {
    "carry weights through the naming, a default language and the overriding field" in {
      val index = Index
        .text(itemCount)
        .withWeight(itemCount, 5)
        .withDefaultLanguage("french")
        .withLanguageOverride(Field.stored[Order, String]("idiom"))

      val options = DriverOptions.index(index, FieldNaming.snakeCase)

      (options.getWeights, options.getDefaultLanguage, options.getLanguageOverride) shouldBe
        (BsonDocument("item_count", BsonInt32(5)), "french", "idiom")
    }

    "refuse a weight the server would refuse" in {
      an[IllegalArgumentException] should be thrownBy Index.text(itemCount).withWeight(itemCount, 0)
      an[IllegalArgumentException] should be thrownBy Index.text(itemCount).withWeight(itemCount, 100000)
    }
  }

  "the remaining write options" should {
    "carry let variables on deletes and every findOneAnd*, and a comment on counts" in {
      DriverOptions.delete(DeleteOptions.default.withLet(variables)).getLet shouldBe variables
      DriverOptions.findOneAndUpdate(FindOneAndUpdateOptions.default[Order].withLet(variables), FieldNaming.identity).getLet shouldBe variables
      DriverOptions.findOneAndReplace(FindOneAndReplaceOptions.default[Order].withLet(variables), FieldNaming.identity).getLet shouldBe variables
      DriverOptions.findOneAndDelete(FindOneAndDeleteOptions.default[Order].withLet(variables), FieldNaming.identity).getLet shouldBe variables
      DriverOptions.count(CountOptions.default.withComment("counted")).getComment shouldBe BsonString("counted")
    }
  }
