package mongo4s.operations

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import org.bson.{BsonDocument, BsonInt32, BsonRegularExpression, BsonString, BsonValue}

import mongo4s.Field
import mongo4s.bson.{BsonEncoder, FieldNaming}

import mongo4s.bson.BsonInstances.given

object ValueNotConditionSpec:
  given anything: BsonEncoder[BsonValue] = value => value

  given labels: BsonEncoder[Map[String, String]] = values =>
    val document = BsonDocument()
    values.foreach((name, value) => document.append(name, BsonString(value)): Unit)
    document

final class ValueNotConditionSpec extends AnyWordSpec, Matchers:
  import ValueNotConditionSpec.given

  private type Doc = BsonDocument

  private val labels = Field.stored[Doc, Map[String, String]]("labels")
  private val any    = Field.stored[Doc, BsonValue]("any")
  private val all    = Field.stored[Doc, List[Map[String, String]]]("all")

  private def json(filter: Filter[Doc]): String = filter.toBson(FieldNaming.identity).toJson
  private def json(update: Update[Doc]): String = update.toBson(FieldNaming.identity).toJson

  "equality with a document" should {
    "be spelled with $eq, so a key in it is never read as an operator" in {
      json(labels.equalTo(Map("$ne" -> "x"))) shouldBe """{"labels": {"$eq": {"$ne": "x"}}}"""
      json(labels.equalTo(Map("a" -> "x"))) shouldBe """{"labels": {"$eq": {"a": "x"}}}"""
      json(all.contains(Map("$ne" -> "x"))) shouldBe """{"all": {"$eq": {"$ne": "x"}}}"""
    }
  }

  "equality with a regular expression" should {
    "look for the expression itself, not for what it matches" in {
      json(any.equalTo(BsonRegularExpression(".*"))) shouldBe """{"any": {"$eq": {"$regularExpression": {"pattern": ".*", "options": ""}}}}"""
    }
  }

  "equality with any other value" should {
    "stay in the short form" in {
      json(any.equalTo(BsonInt32(1))) shouldBe """{"any": 1}"""
    }
  }

  "pull" should {
    "take out equal elements rather than those a document matches as a query" in {
      json(Update.pull(all, Map("name" -> "pen"))) shouldBe """{"$pull": {"all": {"$eq": {"name": "pen"}}}}"""
      json(Update.pull(Field.stored[Doc, List[Int]]("ns"), 1)) shouldBe """{"$pull": {"ns": 1}}"""
    }
  }

  "push and addToSet" should {
    "add a document whose keys look like modifiers as one element" in {
      json(Update.push(all, Map("$each" -> "x"))) shouldBe """{"$push": {"all": {"$each": [{"$each": "x"}]}}}"""
      json(Update.addToSet(all, Map("$each" -> "x"))) shouldBe """{"$addToSet": {"all": {"$each": [{"$each": "x"}]}}}"""
      json(Update.push(all, Map("a" -> "x"))) shouldBe """{"$push": {"all": {"a": "x"}}}"""
    }
  }
