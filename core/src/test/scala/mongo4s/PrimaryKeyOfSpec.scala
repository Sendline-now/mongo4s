package mongo4s

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import org.bson.BsonString

import mongo4s.bson.FieldNaming

import mongo4s.bson.BsonInstances.given

object PrimaryKeyOfSpec:
  final case class Link(provider: String, providerId: Long, itemType: String, note: String)

final class PrimaryKeyOfSpec extends AnyWordSpec, Matchers:
  import PrimaryKeyOfSpec.Link

  private val link = Link("dst", 42L, "competitor", "n")

  private def json(filter: operations.Filter[Link]): String = filter.toBson(FieldNaming.snakeCase).toJson

  "PrimaryKey.of" should {

    "key on one field, spelled through the collection's naming when it renders" in {
      val pk = PrimaryKey.of[Link, Long](_.providerId)

      pk.key(link) shouldBe 42L
      json(pk.eqFilter(42L)) shouldBe """{"provider_id": 42}"""
      json(pk.inFilter(List(1L, 2L))) shouldBe """{"provider_id": {"$in": [1, 2]}}"""
    }

    "key on two or three fields as a plain tuple" in {
      val two   = PrimaryKey.of[Link, String, Long](_.provider, _.providerId)
      val three = PrimaryKey.of[Link, String, Long, String](_.provider, _.providerId, _.itemType)

      two.key(link) shouldBe ("dst", 42L)
      three.key(link) shouldBe ("dst", 42L, "competitor")
      json(three.eqFilter(("dst", 42L, "competitor"))) shouldBe """{"$and": [{"provider": "dst"}, {"provider_id": 42}, {"item_type": "competitor"}]}"""
      json(two.inFilter(List(("a", 1L), ("b", 2L)))) shouldBe
        """{"$or": [{"$and": [{"provider": "a"}, {"provider_id": 1}]}, {"$and": [{"provider": "b"}, {"provider_id": 2}]}]}"""
    }

    "order and page by the same renamed fields" in {
      val two = PrimaryKey.of[Link, String, Long](_.provider, _.providerId)

      two.keyOrder(descending = true).toBson(FieldNaming.snakeCase).toJson shouldBe """{"provider": -1, "provider_id": -1}"""
      json(two.afterFilter(("a", 1L))) shouldBe """{"$or": [{"provider": {"$gt": "a"}}, {"$and": [{"provider": "a"}, {"provider_id": {"$gt": 1}}]}]}"""
    }

    "be the key of the entity it is applied to" in {
      import PrimaryKey.primaryKeyFilter

      given PrimaryKey[Link, (String, Long)] = PrimaryKey.of(_.provider, _.providerId)

      json(link.primaryKeyFilter) shouldBe """{"$and": [{"provider": "dst"}, {"provider_id": 42}]}"""
    }

    "refuse a selector that is not a field, and a field named twice" in {
      "PrimaryKey.of[PrimaryKeyOfSpec.Link, Int](_.note.length)" shouldNot typeCheck
      an[IllegalArgumentException] should be thrownBy PrimaryKey.of[Link, String, String](_.provider, _.provider)
    }
  }

  "a key definition" should {

    "refuse to name no field, or the same one twice" in {
      an[IllegalArgumentException] should be thrownBy PrimaryKey.make[Link, String](_.provider, Nil, value => KeyFields.one("provider", BsonString(value)))
      an[IllegalArgumentException] should be thrownBy
        PrimaryKey.make[Link, String](_.provider, List("provider", "provider"), value => KeyFields.one("provider", BsonString(value)))
    }

    "refuse to build a filter from values that do not line up with its fields" in {
      val short   = PrimaryKey.make[Link, String](_.provider, List("provider", "providerId"), value => KeyFields.one("provider", BsonString(value)))
      val swapped =
        PrimaryKey.make[Link, String](_.provider, List("a", "b"), value => KeyFields.of("b" -> BsonString(value), "a" -> BsonString(value)))
      val nothing = new KeyRef[Link, String]:
        def fieldNames: List[String]       = Nil
        def fields(key: String): KeyFields = KeyFields.one("provider", BsonString(key))

      List(short, swapped, nothing).foreach { key =>
        an[IllegalArgumentException] should be thrownBy key.eqFilter("x")
        an[IllegalArgumentException] should be thrownBy key.inFilter(List("x", "y"))
        an[IllegalArgumentException] should be thrownBy key.afterFilter("x")
      }
    }
  }

  "a selector" should {

    "have to start from its own parameter" in {
      val fixed = link

      fixed.provider shouldBe "dst"
      "PrimaryKey.of[PrimaryKeyOfSpec.Link, String](_ => fixed.provider)" shouldNot typeCheck
      "Field.of[PrimaryKeyOfSpec.Link](_ => fixed.provider)" shouldNot typeCheck
      "Field.of[PrimaryKeyOfSpec.Link](other => fixed.provider)" shouldNot typeCheck
      "Field.of[PrimaryKeyOfSpec.Link](fixed => fixed.provider)" should compile
    }
  }

  "a key over stored names" should {

    "render exactly as it did, through keyPaths" in {
      val pk = PrimaryKey.single[Link, Long]("providerId")(_.providerId)

      pk.keyPaths shouldBe List(FieldPath.literal("providerId"))
      json(pk.eqFilter(1L)) shouldBe """{"providerId": 1}"""
    }
  }
