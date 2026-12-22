package mongo4s.benchmarks

import java.util.UUID
import java.time.{Instant, LocalDate}

import scala.reflect.ClassTag

import io.circe.Codec
import org.bson.types.ObjectId
import com.mongodb.MongoClientSettings
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.bson.codecs.configuration.CodecRegistries
import org.bson.codecs.{DecoderContext, EncoderContext}
import org.bson.{BsonDocument, BsonDocumentReader, BsonDocumentWriter, BsonInt64, BsonString}
import io.circe.derivation.{renaming, Configuration, ConfiguredCodec, ConfiguredEnumCodec}

import mongo4s.Field
import mongo4s.bson.{BsonEncoder, BsonError, FieldNaming}
import mongo4s.bson.direct.{ScalarWireCodec, WireCodec, WireCodecConfig}
import mongo4cats.codecs.MongoCodecProvider
import mongo4cats.circe.deriveCirceCodecProvider

object Mongo4catsFormatSpec:

  object Before:
    import mongo4cats.circe.given

    enum Role derives Codec.AsObject:
      case Admin, Guest

    sealed trait Payment derives Codec.AsObject
    final case class Card(last4: String)    extends Payment
    final case class Cash(currency: String) extends Payment

    final case class Address(city: String, zip: Option[String]) derives Codec.AsObject

    final case class Account(
        _id: ObjectId,
        name: String,
        visits: Long,
        balance: BigDecimal,
        ratio: Double,
        token: UUID,
        createdAt: Instant,
        birthday: LocalDate,
        nickname: Option[String],
        address: Address,
        tags: List[String],
        scores: Map[String, Int],
        role: Role,
        payment: Payment,
    ) derives Codec.AsObject

    given MongoCodecProvider[Account] = deriveCirceCodecProvider[Account]
  end Before

  object After:
    given WireCodecConfig            = WireCodecConfig.Default.withWrappedCases(true)
    given ScalarWireCodec[UUID]      = ScalarWireCodec.uuidAsBinary
    given BsonEncoder[UUID]          = ScalarWireCodec.uuidAsBinary.toBsonEncoder
    given ScalarWireCodec[LocalDate] = ScalarWireCodec.localDateAsDate()

    enum Role derives WireCodec:
      case Admin, Guest

    sealed trait Payment derives WireCodec
    final case class Card(last4: String)    extends Payment
    final case class Cash(currency: String) extends Payment

    final case class Address(city: String, zip: Option[String]) derives WireCodec

    final case class Account(
        _id: ObjectId,
        name: String,
        visits: Long,
        balance: BigDecimal,
        ratio: Double,
        token: UUID,
        createdAt: Instant,
        birthday: LocalDate,
        nickname: Option[String],
        address: Address,
        tags: List[String],
        scores: Map[String, Int],
        role: Role,
        payment: Payment,
    ) derives WireCodec
  end After

  object WithNulls:
    given WireCodecConfig = WireCodecConfig.Default.withOmitNoneFields(false)

    final case class Address(city: String, zip: Option[String]) derives WireCodec

  object ConfiguredBefore:
    given Configuration = Configuration.default.withSnakeCaseMemberNames.withDiscriminator("type").withDefaults

    sealed trait Shape derives ConfiguredCodec
    final case class Circle(radiusCm: Int) extends Shape

    final case class Profile(userID: String, firstName: String, shape: Shape, level: Int = 1) derives ConfiguredCodec

    given MongoCodecProvider[Profile] = deriveCirceCodecProvider[Profile]

  object ConfiguredAfter:
    given WireCodecConfig = WireCodecConfig.Default
      .withFieldNaming(name => renaming.snakeCase(name))
      .withDiscriminatorField("type")
      .withDecodeMissingAsDefault(true)

    sealed trait Shape derives WireCodec
    final case class Circle(radiusCm: Int) extends Shape

    final case class Profile(userID: String, firstName: String, shape: Shape, level: Int = 1) derives WireCodec

  object OwnSnakeCase:
    given WireCodecConfig = WireCodecConfig.SnakeCase

    final case class Profile(userID: String) derives WireCodec

  object StringEnumBefore:
    given Configuration = Configuration.default

    enum Role derives ConfiguredEnumCodec:
      case Admin, Guest

    final case class Member(role: Role) derives Codec.AsObject

    given MongoCodecProvider[Member] = deriveCirceCodecProvider[Member]

  object StringEnumAfter:
    given WireCodecConfig = WireCodecConfig.Default.withEncodeEmptyCasesAsString(true)

    enum Role derives WireCodec:
      case Admin, Guest

    final case class Member(role: Role) derives WireCodec

  object Defaults:
    final case class Session(token: UUID, startedAt: Instant) derives WireCodec

  object WithoutTheEncoder:
    given ScalarWireCodec[UUID] = ScalarWireCodec.uuidAsBinary

    final case class Session(token: UUID) derives WireCodec

    val byToken = Field.of[Session, UUID](_.token).equalTo(account.token)

  object WithTheEncoder:
    import After.given

    val byToken = Field.of[After.Account, UUID](_.token).equalTo(account.token)

  object WithoutTheImport:
    final case class Session(token: UUID, startedAt: Instant) derives Codec.AsObject

    given MongoCodecProvider[Session] = deriveCirceCodecProvider[Session]

  val account = Before.Account(
    _id = ObjectId("6b2a91d14924b62d8b8f9b74"),
    name = "Alice",
    visits = 3,
    balance = BigDecimal("12.50"),
    ratio = 2,
    token = UUID.fromString("7c261f9b-ee7c-404e-a07f-9fa4190cf3f8"),
    createdAt = Instant.parse("2026-12-22T10:11:12.123Z"),
    birthday = LocalDate.parse("1990-02-03"),
    nickname = None,
    address = Before.Address("Riga", None),
    tags = List("a", "b"),
    scores = Map("x" -> 1),
    role = Before.Role.Admin,
    payment = Before.Card("1234"),
  )

  def writtenByMongo4cats[A](value: A)(using provider: MongoCodecProvider[A], tag: ClassTag[A]): BsonDocument =
    val document = BsonDocument()
    driverCodec[A].encode(BsonDocumentWriter(document), value, EncoderContext.builder().build())
    document

  def readByMongo4cats[A](document: BsonDocument)(using provider: MongoCodecProvider[A], tag: ClassTag[A]): A =
    val reader = BsonDocumentReader(document)
    reader.readBsonType(): Unit
    driverCodec[A].decode(reader, DecoderContext.builder().build())

  def writtenByMongo4s[A](value: A)(using codec: WireCodec[A]): BsonDocument =
    val document = BsonDocument()
    codec.encode(BsonDocumentWriter(document), value)
    document

  def readByMongo4s[A](document: BsonDocument)(using codec: WireCodec[A]): A =
    codec.decode(BsonDocumentReader(document))

  private def driverCodec[A](using provider: MongoCodecProvider[A], tag: ClassTag[A]) =
    CodecRegistries
      .fromRegistries(CodecRegistries.fromProviders(provider.get), MongoClientSettings.getDefaultCodecRegistry)
      .get(tag.runtimeClass.asInstanceOf[Class[A]])

end Mongo4catsFormatSpec

final class Mongo4catsFormatSpec extends AnyWordSpec, Matchers:

  import Mongo4catsFormatSpec.*

  "a WireCodec set up as the migration guide says" should {

    "read what mongo4cats wrote through circe" in {
      val moved = readByMongo4s[After.Account](writtenByMongo4cats(account))

      moved.token shouldBe account.token
      moved.visits shouldBe account.visits
      moved.balance shouldBe account.balance
      moved.createdAt shouldBe account.createdAt
      moved.birthday shouldBe account.birthday
      moved.nickname shouldBe None
      moved.address shouldBe After.Address("Riga", None)
      moved.role shouldBe After.Role.Admin
      moved.payment shouldBe After.Card("1234")
    }

    "write documents that mongo4cats still reads, so both can run at once" in {
      val moved = readByMongo4s[After.Account](writtenByMongo4cats(account))

      readByMongo4cats[Before.Account](writtenByMongo4s(moved)) shouldBe account
    }

    "differ from circe only in leaving None out and in storing a small Long as a Long" in {
      val before = writtenByMongo4cats(account)
      val after  = writtenByMongo4s(readByMongo4s[After.Account](before))

      before.remove("nickname"): Unit
      before.getDocument("address").remove("zip"): Unit
      before.put("visits", BsonInt64(3)): Unit

      after shouldBe before
    }

    "keep the nulls when asked to" in {
      writtenByMongo4s(WithNulls.Address("Riga", None)).toJson shouldBe """{"city": "Riga", "zip": null}"""
    }

    "follow circe's snake case, discriminator and defaults" in {
      val before = ConfiguredBefore.Profile("1", "Alice", ConfiguredBefore.Circle(5))
      val after  = ConfiguredAfter.Profile("1", "Alice", ConfiguredAfter.Circle(5))
      val stored = writtenByMongo4cats(before)

      stored.keySet should contain("user_id")
      readByMongo4s[ConfiguredAfter.Profile](stored) shouldBe after
      readByMongo4cats[ConfiguredBefore.Profile](writtenByMongo4s(after)) shouldBe before

      stored.remove("level"): Unit
      readByMongo4s[ConfiguredAfter.Profile](stored) shouldBe after
    }

    "read an enum that circe stored as a string" in {
      val stored = writtenByMongo4cats(StringEnumBefore.Member(StringEnumBefore.Role.Guest))

      stored.toJson shouldBe """{"role": "Guest"}"""
      readByMongo4s[StringEnumAfter.Member](stored) shouldBe StringEnumAfter.Member(StringEnumAfter.Role.Guest)
      writtenByMongo4s(StringEnumAfter.Member(StringEnumAfter.Role.Guest)) shouldBe stored
    }
  }

  "the defaults" should {

    "read a binary UUID but write a string, which is why the guide sets it" in {
      val session = Defaults.Session(account.token, account.createdAt)
      val stored  = writtenByMongo4cats(account)

      readByMongo4s[Defaults.Session](BsonDocument("token", stored.get("token")).append("startedAt", stored.get("createdAt"))) shouldBe session
      writtenByMongo4s(session).get("token").isString shouldBe true
    }

    "send a string from a filter until BsonEncoder[UUID] is given too" in {
      writtenByMongo4s(WithoutTheEncoder.Session(account.token)).get("token").isBinary shouldBe true
      WithoutTheEncoder.byToken.toBson(FieldNaming.identity).toJson should include(account.token.toString)
      WithTheEncoder.byToken.toBson(FieldNaming.identity).toJson should include("$binary")
    }

    "spell an acronym in snake case differently from circe" in {
      writtenByMongo4s(OwnSnakeCase.Profile("1")).toJson shouldBe """{"user_i_d": "1"}"""
      a[BsonError.DecodingFailure] should be thrownBy readByMongo4s[OwnSnakeCase.Profile](BsonDocument("user_id", BsonString("1")))
    }

    "not match a circe model derived without mongo4cats.circe in scope, which stores strings" in {
      val stored = writtenByMongo4cats(WithoutTheImport.Session(account.token, account.createdAt))

      stored.get("token").isString shouldBe true
      stored.get("startedAt").isString shouldBe true
    }
  }
