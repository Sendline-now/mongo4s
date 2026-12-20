package mongo4s.bson.direct

import java.nio.ByteBuffer

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import org.bson.io.{BasicOutputBuffer, ByteBufferBsonInput}
import org.bson.{BsonBinaryReader, BsonBinaryWriter, BsonDocument, BsonDocumentReader, BsonWriter, ByteBufNIO}

object FieldLookupSpec:

  final case class Parcel(
      id: String,
      weight: Int,
      fragile: Boolean,
      note: Option[String],
      @notStored draft: Boolean = false,
      zone: String,
  ) derives WireCodec

  val parcel: Parcel = Parcel("p-1", 12, fragile = true, Some("ring twice"), draft = false, "north")

final class FieldLookupSpec extends AnyWordSpec, Matchers:
  import FieldLookupSpec.*

  private def decode(json: String): Parcel = WireCodec[Parcel].decode(BsonDocumentReader(BsonDocument.parse(json)))

  private def decodeWritten(write: BsonWriter => Unit): Parcel =
    val buffer = BasicOutputBuffer()
    val writer = BsonBinaryWriter(buffer)
    writer.writeStartDocument()
    write(writer)
    writer.writeEndDocument()
    writer.flush()
    WireCodec[Parcel].decode(BsonBinaryReader(ByteBufferBsonInput(ByteBufNIO(ByteBuffer.wrap(buffer.toByteArray)))))
  end decodeWritten

  "a derived codec" should {

    "read the fields in the order it writes them" in {
      decode("""{"id": "p-1", "weight": 12, "fragile": true, "note": "ring twice", "zone": "north"}""") shouldBe parcel
    }

    "read the fields in any other order" in {
      decode("""{"zone": "north", "note": "ring twice", "id": "p-1", "fragile": true, "weight": 12}""") shouldBe parcel
      decode("""{"weight": 12, "id": "p-1", "zone": "north", "fragile": true, "note": "ring twice"}""") shouldBe parcel
    }

    "skip what the case class does not have, wherever it stands" in {
      decode(
        """{"_id": 7, "id": "p-1", "weight": 12, "added": {"weight": 99}, "fragile": true, "note": "ring twice", "zone": "north", "last": [1, 2]}"""
      ) shouldBe parcel
    }

    "carry on in order after a field that was left out" in {
      decode("""{"id": "p-1", "weight": 12, "fragile": true, "zone": "north"}""") shouldBe parcel.copy(note = None)
    }

    "not read a field marked @notStored, though the document has one by that name" in {
      decode("""{"id": "p-1", "weight": 12, "fragile": true, "note": "ring twice", "draft": true, "zone": "north"}""") shouldBe parcel
    }

    "take the last value of a field the document repeats" in {
      val repeated = decodeWritten { writer =>
        writer.writeString("id", "p-0")
        writer.writeString("id", "p-1")
        writer.writeInt32("weight", 12)
        writer.writeBoolean("fragile", true)
        writer.writeString("zone", "south")
        writer.writeInt32("weight", 13)
        writer.writeString("zone", "north")
      }

      repeated shouldBe parcel.copy(weight = 13, note = None)
    }
  }

  "FieldLookup" should {

    "find each of many names from any expected position, and none that is not among them" in {
      val labels = (0 until 300).map(n => s"field$n").toArray ++ Array("Aa", "BB", "AaAa", "BBBB", "AaBB", "BBAa")
      val lookup = FieldLookup(labels, new Array[Boolean](labels.length))

      "Aa".hashCode shouldBe "BB".hashCode

      labels.indices.foreach { index =>
        lookup.indexOf(labels(index), index) shouldBe index
        lookup.indexOf(labels(index), 0) shouldBe index
        lookup.indexOf(labels(index), labels.length) shouldBe index
        lookup.indexOf(String(labels(index).toCharArray), (index + 7) % labels.length) shouldBe index
      }

      lookup.indexOf("field300", 0) shouldBe -1
      lookup.indexOf("", 3) shouldBe -1
      lookup.indexOf("AaB", labels.length) shouldBe -1
    }

    "leave out the names that are not stored" in {
      val lookup = FieldLookup(Array("a", "b", "c", "d"), Array(false, true, false, true))

      lookup.indexOf("a", 0) shouldBe 0
      lookup.indexOf("b", 1) shouldBe -1
      lookup.indexOf("c", 1) shouldBe 2
      lookup.indexOf("d", 3) shouldBe -1
      lookup.indexOf("c", 4) shouldBe 2
    }

    "give the last index of a name that stands twice, as the map it replaces did" in {
      val lookup = FieldLookup(Array("a", "b", "a"), new Array[Boolean](3))

      lookup.indexOf("a", 0) shouldBe 2
      lookup.indexOf("a", 2) shouldBe 2
      lookup.indexOf("b", 1) shouldBe 1
    }

    "hold no names at all" in {
      FieldLookup(Array.empty, Array.empty).indexOf("a", 0) shouldBe -1
    }
  }
