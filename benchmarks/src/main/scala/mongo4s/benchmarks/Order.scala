package mongo4s.benchmarks

import zio.json.JsonCodec
import io.circe.Codec as CirceCodec
import org.bson.codecs.{Codec, DecoderContext, EncoderContext}
import org.bson.{BsonReader, BsonType, BsonWriter}

import mongo4s.bson.direct.WireCodec
import mongo4s.bson.medeia.MedeiaDocumentCodec

final case class Delivery(street: String, city: String, zip: String, country: String) derives MedeiaDocumentCodec, JsonCodec, CirceCodec.AsObject, WireCodec

final case class Item(sku: String, title: String, quantity: Int, price: Double) derives MedeiaDocumentCodec, JsonCodec, CirceCodec.AsObject, WireCodec

final case class Order(
    id: String,
    customer: String,
    email: String,
    status: String,
    currency: String,
    total: Double,
    paid: Boolean,
    revision: Int,
    note: Option[String],
    tags: List[String],
    delivery: Delivery,
    items: List[Item],
) derives MedeiaDocumentCodec, JsonCodec, CirceCodec.AsObject, WireCodec

object Order:

  def numbered(n: Int): Order =
    Order(
      id = s"order-$n",
      customer = s"customer-${n % 100}",
      email = s"customer-${n % 100}@example.com",
      status = "paid",
      currency = "EUR",
      total = 249.5 + n,
      paid = true,
      revision = n % 10,
      note = Some("Leave the parcel at the reception"),
      tags = List("web", "gift"),
      delivery = Delivery("12 High Street", "Amsterdam", "1011 AB", "NL"),
      items = List.tabulate(10)(i => Item(s"sku-$i", s"Product number $i", i + 1, 9.95 + i)),
    )

  object HandWritten extends Codec[Order]:

    def getEncoderClass: Class[Order] = classOf[Order]

    def encode(writer: BsonWriter, order: Order, context: EncoderContext): Unit =
      writer.writeStartDocument()
      writer.writeString("id", order.id)
      writer.writeString("customer", order.customer)
      writer.writeString("email", order.email)
      writer.writeString("status", order.status)
      writer.writeString("currency", order.currency)
      writer.writeDouble("total", order.total)
      writer.writeBoolean("paid", order.paid)
      writer.writeInt32("revision", order.revision)
      order.note.foreach(writer.writeString("note", _))
      writer.writeStartArray("tags")
      order.tags.foreach(writer.writeString)
      writer.writeEndArray()
      writer.writeStartDocument("delivery")
      writer.writeString("street", order.delivery.street)
      writer.writeString("city", order.delivery.city)
      writer.writeString("zip", order.delivery.zip)
      writer.writeString("country", order.delivery.country)
      writer.writeEndDocument()
      writer.writeStartArray("items")
      order.items.foreach { item =>
        writer.writeStartDocument()
        writer.writeString("sku", item.sku)
        writer.writeString("title", item.title)
        writer.writeInt32("quantity", item.quantity)
        writer.writeDouble("price", item.price)
        writer.writeEndDocument()
      }
      writer.writeEndArray()
      writer.writeEndDocument()
    end encode

    def decode(reader: BsonReader, context: DecoderContext): Order =
      var id       = ""
      var customer = ""
      var email    = ""
      var status   = ""
      var currency = ""
      var total    = 0.0
      var paid     = false
      var revision = 0
      var note     = Option.empty[String]
      var tags     = List.empty[String]
      var delivery = Delivery("", "", "", "")
      var items    = List.empty[Item]
      eachField(reader) {
        case "id"       => id = reader.readString()
        case "customer" => customer = reader.readString()
        case "email"    => email = reader.readString()
        case "status"   => status = reader.readString()
        case "currency" => currency = reader.readString()
        case "total"    => total = reader.readDouble()
        case "paid"     => paid = reader.readBoolean()
        case "revision" => revision = reader.readInt32()
        case "note"     => note = Some(reader.readString())
        case "tags"     => tags = list(reader)(reader.readString())
        case "delivery" => delivery = readDelivery(reader)
        case "items"    => items = list(reader)(readItem(reader))
        case _          => reader.skipValue()
      }
      Order(id, customer, email, status, currency, total, paid, revision, note, tags, delivery, items)
    end decode

    private def readDelivery(reader: BsonReader): Delivery =
      var street  = ""
      var city    = ""
      var zip     = ""
      var country = ""
      eachField(reader) {
        case "street"  => street = reader.readString()
        case "city"    => city = reader.readString()
        case "zip"     => zip = reader.readString()
        case "country" => country = reader.readString()
        case _         => reader.skipValue()
      }
      Delivery(street, city, zip, country)
    end readDelivery

    private def readItem(reader: BsonReader): Item =
      var sku      = ""
      var title    = ""
      var quantity = 0
      var price    = 0.0
      eachField(reader) {
        case "sku"      => sku = reader.readString()
        case "title"    => title = reader.readString()
        case "quantity" => quantity = reader.readInt32()
        case "price"    => price = reader.readDouble()
        case _          => reader.skipValue()
      }
      Item(sku, title, quantity, price)
    end readItem

    private inline def eachField(reader: BsonReader)(inline read: String => Unit): Unit =
      reader.readStartDocument()
      while reader.readBsonType() != BsonType.END_OF_DOCUMENT do read(reader.readName())
      reader.readEndDocument()

    private inline def list[A](reader: BsonReader)(inline element: A): List[A] =
      val builder = List.newBuilder[A]
      reader.readStartArray()
      while reader.readBsonType() != BsonType.END_OF_DOCUMENT do builder += element
      reader.readEndArray()
      builder.result()

  end HandWritten

end Order
