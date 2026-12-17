package mongo4s.benchmarks

import java.util.concurrent.TimeUnit

import org.openjdk.jmh.annotations.*
import zio.bson.{BsonDecoder, BsonEncoder}
import zio.schema.codec.BsonSchemaCodec
import zio.schema.{DeriveSchema, Schema}
import org.bson.codecs.{DecoderContext, EncoderContext}

import mongo4s.benchmarks.BsonBytes.*
import mongo4s.bson.direct.WireCodec
import mongo4s.bson.BsonDocumentCodec
import mongo4s.bson.calypso.{CalypsoDecoder, CalypsoEncoder}

import io.circe.generic.auto.given

object OrderCodecBenchmark:

  given CalypsoEncoder[Delivery] = CalypsoEncoder.forProduct4("street", "city", "zip", "country")(d => (d.street, d.city, d.zip, d.country))
  given CalypsoDecoder[Delivery] = CalypsoDecoder.forProduct4("street", "city", "zip", "country")(Delivery.apply)

  given CalypsoEncoder[Item] = CalypsoEncoder.forProduct4("sku", "title", "quantity", "price")(i => (i.sku, i.title, i.quantity, i.price))
  given CalypsoDecoder[Item] = CalypsoDecoder.forProduct4("sku", "title", "quantity", "price")(Item.apply)

  given CalypsoEncoder[Order] =
    CalypsoEncoder.forProduct12("id", "customer", "email", "status", "currency", "total", "paid", "revision", "note", "tags", "delivery", "items")(o =>
      (o.id, o.customer, o.email, o.status, o.currency, o.total, o.paid, o.revision, o.note, o.tags, o.delivery, o.items)
    )
  given CalypsoDecoder[Order] =
    CalypsoDecoder.forProduct12("id", "customer", "email", "status", "currency", "total", "paid", "revision", "note", "tags", "delivery", "items")(Order.apply)

  given Schema[Delivery] = DeriveSchema.gen[Delivery]
  given Schema[Item]     = DeriveSchema.gen[Item]
  given Schema[Order]    = DeriveSchema.gen[Order]

  given BsonEncoder[Order] = BsonSchemaCodec.bsonEncoder(summon[Schema[Order]])
  given BsonDecoder[Order] = BsonSchemaCodec.bsonDecoder(summon[Schema[Order]])

  private def medeiaCodec: BsonDocumentCodec[Order] =
    import mongo4s.bson.medeia.MedeiaInstances.given
    summon[BsonDocumentCodec[Order]]

  private def calypsoCodec: BsonDocumentCodec[Order] =
    import mongo4s.bson.calypso.CalypsoInstances.given
    summon[BsonDocumentCodec[Order]]

  private def zioBsonCodec: BsonDocumentCodec[Order] =
    import mongo4s.bson.ziobson.ZioBsonInstances.given
    summon[BsonDocumentCodec[Order]]

end OrderCodecBenchmark

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(2)
class OrderCodecBenchmark:
  import OrderCodecBenchmark.*

  private val order          = Order.numbered(1)
  private val encoderContext = EncoderContext.builder().build()
  private val decoderContext = DecoderContext.builder().build()

  private val wire    = summon[WireCodec[Order]]
  private val medeia  = medeiaCodec
  private val calypso = calypsoCodec
  private val zioBson = zioBsonCodec

  private val circeEncoder   = mongo4cats.circe.deriveJsonBsonValueEncoder[Order]
  private val circeDecoder   = mongo4cats.circe.deriveJsonBsonValueDecoder[Order]
  private val zioJsonEncoder = mongo4cats.zio.json.deriveJsonBsonValueEncoder[Order]
  private val zioJsonDecoder = mongo4cats.zio.json.deriveJsonBsonValueDecoder[Order]

  private val wireBytes        = wireEncode
  private val handWrittenBytes = handWrittenEncode
  private val medeiaBytes      = medeiaEncode
  private val calypsoBytes     = calypsoEncode
  private val zioBsonBytes     = zioBsonEncode
  private val circeBytes       = circeEncode
  private val zioJsonBytes     = zioJsonEncode

  private val decoded = List(wireDecode, handWrittenDecode, medeiaDecode, calypsoDecode, zioBsonDecode, circeDecode, zioJsonDecode)
  require(decoded.forall(_ == order), "a codec does not round-trip the order")

  @Benchmark def wireEncode: Array[Byte] = toBytes(writer => wire.encode(writer, order))
  @Benchmark def wireDecode: Order       = wire.decode(readerOf(wireBytes))

  @Benchmark def handWrittenEncode: Array[Byte] = toBytes(writer => Order.HandWritten.encode(writer, order, encoderContext))
  @Benchmark def handWrittenDecode: Order       = Order.HandWritten.decode(readerOf(handWrittenBytes), decoderContext)

  @Benchmark def medeiaEncode: Array[Byte] = viaDocument(medeia, order)
  @Benchmark def medeiaDecode: Order       = fromDocument(medeia, medeiaBytes)

  @Benchmark def calypsoEncode: Array[Byte] = viaDocument(calypso, order)
  @Benchmark def calypsoDecode: Order       = fromDocument(calypso, calypsoBytes)

  @Benchmark def zioBsonEncode: Array[Byte] = viaDocument(zioBson, order)
  @Benchmark def zioBsonDecode: Order       = fromDocument(zioBson, zioBsonBytes)

  @Benchmark def circeEncode: Array[Byte] = viaBsonValue(circeEncoder.encode, order)
  @Benchmark def circeDecode: Order       = fromBsonValue(circeDecoder.decode, circeBytes)

  @Benchmark def zioJsonEncode: Array[Byte] = viaBsonValue(zioJsonEncoder.encode, order)
  @Benchmark def zioJsonDecode: Order       = fromBsonValue(zioJsonDecoder.decode, zioJsonBytes)
