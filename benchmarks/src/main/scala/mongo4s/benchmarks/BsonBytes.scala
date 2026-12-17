package mongo4s.benchmarks

import java.nio.ByteBuffer

import com.mongodb.MongoClientSettings
import org.bson.io.{BasicOutputBuffer, ByteBufferBsonInput}
import org.bson.{BsonBinaryReader, BsonBinaryWriter, BsonReader, BsonWriter, ByteBufNIO}
import org.bson.codecs.{BsonDocumentCodec as DriverBsonDocumentCodec, Codec, DecoderContext, EncoderContext}

import mongo4cats.bson.Document as M4CDocument
import mongo4cats.bson.BsonValue as M4CBsonValue
import mongo4cats.codecs.{BsonValueCodecProvider, DocumentCodecProvider}

import mongo4s.bson.BsonDocumentCodec

object BsonBytes:

  private val driverDocCodec = DriverBsonDocumentCodec()
  private val encoderContext = EncoderContext.builder().build()
  private val decoderContext = DecoderContext.builder().build()

  private val defaultRegistry = MongoClientSettings.getDefaultCodecRegistry

  private val bsonValueCodec: Codec[M4CBsonValue] = BsonValueCodecProvider.get(classOf[M4CBsonValue], defaultRegistry)
  private val documentCodec: Codec[M4CDocument]   = DocumentCodecProvider.get(classOf[M4CDocument], defaultRegistry)

  def toBytes(write: BsonWriter => Unit): Array[Byte] =
    val buffer = BasicOutputBuffer()
    val writer = BsonBinaryWriter(buffer)
    write(writer)
    writer.flush()
    buffer.toByteArray

  def readerOf(bytes: Array[Byte]): BsonReader =
    BsonBinaryReader(ByteBufferBsonInput(ByteBufNIO(ByteBuffer.wrap(bytes))))

  def viaDocument[A](codec: BsonDocumentCodec[A], value: A): Array[Byte] =
    toBytes(writer => driverDocCodec.encode(writer, codec.encodeDocument(value), encoderContext))

  def fromDocument[A](codec: BsonDocumentCodec[A], bytes: Array[Byte]): A =
    codec.decodeDocument(driverDocCodec.decode(readerOf(bytes), decoderContext)) match
      case Right(value) => value
      case Left(error)  => throw error.toThrowable

  def viaBsonValue[A](encode: A => M4CBsonValue, value: A): Array[Byte] =
    toBytes(writer => bsonValueCodec.encode(writer, encode(value), encoderContext))

  def fromBsonValue[A](decode: M4CBsonValue => Either[?, A], bytes: Array[Byte]): A =
    decode(M4CBsonValue.document(documentCodec.decode(readerOf(bytes), decoderContext))) match
      case Right(value) => value
      case Left(error)  => throw IllegalStateException(error.toString)

end BsonBytes
