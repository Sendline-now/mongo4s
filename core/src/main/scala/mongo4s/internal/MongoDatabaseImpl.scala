package mongo4s.internal

import java.util.concurrent.TimeUnit

import scala.reflect.ClassTag
import scala.concurrent.duration.FiniteDuration

import org.bson.BsonDocument
import com.mongodb.{ReadConcern, ReadPreference, WriteConcern}
import com.mongodb.client.model.{Collation, CreateViewOptions}
import com.mongodb.reactivestreams.client.{ChangeStreamPublisher, ClientSession, MongoDatabase as RSMongoDatabase}

import mongo4s.bson.direct.WireCodec
import mongo4s.queries.AggregateQuery
import mongo4s.operations.{CreateCollectionOptions, Stage, TimeLimit}
import mongo4s.changestream.{ChangeEvent, WatchOptions}
import mongo4s.{Effect, MongoCollection, MongoDatabase, RsBridge, Streamable}
import mongo4s.bson.{BsonDocumentCodec, BsonDocumentDecoder, DecodeResult, FieldNaming}

import scala.jdk.CollectionConverters.given

private[mongo4s] final class MongoDatabaseImpl[F[*], S[*]](
    val underlying: RSMongoDatabase,
)(using F: Effect[F], rs: RsBridge[F, S])
    extends MongoDatabase[F, S]:

  def name: String = underlying.getName

  def withReadConcern(concern: ReadConcern): MongoDatabase[F, S] =
    MongoDatabaseImpl(underlying.withReadConcern(concern))

  def withWriteConcern(concern: WriteConcern): MongoDatabase[F, S] =
    MongoDatabaseImpl(underlying.withWriteConcern(concern))

  def withReadPreference(preference: ReadPreference): MongoDatabase[F, S] =
    MongoDatabaseImpl(underlying.withReadPreference(preference))

  override def withTimeout(timeout: FiniteDuration): MongoDatabase[F, S] =
    MongoDatabaseImpl(underlying.withTimeout(TimeLimit.orUnlimited(timeout, "withTimeout").toMillis, TimeUnit.MILLISECONDS))

  def getCollection[A](
      collectionName: String,
      naming: FieldNaming,
  )(using codec: BsonDocumentCodec[A]): F[MongoCollection[F, S, A]] =
    F.delay(
      MongoCollectionImpl(
        underlying.getCollection(collectionName, classOf[BsonDocument]),
        naming,
        codec
      )
    )

  def getDirectCollection[A](collectionName: String)(using
      codec: WireCodec[A],
      tag: ClassTag[A],
  ): F[MongoCollection[F, S, A]] =
    F.delay(
      DirectMongoCollectionImpl(
        underlying.getCollection(collectionName, classOf[BsonDocument]),
        codec.fieldNaming,
      )
    )

  def listCollectionNames(using session: Option[ClientSession])(using Streamable[S, String]): S[String] =
    def publisher = session match
      case Some(s) => underlying.listCollectionNames(s)
      case None    => underlying.listCollectionNames()

    rs.stream(TransactionScope.within(publisher))
  end listCollectionNames

  def listCollections(using session: Option[ClientSession])(using Streamable[S, BsonDocument]): S[BsonDocument] =
    def publisher = session match
      case Some(s) => underlying.listCollections(s, classOf[BsonDocument])
      case None    => underlying.listCollections(classOf[BsonDocument])

    rs.stream(TransactionScope.within(publisher))
  end listCollections

  def createCollection(name: String, options: CreateCollectionOptions)(using
      session: Option[ClientSession],
  ): F[Unit] =
    F.suspend {
      val driverOptions = options.toDriver

      val publisher = session match
        case Some(s) => underlying.createCollection(s, name, driverOptions)
        case None    => underlying.createCollection(name, driverOptions)

      rs.unit(TransactionScope.within(publisher))
    }

  override def createView[A](viewName: String, on: MongoCollection[F, S, A], pipeline: Seq[Stage[A]], collation: Option[Collation])(using
      session: Option[ClientSession],
  ): F[Unit] =
    F.suspend {
      val source  = on.underlying.getNamespace
      val stages  = pipeline.map(_.toBson(on.naming)).asJava
      val options = CreateViewOptions()

      require(source.getDatabaseName == name, s"a view reads a collection of its own database, $name, and ${source.getFullName} is in another")
      collation.foreach(options.collation)

      val publisher = session match
        case Some(s) => underlying.createView(s, viewName, source.getCollectionName, stages, options)
        case None    => underlying.createView(viewName, source.getCollectionName, stages, options)

      rs.unit(TransactionScope.within(publisher))
    }

  override def aggregate[B](pipeline: Seq[Stage[?]], naming: FieldNaming)(using
      session: Option[ClientSession],
  )(using decoder: BsonDocumentDecoder[B]): AggregateQuery[F, S, B] =
    AggregateQueryImpl(
      documents = {
        case (Some(s), stages) => underlying.aggregate(s, stages, classOf[BsonDocument])
        case (None, stages)    => underlying.aggregate(stages, classOf[BsonDocument])
      },
      typed = None,
      decoder = decoder,
      pipeline = pipeline,
      naming = naming,
      session = session,
    )

  def runCommand(command: BsonDocument)(using session: Option[ClientSession]): F[BsonDocument] =
    F.suspend {
      val publisher = session match
        case Some(s) => underlying.runCommand(s, command, classOf[BsonDocument])
        case None    => underlying.runCommand(command, classOf[BsonDocument])

      rs.one(TransactionScope.within(publisher))
    }

  def drop(using session: Option[ClientSession]): F[Unit] =
    F.suspend {
      val publisher = session match
        case Some(s) => underlying.drop(s)
        case None    => underlying.drop()

      rs.unit(TransactionScope.within(publisher))
    }

  def dropCollection(collectionName: String)(using
      session: Option[ClientSession],
  ): F[Unit] =
    F.suspend {
      val collection = underlying.getCollection(collectionName, classOf[BsonDocument])

      val publisher = session match
        case Some(s) => collection.drop(s)
        case None    => collection.drop()

      rs.unit(TransactionScope.within(publisher))
    }

  def watch(options: WatchOptions[BsonDocument])(using
      session: Option[ClientSession]
  )(using Streamable[S, ChangeEvent[BsonDocument]]): S[ChangeEvent[BsonDocument]] =
    rs.liveStream(
      DecodingPublisher(
        changeStreamPublisher(options),
        doc => ChangeEvent.fromDriver(doc, Right(_)),
      )
    )

  def watchAs[A](options: WatchOptions[A])(using
      session: Option[ClientSession],
  )(using
      decoder: BsonDocumentDecoder[A],
  )(using
      Streamable[S, ChangeEvent[A]],
  ): S[ChangeEvent[A]] =
    rs.liveStream(
      DecodingPublisher(
        changeStreamPublisher(options),
        doc => ChangeEvent.fromDriver(doc, decoder.decodeDocument),
      )
    )

  def watchAsAttempting[A](options: WatchOptions[A])(using
      session: Option[ClientSession],
  )(using
      decoder: BsonDocumentDecoder[A],
  )(using
      Streamable[S, ChangeEvent[DecodeResult[A]]],
  ): S[ChangeEvent[DecodeResult[A]]] =
    rs.liveStream(
      DecodingPublisher(
        changeStreamPublisher(options),
        doc => ChangeEvent.attempting(doc, decoder.decodeDocument),
      )
    )

  private def changeStreamPublisher[E](options: WatchOptions[E])(using
      session: Option[ClientSession],
  ): ChangeStreamPublisher[BsonDocument] =
    val stages = options.stages.map(_.toBson(FieldNaming.identity)).toList

    val base =
      if stages.isEmpty
      then
        session match
          case Some(s) => underlying.watch(s, classOf[BsonDocument])
          case None    => underlying.watch(classOf[BsonDocument])
      else
        session match
          case Some(s) => underlying.watch(s, stages.asJava, classOf[BsonDocument])
          case None    => underlying.watch(stages.asJava, classOf[BsonDocument])

    ChangeStreamSupport.configure(base, options)
  end changeStreamPublisher
