package mongo4s.repositories

import java.util.concurrent.atomic.AtomicReference

import com.mongodb.{ReadConcern, WriteConcern}
import org.bson.{BsonDocument, BsonString, BsonTimestamp}

import mongo4s.operations.*
import mongo4s.changestream.{ChangeEvent, WatchOptions}
import mongo4s.bson.{BsonDocumentCodec, BsonError, BsonField}
import mongo4s.{Effect, Field, MongoCollection, MongoDatabase, MongoError, RsBridge, Streamable}

trait WatchPositions[F[*], S[*]]:
  def begin(name: String): F[WatchPosition]
  def current(name: String): F[Option[WatchPosition]]
  def save(name: String, position: WatchPosition): F[Unit]
  def clear(name: String): F[Boolean]

  def follow[A, E](name: String, options: WatchOptions[A] = WatchOptions.default[A], saveEvery: Int = 1)(
      open: WatchOptions[A] => S[ChangeEvent[E]]
  )(handle: ChangeEvent[E] => F[Unit])(using F: Effect[F], rs: RsBridge[F, S], streamable: Streamable[S, ChangeEvent[E]]): F[Unit] =
    if saveEvery < 1
    then F.raiseError(IllegalArgumentException(s"a position is saved after at least one event, got saveEvery $saveEvery"))
    else
      F.suspend {
        val unsaved = AtomicReference[Option[(WatchPosition, Int)]](None)

        val saving = F.suspend {
          unsaved.get match
            case Some((position, _)) => F.map(save(name, position))(_ => unsaved.set(None))
            case None                => F.unit
        }

        def handling(event: ChangeEvent[E]): F[Unit] =
          F.flatMap(handle(event)) { _ =>
            val handled = unsaved.get.fold(0)(_._2) + 1
            unsaved.set(Some((WatchPosition.After(event.resumeToken), handled)))

            Effect.whenA(handled >= saveEvery)(saving)
          }

        F.flatMap(startOf(name, ignoringOwn(options))) { start =>
          val events = rs.foldChunks(open(start), 1, ())((_, chunk) => Effect.traverse_(chunk)(handling))
          F.guarantee(events)(saving)
        }
      }

  protected def ignoringOwn[A](options: WatchOptions[A]): WatchOptions[A] = options

  private def startOf[A](name: String, options: WatchOptions[A])(using F: Effect[F]): F[WatchOptions[A]] =
    val chosen = options.resumeAfter.isDefined || options.startAfter.isDefined || options.startAtOperationTime.isDefined

    if chosen
    then F.map(current(name))(_.fold(options)(_.startOf(options)))
    else F.map(begin(name))(_.startOf(options))

enum WatchPosition:
  case After(token: BsonDocument)
  case At(time: BsonTimestamp)

  def startOf[A](options: WatchOptions[A]): WatchOptions[A] =
    this match
      case After(token) => options.startingAfter(token)
      case At(time)     => options.startingAt(time)

final case class SavedPosition(name: String, position: WatchPosition)

object SavedPosition:
  val TokenField: String = "token"
  val TimeField: String  = "time"

  given codec: BsonDocumentCodec[SavedPosition] =
    BsonDocumentCodec.make(
      saved =>
        val document = BsonDocument(BsonField.Id, BsonString(saved.name))

        saved.position match
          case WatchPosition.After(token) => document.append(TokenField, token)
          case WatchPosition.At(time)     => document.append(TimeField, time)
      ,
      document =>
        (Option(document.get(BsonField.Id)), Option(document.get(TokenField)), Option(document.get(TimeField))) match
          case (Some(name), Some(token), _) if name.isString && token.isDocument   =>
            Right(SavedPosition(name.asString.getValue, WatchPosition.After(token.asDocument)))
          case (Some(name), None, Some(time)) if name.isString && time.isTimestamp =>
            Right(SavedPosition(name.asString.getValue, WatchPosition.At(time.asTimestamp)))
          case (None, _, _)                                                        => Left(BsonError.MissingField(BsonField.Id))
          case _                                                                   =>
            Left(BsonError.InvalidValue(s"a position is a string name with a token document or a timestamp, got ${document.toJson}")),
    )

open class MongoWatchPositions[F[*], S[*]](protected val collection: MongoCollection[F, S, SavedPosition])(using F: Effect[F]) extends WatchPositions[F, S]:

  private val nameField = Field.stored[SavedPosition, String](BsonField.Id)

  override protected def ignoringOwn[A](options: WatchOptions[A]): WatchOptions[A] =
    val namespace = collection.underlying.getNamespace
    options.withoutCollection(namespace.getDatabaseName, namespace.getCollectionName)

  private val keepingOrNow: Update[SavedPosition] =
    Update.pipeline(
      Stage.raw[SavedPosition](
        BsonDocument.parse(
          """{"$set": {"time": {"$cond": [{"$eq": [{"$type": "$token"}, "missing"]}, {"$ifNull": ["$time", "$$CLUSTER_TIME"]}, "$$REMOVE"]}}}"""
        )
      )
    )

  def begin(name: String): F[WatchPosition] =
    val begun = collection.findOneAndUpdate(nameField.equalTo(name), keepingOrNow, FindOneAndUpdateOptions.default[SavedPosition].withUpsert)

    val stored = F.handleErrorWith(begun) { error =>
      MongoError.translate(error) match
        case _: MongoError.DuplicateKey => collection.find(nameField.equalTo(name)).first
        case _                          => F.raiseError(error)
    }

    F.flatMap(stored) {
      case Some(saved) => F.pure(saved.position)
      case None        => F.raiseError(IllegalStateException(s"the upsert of position $name returned no document"))
    }
  end begin

  def current(name: String): F[Option[WatchPosition]] =
    F.map(collection.find(nameField.equalTo(name)).first)(_.map(_.position))

  def save(name: String, position: WatchPosition): F[Unit] =
    F.void(collection.replaceOne(nameField.equalTo(name), SavedPosition(name, position), ReplaceOptions.upsert))

  def clear(name: String): F[Boolean] =
    F.map(collection.deleteOne(nameField.equalTo(name)))(_.deletedCount > 0)

object MongoWatchPositions:
  val DefaultCollection: String = "watch_positions"

  def create[F[*], S[*]](database: MongoDatabase[F, S], collectionName: String = DefaultCollection)(using F: Effect[F]): F[MongoWatchPositions[F, S]] =
    F.map(database.getCollection[SavedPosition](collectionName)) { positions =>
      MongoWatchPositions(positions.withWriteConcern(WriteConcern.MAJORITY).withReadConcern(ReadConcern.MAJORITY))
    }
