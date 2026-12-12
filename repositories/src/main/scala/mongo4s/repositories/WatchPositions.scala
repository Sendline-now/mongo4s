package mongo4s.repositories

import java.util.concurrent.atomic.AtomicReference

import com.mongodb.{ReadConcern, WriteConcern}
import org.bson.types.ObjectId
import org.bson.{BsonArray, BsonDocument, BsonObjectId, BsonString, BsonTimestamp, BsonValue}

import mongo4s.operations.*
import mongo4s.changestream.{ChangeEvent, WatchOptions}
import mongo4s.bson.{BsonDocumentCodec, BsonError, BsonField}
import mongo4s.{Effect, Field, MongoCollection, MongoDatabase, MongoError, RsBridge, Streamable}

import scala.jdk.CollectionConverters.given

trait WatchPositions[F[*], S[*]]:
  def begin(name: String, start: Option[WatchPosition] = None): F[WatchRun]
  def current(name: String): F[Option[WatchPosition]]
  def save(run: WatchRun, position: WatchPosition): F[Boolean]
  def clear(name: String): F[Boolean]

  def follow[A, E](name: String, options: WatchOptions[A] = WatchOptions.default[A], saveEvery: Int = 1)(
      open: WatchOptions[A] => S[ChangeEvent[E]]
  )(handle: ChangeEvent[E] => F[Unit])(using F: Effect[F], rs: RsBridge[F, S], streamable: Streamable[S, ChangeEvent[E]]): F[Unit] =
    if saveEvery < 1
    then F.raiseError(IllegalArgumentException(s"a position is saved after at least one event, got saveEvery $saveEvery"))
    else
      F.flatMap(begin(name, WatchPosition.startIn(options))) { run =>
        val unsaved = AtomicReference[Option[(WatchPosition, Int)]](None)

        val saving = F.suspend {
          unsaved.get match
            case None                => F.unit
            case Some((position, _)) =>
              F.flatMap(save(run, position)) { saved =>
                unsaved.set(None)
                if saved then F.unit else F.raiseError(WatchPositionTaken(name))
              }
        }

        def handling(event: ChangeEvent[E]): F[Unit] =
          F.flatMap(handle(event)) { _ =>
            val handled = unsaved.get.fold(0)(_._2) + 1
            unsaved.set(Some((WatchPosition.After(event.resumeToken), handled)))

            Effect.whenA(handled >= saveEvery)(saving)
          }

        val events = F.suspend {
          rs.foldChunks(open(run.position.startOf(ignoringOwn(options))), 1, ())((_, chunk) => Effect.traverse_(chunk)(handling))
        }

        F.guarantee(events)(saving)
      }
  end follow

  protected def ignoringOwn[A](options: WatchOptions[A]): WatchOptions[A] = options

final case class WatchRun(name: String, id: ObjectId, position: WatchPosition)

final class WatchPositionTaken(val name: String)
    extends RuntimeException(s"the position $name was cleared or taken by a reader that began later, so this one does not go on")

enum WatchPosition:
  case After(token: BsonDocument)
  case At(time: BsonTimestamp)

  def startOf[A](options: WatchOptions[A]): WatchOptions[A] =
    this match
      case After(token) => options.startingAfter(token)
      case At(time)     => options.startingAt(time)

object WatchPosition:
  private[repositories] def startIn(options: WatchOptions[?]): Option[WatchPosition] =
    options.startAfter.orElse(options.resumeAfter).map(After(_)).orElse(options.startAtOperationTime.map(At(_)))

final case class SavedPosition(name: String, run: ObjectId, position: WatchPosition)

object SavedPosition:
  val RunField: String   = "run"
  val TokenField: String = "token"
  val TimeField: String  = "time"

  given codec: BsonDocumentCodec[SavedPosition] =
    BsonDocumentCodec.make(
      saved =>
        val document = BsonDocument(BsonField.Id, BsonString(saved.name)).append(RunField, BsonObjectId(saved.run))

        saved.position match
          case WatchPosition.After(token) => document.append(TokenField, token)
          case WatchPosition.At(time)     => document.append(TimeField, time)
      ,
      document =>
        val position = (Option(document.get(TokenField)), Option(document.get(TimeField))) match
          case (Some(token), _) if token.isDocument   => Some(WatchPosition.After(token.asDocument))
          case (None, Some(time)) if time.isTimestamp => Some(WatchPosition.At(time.asTimestamp))
          case _                                      => None

        (Option(document.get(BsonField.Id)), Option(document.get(RunField)), position) match
          case (Some(name), Some(run), Some(position)) if name.isString && run.isObjectId =>
            Right(SavedPosition(name.asString.getValue, run.asObjectId.getValue, position))
          case (None, _, _)                                                               => Left(BsonError.MissingField(BsonField.Id))
          case (_, None, _)                                                               => Left(BsonError.MissingField(RunField))
          case _                                                                          =>
            Left(BsonError.InvalidValue("a position is a string name and the id of a run, with a token document or a timestamp")),
    )

open class MongoWatchPositions[F[*], S[*]](protected val collection: MongoCollection[F, S, SavedPosition])(using F: Effect[F]) extends WatchPositions[F, S]:

  private val nameField = Field.stored[SavedPosition, String](BsonField.Id)
  private val runField  = Field.stored[SavedPosition, ObjectId](SavedPosition.RunField)

  override protected def ignoringOwn[A](options: WatchOptions[A]): WatchOptions[A] =
    val namespace = collection.underlying.getNamespace
    options.withoutCollection(namespace.getDatabaseName, namespace.getCollectionName)

  def begin(name: String, start: Option[WatchPosition]): F[WatchRun] =
    F.suspend {
      val run   = ObjectId()
      val begun = collection.findOneAndUpdate(nameField.equalTo(name), taking(run, start), FindOneAndUpdateOptions.default[SavedPosition].withUpsert)

      val taken = F.handleErrorWith(begun) { error =>
        MongoError.translate(error) match
          case _: MongoError.DuplicateKey => begun
          case _                          => F.raiseError(error)
      }

      F.flatMap(taken) {
        case Some(saved) => F.pure(WatchRun(name, run, saved.position))
        case None        => F.raiseError(IllegalStateException(s"the upsert of position $name returned no document"))
      }
    }
  end begin

  private def taking(run: ObjectId, start: Option[WatchPosition]): Update[SavedPosition] =
    val unsaved = BsonDocument.parse("""{"$and": [{"$eq": [{"$type": "$token"}, "missing"]}, {"$eq": [{"$type": "$time"}, "missing"]}]}""")

    def unlessSaved(field: String, value: BsonValue): BsonDocument =
      BsonDocument("$cond", BsonArray(List(unsaved, value, BsonString(s"$$$field")).asJava))

    val position = start match
      case Some(WatchPosition.After(token)) => BsonDocument(SavedPosition.TokenField, unlessSaved(SavedPosition.TokenField, BsonDocument("$literal", token)))
      case Some(WatchPosition.At(time))     => BsonDocument(SavedPosition.TimeField, unlessSaved(SavedPosition.TimeField, time))
      case None                             => BsonDocument(SavedPosition.TimeField, unlessSaved(SavedPosition.TimeField, BsonString("$$CLUSTER_TIME")))

    Update.pipeline(Stage.raw[SavedPosition](BsonDocument("$set", position.append(SavedPosition.RunField, BsonObjectId(run)))))
  end taking

  def current(name: String): F[Option[WatchPosition]] =
    F.map(collection.find(nameField.equalTo(name)).first)(_.map(_.position))

  def save(run: WatchRun, position: WatchPosition): F[Boolean] =
    F.map(collection.replaceOne(nameField.equalTo(run.name) && runField.equalTo(run.id), SavedPosition(run.name, run.id, position)))(_.matchedCount > 0)

  def clear(name: String): F[Boolean] =
    F.map(collection.deleteOne(nameField.equalTo(name)))(_.deletedCount > 0)

object MongoWatchPositions:
  val DefaultCollection: String = "watch_positions"

  def create[F[*], S[*]](database: MongoDatabase[F, S], collectionName: String = DefaultCollection)(using F: Effect[F]): F[MongoWatchPositions[F, S]] =
    F.map(database.getCollection[SavedPosition](collectionName)) { positions =>
      MongoWatchPositions(positions.withWriteConcern(WriteConcern.MAJORITY).withReadConcern(ReadConcern.MAJORITY))
    }
