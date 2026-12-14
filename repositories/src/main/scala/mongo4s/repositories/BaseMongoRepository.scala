package mongo4s.repositories

import scala.reflect.ClassTag

import org.bson.BsonDocument
import org.bson.types.ObjectId
import com.mongodb.reactivestreams.client.ClientSession

import mongo4s.operations.*
import mongo4s.bson.direct.WireCodec
import mongo4s.results.{BulkWriteResult, DeleteResult, UpdateResult}
import mongo4s.bson.{BsonDocumentCodec, BsonEncoder, BsonField, FieldNaming}
import mongo4s.{Effect, Field, FieldPath, MongoCollection, MongoDatabase, MongoError, PrimaryKey, Streamable, WithId}

import scala.jdk.CollectionConverters.given

open class BaseMongoRepository[F[*], S[*], E, K](
    protected val collection: MongoCollection[F, S, E],
    protected val batchSize: Int = BaseMongoRepository.DefaultBatchSize,
    protected val defaultProjection: Projection[E] = Projection.empty[E],
)(using F: Effect[F], pk: PrimaryKey[E, K])
    extends Repository[F, S, E, K]:

  require(batchSize > 0, s"batchSize must be positive, got $batchSize")

  protected def primaryKey: PrimaryKey[E, K] = pk

  def count(filter: Filter[E])(using session: Option[ClientSession]): F[Long] = collection.count(filter)(using session)

  def exists(key: K)(using session: Option[ClientSession]): F[Boolean] =
    F.suspend(F.map(collection.count(pk.eqFilter(key), CountOptions.default.withLimit(1))(using session))(_ > 0))

  def findOne(key: K)(using session: Option[ClientSession]): F[Option[E]] =
    F.suspend(collection.find(pk.eqFilter(key))(using session).projection(defaultProjection).first)

  def findMany(keys: List[K])(using session: Option[ClientSession]): F[List[E]] =
    batched(keys.distinct)(chunk => collection.find(pk.inFilter(chunk))(using session).projection(defaultProjection).all)

  def findByField[A](field: Field[E, A], value: A, page: Page[E])(using
      session: Option[ClientSession]
  )(using
      encoder: BsonEncoder[A]
  ): F[List[E]] =
    F.suspend(findByFilter(fieldEq(field, value), page)(using session))

  def findByFilter(filter: Filter[E], page: Page[E])(using session: Option[ClientSession]): F[List[E]] =
    paged(collection.find(filter)(using session).projection(defaultProjection), page).all

  def findPage(
      limit: Int,
      after: Option[K],
      filter: Filter[E],
      descending: Boolean,
  )(using session: Option[ClientSession]): F[KeysetPage[E, K]] =
    if limit <= 0 || limit == Int.MaxValue
    then F.raiseError(IllegalArgumentException(s"a page has to hold at least one entity and fewer than Int.MaxValue, got $limit"))
    else
      val rows = F.suspend {
        collection
          .find(after.fold(filter)(key => Filter.and(filter, pk.afterFilter(key, descending))))(using session)
          .projection(defaultProjection)
          .sort(pk.keyOrder(descending))
          .limit(limit + 1)
          .all
      }

      F.map(rows) { fetched =>
        val items = fetched.take(limit)
        KeysetPage(items, if fetched.sizeIs > limit then items.lastOption.map(pk.key) else None)
      }
  end findPage

  def getAll(using session: Option[ClientSession])(using Streamable[S, E]): S[E] =
    collection.find()(using session).projection(defaultProjection).stream

  def getByField[A](field: Field[E, A], value: A, page: Page[E])(using
      session: Option[ClientSession]
  )(using
      streamable: Streamable[S, E],
      encoder: BsonEncoder[A],
  ): S[E] =
    getByFilter(fieldEq(field, value), page)(using session)

  def getByFilter(filter: Filter[E], page: Page[E])(using session: Option[ClientSession])(using Streamable[S, E]): S[E] =
    paged(collection.find(filter)(using session).projection(defaultProjection), page).stream

  def insertOne(entity: E, options: InsertOneOptions)(using session: Option[ClientSession]): F[K] =
    F.map(collection.insertOne(entity, options)(using session))(_ => pk.key(entity))

  def insertMany(entities: List[E], options: InsertManyOptions)(using session: Option[ClientSession]): F[List[K]] =
    val inserted =
      if options.ordered
      then
        F.void(batchedResults(entities) { chunk =>
          F.map(collection.insertMany(chunk, options)(using session))(_ => BulkWriteResult.none.copy(insertedCount = chunk.size.toLong))
        })
      else F.void(collection.insertMany(entities, options)(using session))

    F.map(inserted)(_ => entities.map(pk.key))
  end insertMany

  def insertIfAbsent(entity: E)(using session: Option[ClientSession]): F[Boolean] =
    F.suspend {
      val onInsert = collection.codec.encodeDocument(entity).entrySet.asScala.toList.map { entry =>
        Update.SetOnInsert[E](FieldPath.empty.stored(entry.getKey), entry.getValue)
      }

      F.map(collection.updateOne(pk.eqFilter(pk.key(entity)), Update.Combine(onInsert), UpdateOptions.upsert)(using session))(_.wasUpserted)
    }
  end insertIfAbsent

  def replace(entity: E, condition: Filter[E])(using session: Option[ClientSession]): F[UpdateResult] =
    F.suspend(collection.replaceOne(Filter.and(pk.eqFilter(pk.key(entity)), condition), entity)(using session))

  def upsert(entity: E)(using session: Option[ClientSession]): F[UpdateResult] =
    F.suspend(collection.replaceOne(pk.eqFilter(pk.key(entity)), entity, ReplaceOptions.upsert)(using session))

  def upsertMany(entities: List[E])(using session: Option[ClientSession]): F[BulkWriteResult] =
    batchedResults(entities)(chunk =>
      collection.bulkWrite(chunk.map(entity => WriteCommand.replaceOne(pk.eqFilter(pk.key(entity)), entity, ReplaceOptions.upsert)))(using session)
    )

  def updateField[A](key: K, field: Field[E, A], value: A)(using
      session: Option[ClientSession]
  )(using
      encoder: BsonEncoder[A]
  ): F[UpdateResult] =
    F.suspend(collection.updateOne(pk.eqFilter(key), Update.set(field, value))(using session))

  def updateOne(key: K, update: Update[E], options: UpdateOptions)(using session: Option[ClientSession]): F[UpdateResult] =
    F.suspend(collection.updateOne(pk.eqFilter(key), update, options)(using session))

  def updateByField[A](field: Field[E, A], value: A, update: Update[E])(using
      session: Option[ClientSession]
  )(using
      encoder: BsonEncoder[A]
  ): F[UpdateResult] =
    F.suspend(updateByFilter(fieldEq(field, value), update)(using session))

  def updateByFilter(filter: Filter[E], update: Update[E])(using session: Option[ClientSession]): F[UpdateResult] =
    collection.updateMany(filter, update)(using session)

  def findOneAndUpdate(
      key: K,
      update: Update[E],
      options: FindOneAndUpdateOptions[E],
  )(using session: Option[ClientSession]): F[Option[E]] =
    val projected =
      if options.projection.isEmpty
      then options.withProjection(defaultProjection)
      else options

    F.suspend(collection.findOneAndUpdate(pk.eqFilter(key), update, projected)(using session))
  end findOneAndUpdate

  def bulkWrite(commands: Seq[WriteCommand[E]], options: BulkWriteOptions)(using session: Option[ClientSession]): F[BulkWriteResult] =
    if options.ordered
    then batchedResults(commands.toList)(chunk => collection.bulkWrite(chunk, options)(using session))
    else collection.bulkWrite(commands, options)(using session)

  override def estimatedCount: F[Long] = collection.estimatedCount

  override def updateByKeys(keys: List[K], update: Update[E])(using session: Option[ClientSession]): F[UpdateResult] =
    F.map(batchedList(keys.distinct)(chunk => collection.updateMany(pk.inFilter(chunk), update)(using session))) { results =>
      UpdateResult(results.map(_.matchedCount).sum, results.map(_.modifiedCount).sum, None)
    }

  override def updateEach(updates: Seq[(K, Update[E])])(using session: Option[ClientSession]): F[BulkWriteResult] =
    batchedResults(updates.toList)(chunk => collection.bulkWrite(chunk.map((key, update) => WriteCommand.updateOne(pk.eqFilter(key), update)))(using session))

  override def findOneAndReplace(entity: E, options: FindOneAndReplaceOptions[E])(using session: Option[ClientSession]): F[Option[E]] =
    val projected = if options.projection.isEmpty then options.withProjection(defaultProjection) else options
    F.suspend(collection.findOneAndReplace(pk.eqFilter(pk.key(entity)), entity, projected)(using session))

  override def findOneAndDelete(key: K, options: FindOneAndDeleteOptions[E])(using session: Option[ClientSession]): F[Option[E]] =
    val projected = if options.projection.isEmpty then options.withProjection(defaultProjection) else options
    F.suspend(collection.findOneAndDelete(pk.eqFilter(key), projected)(using session))

  override def upsertKeeping(entities: List[E], keep: List[FieldPath])(using session: Option[ClientSession]): F[BulkWriteResult] =
    F.suspend {
      val kept = List(BsonField.Id) :: (keep ++ pk.keyPaths).map(_.render(collection.naming).split('.').toList)

      val commands = entities.map { entity =>
        val key     = pk.key(entity)
        val sets    = BaseMongoRepository.settingAllBut[E](collection.codec.encodeDocument(entity), kept, FieldPath.empty)
        val changes =
          if sets.nonEmpty
          then sets
          else pk.keyPaths.zip(pk.fields(key).toList).map((path, entry) => Update.SetOnInsert[E](path, entry._2))

        WriteCommand.updateOne(pk.eqFilter(key), Update.Combine(changes), UpdateOptions.upsert)
      }

      batchedResults(commands)(chunk => collection.bulkWrite(chunk)(using session))
    }
  end upsertKeeping

  def deleteOne(key: K)(using session: Option[ClientSession]): F[DeleteResult] =
    F.suspend(collection.deleteOne(pk.eqFilter(key))(using session))

  def deleteMany(keys: List[K])(using session: Option[ClientSession]): F[DeleteResult] =
    F.map(batchedList(keys.distinct)(chunk => collection.deleteMany(pk.inFilter(chunk))(using session)))(results => DeleteResult(results.map(_.deletedCount).sum))

  def deleteByField[A](field: Field[E, A], value: A)(using
      session: Option[ClientSession]
  )(using
      encoder: BsonEncoder[A]
  ): F[DeleteResult] =
    F.suspend(deleteByFilter(fieldEq(field, value))(using session))

  def deleteByFilter(filter: Filter[E])(using session: Option[ClientSession]): F[DeleteResult] =
    collection.deleteMany(filter)(using session)

  def ensureKeyIndex(using session: Option[ClientSession]): F[String] =
    if pk.keyPaths.map(_.render(collection.naming)) == List(BsonField.Id)
    then F.pure(BaseMongoRepository.IdIndex)
    else collection.createIndex(pk.keyPaths.foldLeft(Index.empty[E])((index, path) => index.ascending(Field[E, Any](path))).withUnique)(using session)

  def createIndex(index: Index[E])(using session: Option[ClientSession]): F[String] =
    collection.createIndex(index)(using session)

  private def fieldEq[A](field: Field[E, A], value: A)(using encoder: BsonEncoder[A]): Filter[E] =
    Filter.Eq(field.path, encoder.encode(value))

  private def paged(query: mongo4s.queries.FindQuery[F, S, E], page: Page[E]): mongo4s.queries.FindQuery[F, S, E] =
    val sorted  = if page.sort.isEmpty then query else query.sort(page.sort)
    val skipped = page.skip.fold(sorted)(sorted.skip)
    page.limit.fold(skipped)(skipped.limit)

  protected def batched[A, B](values: List[A])(f: List[A] => F[List[B]]): F[List[B]] =
    F.suspend {
      val chunks = values.grouped(batchSize)

      def step(done: List[List[B]]): F[List[B]] =
        if chunks.hasNext
        then F.flatMap(f(chunks.next()))(next => step(next :: done))
        else F.pure(done.reverse.flatten)

      step(Nil)
    }

  protected def batchedList[A, B](values: List[A])(f: List[A] => F[B]): F[List[B]] =
    batched(values)(chunk => F.map(f(chunk))(List(_)))

  protected def batchedResults[A](values: List[A])(f: List[A] => F[BulkWriteResult]): F[BulkWriteResult] =
    F.suspend {
      val chunks = values.grouped(batchSize)

      def step(offset: Int, done: BulkWriteResult): F[BulkWriteResult] =
        if chunks.hasNext
        then
          val chunk   = chunks.next()
          val written = F.handleErrorWith(f(chunk)) { error =>
            MongoError.translate(error) match
              case failed: MongoError.BulkWriteFailed => F.raiseError(failed.after(offset, done))
              case _                                  => F.raiseError(error)
          }

          F.flatMap(written) { result =>
            step(offset + chunk.size, BulkWriteResult.combine(List(done, result.shiftUpsertedIds(offset))))
          }
        else F.pure(done)

      step(0, BulkWriteResult.none)
    }
  end batchedResults

object BaseMongoRepository:
  val DefaultBatchSize: Int = 500

  private val IdIndex = "_id_"

  private def settingAllBut[E](document: BsonDocument, kept: List[List[String]], under: FieldPath): List[Update[E]] =
    document.entrySet.asScala.toList.flatMap { entry =>
      val name = entry.getKey

      if name.isEmpty || name.startsWith("$") || name.contains('.')
      then
        val parent = if under.isEmpty then "the document root" else under.render(FieldNaming.identity)
        throw IllegalArgumentException(s"upsertKeeping cannot name '$name' under $parent as a single path segment")

      val path  = under.stored(name)
      val inner = kept.collect { case `name` :: rest => rest }

      if inner.isEmpty
      then List(Update.Set[E](path, entry.getValue))
      else if inner.contains(Nil)
      then Nil
      else
        entry.getValue match
          case nested: BsonDocument => settingAllBut(nested, inner, path)
          case other                =>
            throw IllegalArgumentException(
              s"upsertKeeping cannot keep ${inner.map(_.mkString(".")).mkString(", ")} inside ${path.render(FieldNaming.identity)}, " +
                s"which is written as ${other.getBsonType}, not as a document"
            )
    }
  end settingAllBut

  def create[F[*], S[*], E, K](
      database: MongoDatabase[F, S],
      collectionName: String,
      naming: FieldNaming = FieldNaming.identity,
      batchSize: Int = DefaultBatchSize,
  )(using F: Effect[F], codec: BsonDocumentCodec[E], pk: PrimaryKey[E, K]): F[BaseMongoRepository[F, S, E, K]] =
    F.map(database.getCollection[E](collectionName, naming)) { collection =>
      BaseMongoRepository(collection, batchSize)
    }

  def createDirect[F[*], S[*], E, K](
      database: MongoDatabase[F, S],
      collectionName: String,
      batchSize: Int = DefaultBatchSize,
  )(using F: Effect[F], codec: WireCodec[E], tag: ClassTag[E], pk: PrimaryKey[E, K]): F[BaseMongoRepository[F, S, E, K]] =
    F.map(database.getDirectCollection[E](collectionName)) { collection =>
      BaseMongoRepository(collection, batchSize)
    }

  def direct[F[*], S[*], E, K](
      database: MongoDatabase[F, S],
      collectionName: String,
      batchSize: Int = DefaultBatchSize,
      projection: Projection[E] = Projection.empty[E],
  )(using F: Effect[F], codec: WireCodec[E], tag: ClassTag[E], pk: PrimaryKey[E, K]): F[Repository[F, S, E, K]] =
    F.map(database.getDirectCollection[E](collectionName)) { collection =>
      BaseMongoRepository(collection, batchSize, projection)
    }

  def objectIdDirect[F[*], S[*], E](
      database: MongoDatabase[F, S],
      collectionName: String,
      batchSize: Int = DefaultBatchSize,
  )(using F: Effect[F], codec: WireCodec[E]): F[Repository[F, S, WithId[ObjectId, E], ObjectId]] =
    direct[F, S, WithId[ObjectId, E], ObjectId](database, collectionName, batchSize)

  def withoutId[F[*], S[*], E, K](
      database: MongoDatabase[F, S],
      collectionName: String,
      naming: FieldNaming = FieldNaming.identity,
      batchSize: Int = DefaultBatchSize,
  )(using F: Effect[F], codec: BsonDocumentCodec[E], pk: PrimaryKey[E, K]): F[BaseMongoRepository[F, S, E, K]] =
    F.map(database.getCollection[E](collectionName, naming)) { collection =>
      BaseMongoRepository(collection, batchSize, Projection.excludeId[E])
    }

  def objectId[F[*], S[*], E](
      database: MongoDatabase[F, S],
      collectionName: String,
      naming: FieldNaming = FieldNaming.identity,
      batchSize: Int = DefaultBatchSize,
  )(using
      F: Effect[F],
      codec: BsonDocumentCodec[WithId[ObjectId, E]],
  ): F[BaseMongoRepository[F, S, WithId[ObjectId, E], ObjectId]] =
    F.map(database.getCollection[WithId[ObjectId, E]](collectionName, naming)) { collection =>
      BaseMongoRepository(collection, batchSize)
    }
