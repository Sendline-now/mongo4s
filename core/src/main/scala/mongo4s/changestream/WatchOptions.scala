package mongo4s.changestream

import scala.concurrent.duration.FiniteDuration

import org.bson.{BsonArray, BsonDocument, BsonString, BsonTimestamp, BsonValue}
import com.mongodb.client.model.Collation
import com.mongodb.client.model.changestream.{FullDocument, FullDocumentBeforeChange, OperationType}

import mongo4s.operations.{Bounds, Stage, TimeLimit}

import scala.jdk.CollectionConverters.given

final class WatchOptions[E] private (
    val pipeline: Seq[Stage[E]],
    val fullDocument: FullDocument,
    val fullDocumentBeforeChange: Option[FullDocumentBeforeChange],
    val resumeAfter: Option[BsonDocument],
    val startAfter: Option[BsonDocument],
    val startAtOperationTime: Option[BsonTimestamp],
    val maxAwaitTime: Option[FiniteDuration],
    val batchSize: Option[Int],
    val expandedEvents: Boolean,
    val commandOptions: Map[String, BsonValue],
    val comment: Option[String],
    val collation: Option[Collation],
    private[mongo4s] val scope: List[BsonDocument],
):
  def withPipeline(stages: Seq[Stage[E]]): WatchOptions[E] =
    copy(pipeline = stages)

  def withCollections(name: String, more: String*): WatchOptions[E] =
    val names = BsonArray((name :: more.toList).map(BsonString(_)).asJava)

    scopedTo(
      BsonDocument(
        "$or",
        BsonArray(
          List(
            BsonDocument("ns.coll", BsonDocument("$in", names)),
            BsonDocument("operationType", BsonString(OperationType.INVALIDATE.getValue)),
          ).asJava
        ),
      )
    )
  end withCollections

  private[mongo4s] def withoutCollection(database: String, name: String): WatchOptions[E] =
    scopedTo(BsonDocument("$nor", BsonArray(List(BsonDocument("ns.db", BsonString(database)).append("ns.coll", BsonString(name))).asJava)))

  private[mongo4s] def stages: Seq[Stage[E]] = scope.map(condition => Stage.raw[E](BsonDocument("$match", condition))) ++ pipeline

  private def scopedTo(condition: BsonDocument): WatchOptions[E] = copy(scope = scope :+ condition)

  def withFullDocument(value: FullDocument): WatchOptions[E] =
    copy(fullDocument = value)

  def withFullDocumentBeforeChange(value: FullDocumentBeforeChange): WatchOptions[E] =
    copy(fullDocumentBeforeChange = Some(value))

  def resumingAfter(token: BsonDocument): WatchOptions[E] =
    copy(resumeAfter = Some(token), startAfter = None, startAtOperationTime = None)

  def startingAfter(token: BsonDocument): WatchOptions[E] =
    copy(startAfter = Some(token), resumeAfter = None, startAtOperationTime = None)

  def startingAt(time: BsonTimestamp): WatchOptions[E] =
    copy(startAtOperationTime = Some(time), resumeAfter = None, startAfter = None)

  def withMaxAwaitTime(value: FiniteDuration): WatchOptions[E] =
    copy(maxAwaitTime = Some(TimeLimit.millis(value, "maxAwaitTime", "which it reads as the server default")))

  def withBatchSize(value: Int): WatchOptions[E] =
    copy(batchSize = Some(Bounds.atLeastOne(value, "batchSize", Bounds.NoBatching)))

  def withExpandedEvents: WatchOptions[E] =
    copy(expandedEvents = true)

  def withComment(value: String): WatchOptions[E] =
    copy(comment = Some(value))

  def withCollation(value: Collation): WatchOptions[E] =
    copy(collation = Some(value))

  def withCommandOption(name: String, value: BsonValue): WatchOptions[E] =
    copy(commandOptions = commandOptions.updated(name, value))

  private def copy(
      pipeline: Seq[Stage[E]] = pipeline,
      fullDocument: FullDocument = fullDocument,
      fullDocumentBeforeChange: Option[FullDocumentBeforeChange] = fullDocumentBeforeChange,
      resumeAfter: Option[BsonDocument] = resumeAfter,
      startAfter: Option[BsonDocument] = startAfter,
      startAtOperationTime: Option[BsonTimestamp] = startAtOperationTime,
      maxAwaitTime: Option[FiniteDuration] = maxAwaitTime,
      batchSize: Option[Int] = batchSize,
      expandedEvents: Boolean = expandedEvents,
      commandOptions: Map[String, BsonValue] = commandOptions,
      comment: Option[String] = comment,
      collation: Option[Collation] = collation,
      scope: List[BsonDocument] = scope,
  ): WatchOptions[E] =
    new WatchOptions[E](
      pipeline = pipeline,
      fullDocument = fullDocument,
      fullDocumentBeforeChange = fullDocumentBeforeChange,
      resumeAfter = resumeAfter,
      startAfter = startAfter,
      startAtOperationTime = startAtOperationTime,
      maxAwaitTime = maxAwaitTime,
      batchSize = batchSize,
      expandedEvents = expandedEvents,
      commandOptions = commandOptions,
      comment = comment,
      collation = collation,
      scope = scope,
    )

object WatchOptions:
  def default[E]: WatchOptions[E] =
    new WatchOptions[E](
      pipeline = Seq.empty[Stage[E]],
      fullDocument = FullDocument.UPDATE_LOOKUP,
      fullDocumentBeforeChange = None,
      resumeAfter = None,
      startAfter = None,
      startAtOperationTime = None,
      maxAwaitTime = None,
      batchSize = None,
      expandedEvents = false,
      commandOptions = Map.empty,
      comment = None,
      collation = None,
      scope = Nil,
    )

  def resumeAfter[E](token: BsonDocument): WatchOptions[E] = default[E].resumingAfter(token)
