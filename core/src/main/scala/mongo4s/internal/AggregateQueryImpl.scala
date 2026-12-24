package mongo4s.internal

import scala.concurrent.duration.FiniteDuration

import org.bson.{BsonDocument, BsonValue}
import org.reactivestreams.Publisher
import com.mongodb.ExplainVerbosity
import com.mongodb.client.model.Collation
import com.mongodb.reactivestreams.client.{AggregatePublisher, ClientSession, MongoCollection as RSMongoCollection}

import mongo4s.{RsBridge, Streamable}
import mongo4s.bson.{BsonDocumentDecoder, DecodeResult, FieldNaming}
import mongo4s.operations.Stage
import mongo4s.queries.{AggregateQuery, DecodeAttempts}

import scala.jdk.CollectionConverters.given

private[mongo4s] final class AggregateQueryImpl[F[*], S[*], A](
    documents: AggregateQueryImpl.Source[BsonDocument],
    typed: Option[AggregateQueryImpl.Source[A]],
    decoder: BsonDocumentDecoder[A],
    pipeline: Seq[Stage[?]],
    naming: FieldNaming,
    session: Option[ClientSession],
    options: QueryOptions = QueryOptions.empty,
)(using rs: RsBridge[F, S])
    extends AggregateQuery[F, S, A]:

  def allowDiskUse(allow: Boolean): AggregateQuery[F, S, A]      = copy(options.withAllowDiskUse(allow))
  def hint(keys: BsonDocument): AggregateQuery[F, S, A]          = copy(options.withHint(keys))
  def collation(value: Collation): AggregateQuery[F, S, A]       = copy(options.withCollation(value))
  def maxTime(duration: FiniteDuration): AggregateQuery[F, S, A] = copy(options.withMaxTime(duration))
  def batchSize(n: Int): AggregateQuery[F, S, A]                 = copy(options.withBatchSize(n))
  def comment(value: String): AggregateQuery[F, S, A]            = copy(options.withComment(value))

  def let(variables: BsonDocument): AggregateQuery[F, S, A]             = copy(options.withLet(variables))
  def maxAwaitTime(duration: FiniteDuration): AggregateQuery[F, S, A]   = copy(options.withMaxAwaitTime(duration))
  def bypassDocumentValidation(value: Boolean): AggregateQuery[F, S, A] = copy(options.withBypassDocumentValidation(value))

  def commandOption(name: String, value: BsonValue): AggregateQuery[F, S, A] = copy(options.withCommandOption(name, value))

  def explain(verbosity: ExplainVerbosity): F[BsonDocument] =
    rs.one(within(aggregated(documents, limited = false).explain(classOf[BsonDocument], verbosity)))

  def first: F[Option[A]]                  = rs.option(publisher(limited = true))
  def all: F[List[A]]                      = rs.list(publisher(limited = false))
  def stream(using Streamable[S, A]): S[A] = rs.stream(publisher(limited = false))

  def attempting: DecodeAttempts[F, S, A] = new DecodeAttempts[F, S, A]:
    def all: F[List[DecodeResult[A]]] =
      rs.list(AttemptingPublisher(within(aggregated(documents, limited = false)), decoder.decodeDocument))

    def stream(using Streamable[S, DecodeResult[A]]): S[DecodeResult[A]] =
      rs.stream(AttemptingPublisher(within(aggregated(documents, limited = false)), decoder.decodeDocument))

  private def publisher(limited: Boolean): Publisher[A] = typed match
    case Some(source) => within(aggregated(source, limited))
    case None         => DecodingPublisher(within(aggregated(documents, limited)), decoder.decodeDocument)

  private def within[T](publisher: Publisher[T]): Publisher[T] = TransactionScope.within(publisher)(using session)

  private def aggregated[T](source: AggregateQueryImpl.Source[T], limited: Boolean): AggregatePublisher[T] =
    var aggregate = source(session, AggregateQueryImpl.render(pipeline, naming, limited).asJava)
    options.allowDiskUse.foreach(allow => aggregate = aggregate.allowDiskUse(allow))
    options.hint.foreach(keys => aggregate = aggregate.hint(keys))
    options.collation.foreach(value => aggregate = aggregate.collation(value))
    options.maxTimeMillis.foreach(millis => aggregate = aggregate.maxTime(millis, QueryOptions.MillisUnit))
    options.batchSize.foreach(n => aggregate = aggregate.batchSize(n))
    options.comment.foreach(value => aggregate = aggregate.comment(value))
    options.let.foreach(value => aggregate = aggregate.let(value))
    options.maxAwaitTimeMillis.foreach(millis => aggregate = aggregate.maxAwaitTime(millis, QueryOptions.MillisUnit))
    options.bypassDocumentValidation.foreach(value => aggregate = aggregate.bypassDocumentValidation(value))
    options.commandOptions.foreach((name, value) => aggregate = aggregate.commandOption(name, value))

    aggregate
  end aggregated

  private def copy(options: QueryOptions): AggregateQueryImpl[F, S, A] =
    AggregateQueryImpl(documents, typed, decoder, pipeline, naming, session, options)

private[mongo4s] object AggregateQueryImpl:
  type Source[T] = (Option[ClientSession], java.util.List[BsonDocument]) => AggregatePublisher[T]

  def over[T](collection: RSMongoCollection[T]): Source[T] =
    case (Some(session), stages) => collection.aggregate(session, stages, collection.getDocumentClass)
    case (None, stages)          => collection.aggregate(stages, collection.getDocumentClass)

  private val TerminalStages = Set("$out", "$merge")

  private[internal] def render(pipeline: Seq[Stage[?]], naming: FieldNaming, limited: Boolean): Seq[BsonDocument] =
    val stages = pipeline.map(_.toBson(naming))

    if limited && !stages.lastOption.exists(_.keySet.asScala.exists(TerminalStages.contains))
    then stages :+ Stage.Limit[Any](1).toBson(FieldNaming.identity)
    else stages
