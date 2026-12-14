package mongo4s

import scala.jdk.OptionConverters.*
import scala.util.control.NoStackTrace
import scala.jdk.CollectionConverters.given

import com.mongodb.bulk.{BulkWriteError, WriteConcernError}
import com.mongodb.{
  ClientBulkWriteException,
  ErrorCategory,
  MongoBulkWriteException,
  MongoConnectionPoolClearedException,
  MongoException,
  MongoExecutionTimeoutException,
  MongoNodeIsRecoveringException,
  MongoNotPrimaryException,
  MongoOperationTimeoutException,
  MongoSecurityException,
  MongoServerUnavailableException,
  MongoSocketException,
  MongoTimeoutException,
  MongoWriteConcernException,
  MongoWriteException,
}

import mongo4s.results.{BulkWriteResult, ClientBulkWriteResult}

sealed abstract class MongoError(val cause: MongoException) extends RuntimeException(cause.getMessage, cause), NoStackTrace:
  def code: Int = cause.getCode

  def labels: Set[String] = cause.getErrorLabels.asScala.toSet

  def hasLabel(label: String): Boolean = cause.hasErrorLabel(label)

  def writeConcernErrors: List[MongoError.WriteConcernFailure] =
    val reported = cause match
      case single: MongoWriteConcernException => Option(single.getWriteConcernError).toList
      case bulk: MongoBulkWriteException      => Option(bulk.getWriteConcernError).toList
      case client: ClientBulkWriteException   => client.getWriteConcernErrors.asScala.toList
      case _                                  => Nil

    reported.map(MongoError.writeConcernFailure)
  end writeConcernErrors

object MongoError:

  private val WriteConflictCode      = 112
  private val UnauthorizedCode       = 13
  private val AuthenticationFailCode = 18

  final case class DuplicateKey(override val cause: MongoException)     extends MongoError(cause)
  final case class WriteConflict(override val cause: MongoException)    extends MongoError(cause)
  final case class ExecutionTimeout(override val cause: MongoException) extends MongoError(cause)
  final case class Unauthorized(override val cause: MongoException)     extends MongoError(cause)
  final case class Unavailable(override val cause: MongoException)      extends MongoError(cause)
  final case class Failed(override val cause: MongoException)           extends MongoError(cause)

  final case class BulkWriteFailed(failures: List[BulkFailure], override val cause: MongoBulkWriteException) extends MongoError(cause):
    def duplicateKeys: List[BulkFailure] = failures.filter(_.isDuplicateKey)

    def result: BulkWriteResult = cause match
      case batched: BatchedWriteException => batched.result
      case _                              => BulkWriteResult.fromDriver(cause.getWriteResult)

    def failureIndexes: List[Long] = cause match
      case batched: BatchedWriteException => batched.indexes
      case _                              => failures.map(_.index.toLong)

    private[mongo4s] def after(offset: Long, before: BulkWriteResult): BulkWriteFailed =
      val written = BulkWriteResult.combine(List(before, result.shiftUpsertedIds(position(offset))))
      val indexes = failureIndexes.map(_ + offset)
      val errors  = cause.getWriteErrors.asScala.iterator
        .zip(indexes.iterator)
        .map { (error, index) =>
          BulkWriteError(error.getCode, error.getMessage, error.getDetails, position(index))
        }
        .toList

      bulkWriteFailed(BatchedWriteException(written, indexes, errors, cause))
    end after

    private def position(index: Long): Int = index.min(Int.MaxValue).toInt

  private final class BatchedWriteException(
      val result: BulkWriteResult,
      val indexes: List[Long],
      errors: List[BulkWriteError],
      original: MongoBulkWriteException,
  ) extends MongoBulkWriteException(result.toDriver, errors.asJava, original.getWriteConcernError, original.getServerAddress, original.getErrorLabels)

  final case class ClientBulkWriteFailed(failures: List[BulkFailure], override val cause: ClientBulkWriteException) extends MongoError(cause):
    def duplicateKeys: List[BulkFailure] = failures.filter(_.isDuplicateKey)

    def partialResult: Option[ClientBulkWriteResult] = cause.getPartialResult.toScala.map(ClientBulkWriteResult.fromDriver)

  final case class BulkFailure(index: Int, code: Int, message: String):
    def isDuplicateKey: Boolean = ErrorCategory.fromErrorCode(code) == ErrorCategory.DUPLICATE_KEY

  final case class WriteConcernFailure(code: Int, message: String)

  private[mongo4s] def translate(error: Throwable): Throwable = error match
    case already: MongoError => already

    case bulk: MongoBulkWriteException    => bulkWriteFailed(bulk)
    case client: ClientBulkWriteException =>
      ClientBulkWriteFailed(client.getWriteErrors.asScala.toList.sortBy(_._1).map((index, e) => BulkFailure(index.intValue, e.getCode, e.getMessage)), client)

    case write: MongoWriteException                   => byCategory(write.getError.getCategory, write)
    case timeout: MongoExecutionTimeoutException      => ExecutionTimeout(timeout)
    case timeout: MongoOperationTimeoutException      => ExecutionTimeout(timeout)
    case security: MongoSecurityException             => Unauthorized(security)
    case socket: MongoSocketException                 => Unavailable(socket)
    case selection: MongoTimeoutException             => Unavailable(selection)
    case stepdown: MongoNotPrimaryException           => Unavailable(stepdown)
    case recovering: MongoNodeIsRecoveringException   => Unavailable(recovering)
    case cleared: MongoConnectionPoolClearedException => Unavailable(cleared)
    case closed: MongoServerUnavailableException      => Unavailable(closed)
    case mongo: MongoException                        => byCategory(ErrorCategory.fromErrorCode(mongo.getCode), mongo)
    case other                                        => other

  private[mongo4s] def bulkWriteFailed(bulk: MongoBulkWriteException): BulkWriteFailed =
    BulkWriteFailed(
      bulk.getWriteErrors.asScala.map(e => BulkFailure(e.getIndex, e.getCode, e.getMessage)).toList,
      bulk,
    )

  private def writeConcernFailure(error: WriteConcernError): WriteConcernFailure = WriteConcernFailure(error.getCode, error.getMessage)

  private def byCategory(category: ErrorCategory, error: MongoException): MongoError = category match
    case ErrorCategory.DUPLICATE_KEY     => DuplicateKey(error)
    case ErrorCategory.EXECUTION_TIMEOUT => ExecutionTimeout(error)
    case ErrorCategory.UNCATEGORIZED     =>
      error.getCode match
        case WriteConflictCode                         => WriteConflict(error)
        case UnauthorizedCode | AuthenticationFailCode => Unauthorized(error)
        case _                                         => Failed(error)
