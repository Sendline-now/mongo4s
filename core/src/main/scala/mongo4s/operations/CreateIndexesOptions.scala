package mongo4s.operations

import scala.concurrent.duration.FiniteDuration

import com.mongodb.CreateIndexCommitQuorum

final class CreateIndexesOptions private (
    val maxTime: Option[FiniteDuration],
    val commitQuorum: Option[CreateIndexCommitQuorum],
):
  def withMaxTime(value: FiniteDuration): CreateIndexesOptions = copy(maxTime = Some(TimeLimit.millis(value, "maxTime")))

  def withCommitQuorum(value: CreateIndexCommitQuorum): CreateIndexesOptions = copy(commitQuorum = Some(value))

  private def copy(
      maxTime: Option[FiniteDuration] = maxTime,
      commitQuorum: Option[CreateIndexCommitQuorum] = commitQuorum,
  ): CreateIndexesOptions =
    new CreateIndexesOptions(maxTime = maxTime, commitQuorum = commitQuorum)

object CreateIndexesOptions:
  val default: CreateIndexesOptions = new CreateIndexesOptions(maxTime = None, commitQuorum = None)
