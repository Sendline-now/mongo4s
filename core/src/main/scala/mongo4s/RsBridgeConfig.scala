package mongo4s

import scala.concurrent.duration.{Duration, FiniteDuration}

final class RsBridgeConfig private (
    val bufferSize: Int,
    val maxBufferSize: Int,
    val timeout: Option[FiniteDuration],
    val strictSingleResult: Boolean,
):
  require(bufferSize > 0, s"RsBridgeConfig.bufferSize must be positive, got $bufferSize")
  require(maxBufferSize >= bufferSize, s"RsBridgeConfig.maxBufferSize must be at least bufferSize, which is $bufferSize, got $maxBufferSize")
  require(timeout.forall(_ > Duration.Zero), s"RsBridgeConfig.timeout must be positive, got ${timeout.mkString}")

  def withBufferSize(value: Int): RsBridgeConfig = copy(bufferSize = value, maxBufferSize = value)

  def withBufferSize(value: Int, growingTo: Int): RsBridgeConfig = copy(bufferSize = value, maxBufferSize = growingTo)

  def withTimeout(value: FiniteDuration): RsBridgeConfig = copy(timeout = Some(value))

  def withoutTimeout: RsBridgeConfig = copy(timeout = None)

  def withStrictSingleResult: RsBridgeConfig = copy(strictSingleResult = true)

  private def copy(
      bufferSize: Int = bufferSize,
      maxBufferSize: Int = maxBufferSize,
      timeout: Option[FiniteDuration] = timeout,
      strictSingleResult: Boolean = strictSingleResult,
  ): RsBridgeConfig =
    new RsBridgeConfig(
      bufferSize = bufferSize,
      maxBufferSize = maxBufferSize,
      timeout = timeout,
      strictSingleResult = strictSingleResult,
    )

object RsBridgeConfig:
  val default: RsBridgeConfig =
    new RsBridgeConfig(
      bufferSize = 256,
      maxBufferSize = 4096,
      timeout = None,
      strictSingleResult = false,
    )

  given RsBridgeConfig = default
