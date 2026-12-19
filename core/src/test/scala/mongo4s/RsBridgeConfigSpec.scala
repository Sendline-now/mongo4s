package mongo4s

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.given

final class RsBridgeConfigSpec extends AnyWordSpec, Matchers:

  "RsBridgeConfig" should {

    "carry the driver's own defaults" in {
      RsBridgeConfig.default.bufferSize shouldBe 256
      RsBridgeConfig.default.maxBufferSize shouldBe 4096
      RsBridgeConfig.default.timeout shouldBe None
      RsBridgeConfig.default.strictSingleResult shouldBe false
    }

    "keep the fields a builder did not touch" in {
      val configured = RsBridgeConfig.default.withBufferSize(512).withTimeout(5.seconds)

      configured.bufferSize shouldBe 512
      configured.timeout shouldBe Some(5.seconds)
      configured.strictSingleResult shouldBe false
    }

    "drop a timeout that was set" in {
      RsBridgeConfig.default.withTimeout(5.seconds).withoutTimeout.timeout shouldBe None
    }

    "refuse a timeout that would fail every operation before it starts" in {
      an[IllegalArgumentException] should be thrownBy RsBridgeConfig.default.withTimeout(0.seconds)
      an[IllegalArgumentException] should be thrownBy RsBridgeConfig.default.withTimeout(0.millis - 5.millis)
    }

    "refuse a buffer size that would stall the first stream using it" in {
      intercept[IllegalArgumentException](RsBridgeConfig.default.withBufferSize(0))
      intercept[IllegalArgumentException](RsBridgeConfig.default.withBufferSize(-1))
    }

    "hold a stream to one buffer size when given only one, and let it grow when given two" in {
      val fixed   = RsBridgeConfig.default.withBufferSize(512)
      val growing = RsBridgeConfig.default.withBufferSize(64, growingTo = 1024)

      (fixed.bufferSize, fixed.maxBufferSize) shouldBe (512, 512)
      (growing.bufferSize, growing.maxBufferSize) shouldBe (64, 1024)
    }

    "refuse a buffer that would grow to less than it starts with" in {
      intercept[IllegalArgumentException](RsBridgeConfig.default.withBufferSize(512, growingTo = 256))
    }

    "supply the default through the companion's given" in {
      summon[RsBridgeConfig].bufferSize shouldBe RsBridgeConfig.default.bufferSize
    }
  }
