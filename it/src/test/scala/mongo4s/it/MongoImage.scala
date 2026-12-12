package mongo4s.it

import org.scalatest.Assertions.assume

object MongoImage:
  val Name: String = sys.env.getOrElse("MONGO4S_TEST_MONGO", "mongo:8.2")

  private val major: Int = Name.split(':').last.takeWhile(_.isDigit).toInt

  def needs(version: Int, what: String): Unit =
    assume(major >= version, s"$what needs MongoDB $version, and the tests run on $Name"): Unit

  def precedes(version: Int, what: String): Unit =
    assume(major < version, s"$what changed in MongoDB $version, and the tests run on $Name"): Unit
