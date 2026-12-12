lazy val mongo4sVersion = sys.env.getOrElse("MONGO4S_VERSION", "7.0.0")

name         := "mongo4s-consumer"
scalaVersion := sys.env.getOrElse("CONSUMER_SCALA", "3.9.0")

scalacOptions ++= Seq("-Werror", "-deprecation", "-feature", "-unchecked", "-Wunused:all", "-Wvalue-discard")

resolvers ++= sys.env.get("MONGO4S_REPOSITORY").map(path => "mongo4s" at file(path).toURI.toString)

libraryDependencies ++= Seq(
  "now.sendline" %% "mongo4s-cats"         % mongo4sVersion,
  "now.sendline" %% "mongo4s-zio"          % mongo4sVersion,
  "now.sendline" %% "mongo4s-rapid"        % mongo4sVersion,
  "now.sendline" %% "mongo4s-repositories" % mongo4sVersion,
  "now.sendline" %% "mongo4s-testkit"      % mongo4sVersion,
)
