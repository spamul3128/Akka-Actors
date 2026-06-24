ThisBuild / scalaVersion := "2.13.12"

lazy val root = (project in file("."))
  .settings(
    name := "Akka-Actors",
    libraryDependencies ++= Seq(
      // ── Runtime ────────────────────────────────────────────────────────
      "com.typesafe.akka" %% "akka-actor"     % "2.6.21",
      "com.typesafe.akka" %% "akka-slf4j"     % "2.6.21",
      "ch.qos.logback"     % "logback-classic" % "1.2.13",

      // ── Test ────────────────────────────────────────────────────────────
      "com.typesafe.akka" %% "akka-testkit"   % "2.6.21"  % Test,
      "org.scalatest"     %% "scalatest"       % "3.2.17"  % Test
    )
  )
