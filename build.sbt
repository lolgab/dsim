// Built with the Scala 3.9 LTS: every user on 3.9 or newer can consume it.
val scala3Lts = "3.9.0"
// Newest Scala 3, tested in CI.
val scala3Next = "3.10.1"

val catsEffectVersion = "3.7.1"
val fs2Version = "3.16.0"
val munitVersion = "1.3.6"
val munitCatsEffectVersion = "2.2.1"

ThisBuild / organization := "com.github.lolgab"
ThisBuild / homepage := Some(uri("https://github.com/lolgab/dsim"))
ThisBuild / licenses := List(License.Apache2)
ThisBuild / developers := List(
  Developer("lolgab", "Lorenzo Gabriele", "", uri("https://github.com/lolgab"))
)
ThisBuild / scmInfo := Some(ScmInfo(uri("https://github.com/lolgab/dsim"), "scm:git:git@github.com:lolgab/dsim.git"))
ThisBuild / scalaVersion := scala3Lts
ThisBuild / crossScalaVersions := Seq(scala3Lts, scala3Next)
ThisBuild / versionScheme := Some("early-semver")

val noPublish = Seq(publish / skip := true, mimaPreviousArtifacts := Set.empty)

lazy val root = project
  .in(file("."))
  .aggregate(core.jvm, core.js, core.native)
  .settings(name := "dsim-root")
  .settings(noPublish)

lazy val core = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("modules/core"))
  .settings(
    name := "dsim-core",
    description :=
      "Deterministic simulation testing for cats-effect: many nodes, a simulated network and disks, faults, one seed.",
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Wunused:imports"),
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-effect" % catsEffectVersion,
      // Only TestContext is used: it needs nothing from scalacheck, so users do not get it.
      ("org.typelevel" %% "cats-effect-kernel-testkit" % catsEffectVersion).excludeAll(ExclusionRule("org.scalacheck")),
      "co.fs2" %% "fs2-io" % fs2Version,
      "org.scalameta" %% "munit" % munitVersion % Test,
      "org.typelevel" %% "munit-cats-effect" % munitCatsEffectVersion % Test
    ),
    // Binary compatibility checks start automatically after the first stable release tag.
    mimaPreviousArtifacts := previousStableVersion.value.map(v => organization.value %% moduleName.value % v).toSet
  )
  .jsSettings(
    mimaPreviousArtifacts := Set.empty,
    scalaJSLinkerConfig ~= (_.withModuleKind(ModuleKind.CommonJSModule))
  )
  .nativeSettings(mimaPreviousArtifacts := Set.empty)
