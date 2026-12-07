package dsim

import cats.effect.{IO, Ref}
import cats.syntax.all.*

import scala.concurrent.duration.*

/** Reproducibility, and how failures are reported. */
class DeterminismSuite extends munit.CatsEffectSuite:
  import Framing.*

  /** Many clients racing through a lossy, partitioned network. */
  def busy(sim: Simulation): IO[Int] =
    for
      total <- Ref[IO].of(0)
      _ <- sim.node("server")(env =>
        env.net.datagrams(1).use(e => e.receive.flatMap((from, m) => total.update(_ + 1) *> e.send(from, m)).foreverM)
      )
      _ <- sim.chaos(Chaos(meanTimeBetweenFaults = 100.millis)).surround(
        (1 to 5).toList.parTraverse_(i =>
          sim.run(s"client$i")(env =>
            env.net.datagrams(2).use(e =>
              (1 to 50).toList.traverse_(j => e.send(Address("server", 1), text(s"$i-$j")) *> IO.sleep(7.millis))
            )
          )
        )
      )
      n <- total.get
    yield n

  test("the same seed gives the same run, event for event; other seeds differ") {
    val config = SimConfig(datagramLoss = 0.1, datagramDuplication = 0.1)
    for
      a <- Sim.run(42L, config)(busy)
      b <- Sim.run(42L, config)(busy)
      c <- Sim.run(43L, config)(busy)
    yield
      assertEquals(a.trace, b.trace)
      assertEquals(a.value, b.value)
      assertEquals(a.fingerprint, b.fingerprint)
      assertNotEquals(a.fingerprint, c.fingerprint)
      assert(a.trace.exists(_.kind == "crash") || a.trace.exists(_.kind == "partition"), "chaos injected faults")
  }

  test("check detects code that is not deterministic") {
    val leaky: Simulation => IO[Unit] = sim =>
      sim.run("n")(_ => IO(scala.util.Random.nextInt(1000)).flatMap(n => sim.log(s"unseeded $n")))
    Sim.check(seeds = List(1L))(leaky).attempt.map { r =>
      assert(r.left.exists(_.isInstanceOf[NonDeterminism]), r.toString)
    }
  }

  test("an invariant violation fails with the seed, and the seed reproduces it") {
    // A broken counter: increments are not atomic, so concurrent clients lose updates.
    val scenario: Simulation => IO[Unit] = sim =>
      for
        counter <- Ref[IO].of(0)
        done <- Ref[IO].of(0)
        _ <- sim.invariant("no lost increments")(
          (counter.get, done.get).mapN((c, d) => c == d)
        )
        _ <- (1 to 3).toList.parTraverse_(i =>
          sim.run(s"c$i")(env =>
            (1 to 10).toList.traverse_(_ =>
              counter.get.flatMap(v =>
                env.random.betweenInt(0, 3).flatMap(d => IO.sleep(d.millis)) *> counter.set(v + 1)
              ) *>
                done.update(_ + 1)
            )
          )
        )
      yield ()
    for
      failure <- Sim.check(seeds = 1L to 50L)(scenario).attempt
      f = failure.left.toOption.collect { case f: SimFailure => f }.get
      again <- Sim.run(f.seed)(scenario).attempt
    yield
      assert(f.cause.isInstanceOf[InvariantViolation], f.cause.toString)
      assert(f.getMessage.contains(s"seed ${f.seed}"), f.getMessage)
      val replay = again.left.toOption.collect { case g: SimFailure => g }.get
      assertEquals(replay.trace, f.trace)
  }

  test("a node failing with an exception fails the simulation") {
    Sim.run(1L)(sim =>
      sim.node("n")(_ => IO.raiseError(new IllegalStateException("boom"))) *> IO.sleep(1.second)
    ).attempt.map { r =>
      assert(r.left.exists(e => e.isInstanceOf[SimFailure] && e.getMessage.contains("boom")), r.toString)
    }
  }

  test("deadlocks and runaway scenarios are reported") {
    for
      deadlock <- Sim.run(1L)(sim => sim.run("n")(_ => IO.deferred[Unit].flatMap(_.get))).attempt
      runaway <- Sim.run(1L, timeLimit = 10.minutes)(sim =>
        sim.node("ticker")(_ => IO.sleep(1.second).foreverM) *> IO.never[Unit]
      ).attempt
    yield
      assert(deadlock.left.exists(e => e.asInstanceOf[SimFailure].cause.isInstanceOf[SimDeadlock]), deadlock.toString)
      assert(runaway.left.exists(_.getMessage.contains("time limit")), runaway.toString)
  }

  test("busy loops are reported instead of hanging") {
    Sim.run(1L, SimConfig(maxStepsWithoutTime = 1_000))(sim => sim.run("spin")(_ => IO.unit.foreverM)).attempt.map {
      r =>
        assert(r.left.exists(e => e.asInstanceOf[SimFailure].cause.isInstanceOf[SimLivelock]), r.toString)
    }
  }

  test("an hour of simulated time runs in a moment") {
    for
      start <- IO.realTime
      r <- Sim.run(1L)(sim =>
        sim.node("ticker")(_ => IO.sleep(1.second).foreverM) *> IO.sleep(1.hour - 1.second).as("done")
      )
      end <- IO.realTime
    yield
      assertEquals(r.value, "done")
      assert(end - start < 30.seconds, (end - start).toString)
  }
