package dsim

import cats.effect.std.Supervisor
import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import cats.~>
import dsim.internal.{Driver, World}

import java.util.Base64
import scala.concurrent.duration.*

/** What a scenario can do with the simulated world. */
trait Simulation:
  def seed: Long

  /** The simulation's random generator, for scenarios that make random choices. */
  def random: SimRandom

  /** Starts a server node running `program`. The program is started again by [[restart]]. */
  def node(name: String)(program: NodeEnv => IO[Unit]): IO[Unit]

  /** Runs a client node until `program` completes, and returns its result. */
  def run[A](name: String)(program: NodeEnv => IO[A]): IO[A]

  /** Kills a node at once: its connections are reset, its unsynced disk writes are lost, its fibers are cancelled and
    * any of their operations fail.
    */
  def crash(name: String): IO[Unit]

  /** Starts a crashed node again, with the durable content of its disk. */
  def restart(name: String): IO[Unit]

  /** Nodes of `a` and nodes of `b` can not reach each other until [[heal]]. Connections between them are reset; new
    * ones time out; datagrams are dropped.
    */
  def partition(a: Set[String], b: Set[String]): IO[Unit]

  /** Cuts one node from every other node, including nodes started later, until [[heal]]. */
  def isolate(name: String): IO[Unit]

  /** Removes every partition. */
  def heal: IO[Unit]

  /** Injects random crashes and partitions while the resource is in use. When it is released, partitions are healed and
    * crashed nodes restarted, so the scenario can check that the system recovers.
    */
  def chaos(chaos: Chaos = Chaos()): Resource[IO, Unit]

  /** Registers a property checked periodically and at the end of the scenario. */
  def invariant(name: String)(check: IO[Boolean]): IO[Unit]

  def log(message: String): IO[Unit]
  def trace: IO[Vector[Event]]
  def nodeNames: List[String]

/** Deterministic simulation of distributed cats-effect programs.
  *
  * {{{
  * Sim.check(seeds = 1L to 500L) { sim =>
  *   for
  *     _ <- sim.node("server")(env => Server.run(env))
  *     _ <- sim.chaos().surround(sim.run("client")(env => Client.workload(env)))
  *     n <- sim.run("checker")(env => Client.count(env))
  *   yield assertEquals(n, 100)
  * }
  * }}}
  *
  * Everything runs on a cats-effect test runtime (`TestContext`): time is virtual (a simulated hour takes milliseconds)
  * and every random decision, including the order in which ready fibers run, comes from the seed. A failing seed
  * reproduces the same run, event for event.
  */
object Sim:

  /** Virtual time after which a scenario that has not finished fails. */
  val DefaultTimeLimit: FiniteDuration = 1.hour

  private def testControlSeed(seed: Long): String =
    Base64.getEncoder.encodeToString(seed.toString.getBytes("UTF-8"))

  /** Runs `scenario` once with `seed`. Fails with [[SimFailure]] (carrying the trace) when the scenario, an invariant
    * or a node fails, on deadlock, or after `timeLimit` of virtual time.
    */
  def run[A](seed: Long, config: SimConfig = SimConfig(), timeLimit: FiniteDuration = DefaultTimeLimit)(
      scenario: Simulation => IO[A]
  ): IO[SimResult[A]] =
    IO(new World(seed, config)).flatMap { world =>
      val program: IO[A] =
        (Supervisor[IO](await = false), Resource.eval(Deferred[IO, Throwable])).tupled.use { (supervisor, failure) =>
          IO(world.start(supervisor, failure)) *>
            IO.race(failure.get.flatMap(IO.raiseError[A]), scenario(world).flatTap(_ => world.checkInvariants))
              .map(_.fold(identity, identity))
        }

      IO(Driver.start(program, testControlSeed(seed)))
        .flatMap(driver => drive(driver, world, config, timeLimit))
        .map(a => SimResult(seed, a, world.traceSnapshot))
        .adaptError {
          case e: SimFailure => e
          case e => new SimFailure(seed, e, world.traceSnapshot)
        }
    }

  /** Advances the simulation in synchronous chunks; between chunks, runs invariant checks on the outer runtime and lets
    * it handle cancellation.
    */
  private def drive[A](driver: Driver[A], world: World, config: SimConfig, timeLimit: FiniteDuration): IO[A] =
    IO(driver.runChunk(config, timeLimit, world.hasInvariants)).flatMap {
      case Driver.Step.Done(outcome) =>
        outcome.mapK(idToIO).embed(IO.raiseError(new java.util.concurrent.CancellationException)).map(_.asInstanceOf[A])
      case Driver.Step.Deadlock => IO.raiseError(new SimDeadlock)
      case Driver.Step.Livelock => IO.raiseError(new SimLivelock(config.maxStepsWithoutTime))
      case Driver.Step.TimeLimit => IO.raiseError(new RuntimeException(s"Virtual time limit of $timeLimit exceeded"))
      case Driver.Step.Check(now) => world.checkInvariantsAt(now) *> IO.cede *> drive(driver, world, config, timeLimit)
      case Driver.Step.Continue => IO.cede *> drive(driver, world, config, timeLimit)
    }

  private val idToIO: cats.Id ~> IO = new (cats.Id ~> IO):
    def apply[X](x: X): IO[X] = IO.pure(x)

  /** Runs `scenario` for every seed and fails with the first [[SimFailure]]. The first seed is run twice to check that
    * the scenario is deterministic (see [[NonDeterminism]]).
    */
  def check(
      seeds: Iterable[Long] = 1L to 100L,
      config: SimConfig = SimConfig(),
      timeLimit: FiniteDuration = DefaultTimeLimit,
      verifyDeterminism: Boolean = true
  )(scenario: Simulation => IO[Unit]): IO[CheckReport] =
    val all = seeds.toList
    val determinism: IO[Unit] = all.headOption match
      case Some(first) if verifyDeterminism =>
        (
          run(first, config, timeLimit)(scenario).attempt,
          run(first, config, timeLimit)(scenario).attempt
        ).tupled.flatMap {
          (a, b) =>
            val ta = a.fold(failureTrace, _.trace)
            val tb = b.fold(failureTrace, _.trace)
            if ta == tb then IO.unit
            else
              val i = ta.zip(tb).indexWhere(_ != _) match
                case -1 => math.min(ta.size, tb.size)
                case n => n
              IO.raiseError(new NonDeterminism(first, i, ta.lift(i), tb.lift(i)))
        }
      case _ => IO.unit
    determinism *> all.traverse(seed => run(seed, config, timeLimit)(scenario).map(_.trace.size)).map { sizes =>
      CheckReport(all.size, sizes.sum.toLong)
    }

  private def failureTrace(e: Throwable): Vector[Event] = e match
    case f: SimFailure => f.trace :+ Event(Duration.Zero, "failure", String.valueOf(f.cause))
    case other => Vector(Event(Duration.Zero, "failure", other.toString))

/** Summary of a successful [[Sim.check]]. */
final case class CheckReport(runs: Int, events: Long)
