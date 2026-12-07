package dsim.internal

import cats.Id
import cats.effect.kernel.Outcome
import cats.effect.kernel.testkit.TestContext
import cats.effect.unsafe.{IORuntime, IORuntimeConfig, Scheduler}
import cats.effect.IO
import dsim.SimConfig

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*

/** Runs a program on a deterministic, single-threaded runtime with virtual time (the same machinery as cats-effect's
  * TestControl), driven synchronously for speed.
  */
private[dsim] final class Driver[A](ctx: TestContext, results: AtomicReference[Option[Outcome[Id, Throwable, A]]]):
  import Driver.Step

  private var lastCheck: FiniteDuration = Duration.Zero

  /** Runs ready fibers and advances time until something needs the caller's attention. */
  def runChunk(config: SimConfig, timeLimit: FiniteDuration, checkInvariants: Boolean): Step =
    var rounds = 0
    var step: Step | Null = null
    while step == null do
      var steps = 0L
      while steps <= config.maxStepsWithoutTime && ctx.tickOne() do steps += 1
      if steps > config.maxStepsWithoutTime then step = Step.Livelock
      else
        results.get() match
          case Some(outcome) => step = Step.Done(outcome)
          case None =>
            if ctx.state.tasks.isEmpty then step = Step.Deadlock
            else
              val wait = ctx.nextInterval()
              val next = ctx.now() + wait
              if next > timeLimit then step = Step.TimeLimit
              else
                if wait > Duration.Zero then ctx.advance(wait)
                if checkInvariants && next - lastCheck >= config.invariantInterval then
                  lastCheck = next
                  step = Step.Check(next)
                else
                  rounds += 1
                  if rounds >= 1000 then step = Step.Continue
    step.nn

private[dsim] object Driver:
  enum Step:
    case Done(outcome: Outcome[Id, Throwable, ?])
    case Deadlock
    case Livelock
    case TimeLimit
    case Check(now: FiniteDuration)
    case Continue

  def start[A](program: IO[A], seed: String): Driver[A] =
    val ctx = TestContext(seed)
    val runtime = IORuntime(
      ctx,
      ctx.deriveBlocking(),
      new Scheduler:
        def sleep(delay: FiniteDuration, task: Runnable): Runnable =
          val cancel = ctx.schedule(delay, task)
          () => cancel()
        def nowMillis(): Long = ctx.now().toMillis
        override def nowMicros(): Long = ctx.now().toMicros
        def monotonicNanos(): Long = ctx.now().toNanos
      ,
      () => (),
      IORuntimeConfig()
    )
    val results = new AtomicReference[Option[Outcome[Id, Throwable, A]]](None)
    program.unsafeRunAsyncOutcome(outcome => results.set(Some(outcome)))(using runtime)
    new Driver(ctx, results)
