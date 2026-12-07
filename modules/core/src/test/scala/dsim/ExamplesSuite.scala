package dsim

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import fs2.Chunk

import scala.concurrent.duration.*

/** Classic distributed-systems bugs that pass ordinary tests and that simulation finds. */
class ExamplesSuite extends munit.CatsEffectSuite:
  import Framing.*

  // Hundreds of simulations per test: Scala Native debug builds and Node.js need more than 30 s.
  override def munitIOTimeout: Duration = 5.minutes

  // -------------------------------------------------------------------------------------------
  // 1. Retries over an unreliable network: without deduplication, increments are applied twice.

  object Counter:
    def server(deduplicate: Boolean)(env: NodeEnv): IO[Unit] =
      (Ref[IO].of(0), Ref[IO].of(Set.empty[String])).tupled.flatMap { (count, seen) =>
        env.net.datagrams(7000).use { e =>
          e.receive.flatMap { (from, bytes) =>
            string(bytes).split(':').toList match
              case List("inc", id) =>
                val apply =
                  if deduplicate then
                    seen.modify(s => (s + id, !s(id))).flatMap(fresh => count.update(_ + 1).whenA(fresh))
                  else count.update(_ + 1)
                apply *> e.send(from, text(s"ok:$id"))
              case List("get", id) => count.get.flatMap(n => e.send(from, text(s"count:$id:$n")))
              case _ => IO.unit
          }.foreverM
        }
      }

    /** Sends `request` until a reply starting with `expect` arrives. */
    def call(e: DatagramEndpoint, request: String, expect: String): IO[String] =
      val attempt = e.send(Address("server", 7000), text(request)) *>
        e.receive.map((_, b) => string(b)).iterateUntil(_.startsWith(expect)).timeout(50.millis)
      attempt.handleErrorWith(_ => call(e, request, expect))

    def client(env: NodeEnv): IO[Int] =
      env.net.datagrams(9000).use { e =>
        (1 to 20).toList.traverse_(i => call(e, s"inc:$i", s"ok:$i")) *>
          call(e, "get:final", "count:final:").map(_.split(':').last.toInt)
      }

    def scenario(deduplicate: Boolean)(sim: Simulation): IO[Unit] =
      sim.node("server")(server(deduplicate)) *>
        sim.run("client")(client).flatMap(n =>
          IO.raiseUnless(n == 20)(new AssertionError(s"counter is $n, expected 20"))
        )

  val lossy = SimConfig(datagramLoss = 0.2, datagramDuplication = 0.05)

  test("retries without deduplication: simulation finds the double increments") {
    Sim.check(seeds = 1L to 100L, lossy)(Counter.scenario(deduplicate = false)).attempt.map { r =>
      val failure = r.left.toOption.collect { case f: SimFailure => f }
      assert(failure.exists(_.cause.getMessage.contains("expected 20")), r.toString)
    }
  }

  test("retries with deduplication: correct on every seed") {
    Sim.check(seeds = 1L to 100L, lossy)(Counter.scenario(deduplicate = true)).map(r => assertEquals(r.runs, 100))
  }

  test("the same counter passes a test without faults") {
    Sim.check(seeds = 1L to 20L)(Counter.scenario(deduplicate = false)).map(r => assertEquals(r.runs, 20))
  }

  // -------------------------------------------------------------------------------------------
  // 2. A key-value store that acknowledges writes before they are durable loses them on a crash.

  object Kv:
    def server(syncBeforeAck: Boolean)(env: NodeEnv): IO[Unit] =
      for
        log <- env.disk.read("wal")
        initial = log.fold(Map.empty[String, String]) { bytes =>
          string(bytes).split('\n').toList.filter(_.contains('=')).map(_.split("=", 2)).collect { case Array(k, v) =>
            k -> v
          }.toMap
        }
        state <- Ref[IO].of(initial)
        // Group commit: a background fiber syncs the log every 20 ms.
        flusher = (IO.sleep(20.millis) *> env.disk.sync("wal")).foreverM.void
        _ <- (if syncBeforeAck then IO.never[Unit] else flusher).background.surround {
          env.net.bind(9000).use(_.serve { socket =>
            receive(socket).flatMap {
              case Some(s"put $key $value") =>
                env.disk.append("wal", text(s"$key=$value\n")) *>
                  env.disk.sync("wal").whenA(syncBeforeAck) *>
                  state.update(_ + (key -> value)) *> send(socket, "ok").as(true)
              case Some(s"get $key") => state.get.flatMap(s => send(socket, s.getOrElse(key, "<none>"))).as(true)
              case _ => IO.pure(false) // end of stream
            }.iterateWhile(identity).void
          })
        }
      yield ()

    /** One request on a fresh connection, retried until the server answers. */
    def request(env: NodeEnv, message: String): IO[String] =
      env.net
        .connect(Address("kv", 9000))
        .use(s => send(s, message) *> receive(s))
        .flatMap(IO.fromOption(_)(new java.io.IOException("no answer")))
        .handleErrorWith(_ => IO.sleep(30.millis) *> request(env, message))

    def scenario(syncBeforeAck: Boolean)(sim: Simulation): IO[Unit] =
      for
        _ <- sim.node("kv")(server(syncBeforeAck))
        crashAt = sim.random.between(10.millis, 200.millis)
        crasher <- (IO.sleep(crashAt) *> sim.crash("kv") *> IO.sleep(50.millis) *> sim.restart("kv")).start
        acknowledged <-
          sim.run("writer")(env => (1 to 30).toList.traverse(i => request(env, s"put k$i v$i").as(s"k$i")))
        _ <- crasher.join
        lost <- sim.run("reader")(env => acknowledged.filterA(k => request(env, s"get $k").map(_ == "<none>")))
        _ <- IO.raiseWhen(lost.nonEmpty)(new AssertionError(s"acknowledged writes lost: ${lost.mkString(", ")}"))
      yield ()

  test("acknowledging before fsync: simulation finds lost writes after a crash") {
    Sim.check(seeds = 1L to 100L)(Kv.scenario(syncBeforeAck = false)).attempt.map { r =>
      val failure = r.left.toOption.collect { case f: SimFailure => f }
      assert(failure.exists(_.cause.getMessage.contains("acknowledged writes lost")), r.toString)
      // The trace tells the story: the crash happened between the acknowledgement and the sync.
      assert(failure.exists(_.trace.exists(_.kind == "crash")))
    }
  }

  test("fsync before acknowledging: no lost writes on any seed") {
    Sim.check(seeds = 1L to 100L)(Kv.scenario(syncBeforeAck = true)).map(r => assertEquals(r.runs, 100))
  }

  test("chaos: random crashes and partitions while clients write; the store recovers") {
    Sim.check(seeds = 1L to 30L) { sim =>
      for
        _ <- sim.node("kv")(Kv.server(syncBeforeAck = true))
        written <- sim.chaos(Chaos(
          meanTimeBetweenFaults = 300.millis,
          maxDowntime = 300.millis,
          maxPartition = 300.millis
        )).surround(
          sim.run("writer")(env => (1 to 20).toList.traverse(i => Kv.request(env, s"put c$i x$i").as(s"c$i")))
        )
        values <- sim.run("reader")(env => written.traverse(k => Kv.request(env, s"get $k")))
        _ <- IO.raiseUnless(values == (1 to 20).map(i => s"x$i").toList)(new AssertionError(values.toString))
      yield ()
    }.map(r => assertEquals(r.runs, 30))
  }

  test("text helpers") { assertEquals(string(Chunk.array("hé".getBytes("UTF-8"))), "hé") }
