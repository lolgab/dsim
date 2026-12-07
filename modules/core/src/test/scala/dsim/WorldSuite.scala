package dsim

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import fs2.Chunk

import java.io.IOException
import scala.concurrent.duration.*

/** The behaviour of the simulated network and disks. */
class WorldSuite extends munit.CatsEffectSuite:
  import Framing.*

  def echoServer(env: NodeEnv): IO[Unit] =
    env.net.bind(80).use(_.serve { socket =>
      receive(socket).flatMap(_.traverse(m => send(socket, s"echo $m")).map(_.isDefined)).iterateWhile(identity).void
    })

  test("stream connections deliver data in order, with virtual latency") {
    Sim
      .run(seed = 1L, SimConfig(minLatency = 10.millis, maxLatency = 10.millis)) { sim =>
        sim.node("server")(echoServer) *>
          sim.run("client") { env =>
            env.net.connect(Address("server", 80)).use { s =>
              for
                start <- IO.monotonic
                replies <- (1 to 5).toList.traverse(i => send(s, s"m$i") *> receive(s))
                end <- IO.monotonic
              yield (replies, end - start)
            }
          }
      }
      .map { result =>
        val (replies, elapsed) = result.value
        assertEquals(replies, (1 to 5).toList.map(i => Some(s"echo m$i")))
        assertEquals(elapsed, 100.millis) // 5 round trips of 2 x 10 ms, in virtual time
      }
  }

  test("connecting to a missing listener is refused; to a partitioned node times out") {
    Sim.run(seed = 2L) { sim =>
      for
        _ <- sim.node("server")(echoServer)
        refused <- sim.run("a")(env => env.net.connect(Address("server", 81)).use_.attempt)
        _ <- sim.isolate("server")
        before <- IO.monotonic
        timedOut <- sim.run("b")(env => env.net.connect(Address("server", 80)).use_.attempt)
        after <- IO.monotonic
        _ <- sim.heal
        ok <- sim.run("c")(env => env.net.connect(Address("server", 80)).use(s => send(s, "hi") *> receive(s)))
      yield
        assert(refused.left.exists(_.isInstanceOf[ConnectFailed]), refused.toString)
        assert(timedOut.left.exists(_.getMessage.contains("timed out")), timedOut.toString)
        assert(after - before >= SimConfig().connectTimeout)
        assertEquals(ok, Some("echo hi"))
    }
  }

  test("partitions and crashes reset open connections") {
    Sim.run(seed = 3L) { sim =>
      for
        _ <- sim.node("server")(echoServer)
        afterPartition <- sim.run("client") { env =>
          env.net.connect(Address("server", 80)).use { s =>
            send(s, "one") *> receive(s) *> sim.partition(Set("client"), Set("server")) *>
              (send(s, "two") *> receive(s)).attempt
          }
        }
        _ <- sim.heal
        afterCrash <- sim.run("client2") { env =>
          env.net.connect(Address("server", 80)).use { s =>
            send(s, "one") *> receive(s) *> sim.crash("server") *> receive(s).attempt
          }
        }
      yield
        assert(afterPartition.left.exists(_.isInstanceOf[IOException]), afterPartition.toString)
        assert(afterCrash.left.exists(_.getMessage.contains("server is down")), afterCrash.toString)
    }
  }

  test("fibers that outlive a crash are fenced; the restarted node works") {
    Sim.run(seed = 4L) { sim =>
      for
        zombie <- cats.effect.Deferred[IO, Either[Throwable, Option[Chunk[Byte]]]]
        boots <- Ref[IO].of(0)
        _ <- sim.node("db") { env =>
          // A leaked fiber: not cancelled with the node, it keeps running after the crash.
          boots.update(_ + 1) *> (IO.sleep(1.second) *> env.disk.read("x")).attempt.flatMap(zombie.complete).start *>
            IO.never
        }
        _ <- IO.sleep(100.millis) *> sim.crash("db") *> sim.restart("db")
        z <- zombie.get
        n <- boots.get
      yield
        assert(z.left.exists(_.getMessage.contains("db is down")), z.toString)
        assertEquals(n, 2)
    }
  }

  test("durability: only synced data survives a crash; torn appends keep a prefix") {
    def scenario(torn: Boolean) =
      Sim.run(seed = 5L, SimConfig(tornWrites = torn)) { sim =>
        for
          seen <- Ref[IO].of(List.empty[(Option[String], Option[String])])
          _ <- sim.node("db") { env =>
            for
              log <- env.disk.read("log")
              other <- env.disk.read("other")
              _ <- seen.update(_ :+ ((log.map(string), other.map(string))))
              _ <- IO.whenA(log.isEmpty) {
                env.disk.append("log", text("synced;")) *> env.disk.sync("log") *>
                  env.disk.append("log", text("lost-or-torn;")) *>
                  env.disk.write("other", text("never synced"))
              }
              _ <- IO.never[Unit]
            yield ()
          }
          _ <- IO.sleep(10.millis) *> sim.crash("db") *> sim.restart("db") *> IO.sleep(10.millis)
          result <- seen.get
        yield result
      }
    for
      strict <- scenario(torn = false)
      torn <- scenario(torn = true)
    yield
      assertEquals(strict.value.last, (Some("synced;"), None))
      val tornLog = torn.value.last._1.get
      assert(tornLog.startsWith("synced;") && "synced;lost-or-torn;".startsWith(tornLog), tornLog)
  }

  test("datagrams: loss and duplication follow the configuration") {
    val config = SimConfig(datagramLoss = 0.3, datagramDuplication = 0.2)
    Sim
      .run(seed = 6L, config) { sim =>
        for
          received <- Ref[IO].of(0)
          _ <- sim.node("sink")(env => env.net.datagrams(53).use(e => (e.receive *> received.update(_ + 1)).foreverM))
          _ <- sim.run("source")(env =>
            env.net.datagrams(1000).use(e =>
              (1 to 1000).toList.traverse_(i => e.send(Address("sink", 53), text(i.toString)))
            )
          )
          _ <- IO.sleep(1.second)
          n <- received.get
        yield n
      }
      .map { r =>
        // expected: 1000 * 0.7 * 1.2 = 840
        assert(r.value > 760 && r.value < 920, r.value.toString)
        assertEquals(
          r.trace.count(_.detail.contains("(loss)")),
          1000 - r.trace.count(e => e.kind == "datagram" && !e.detail.contains("duplicate"))
        )
      }
  }

  test("buggify runs only in simulations, at the given rate") {
    Sim
      .run(seed = 7L) { sim =>
        sim.run("n")(env =>
          Ref[IO].of(0).flatMap(c => (1 to 1000).toList.traverse_(_ => env.buggify(0.1)(c.update(_ + 1))) *> c.get)
        )
      }
      .map(r => assert(r.value > 60 && r.value < 140, r.value.toString))
  }
