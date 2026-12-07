# dsim

**Deterministic simulation testing for cats-effect.** Run a whole distributed system (several
services, the network between them, their disks) inside one test. Inject latency, packet loss,
partitions and crashes, and replay any failure exactly from its seed.

This is the technique behind [FoundationDB](https://apple.github.io/foundationdb/testing.html)
and [TigerBeetle](https://tigerbeetle.com/), and Rust's
[madsim](https://github.com/madsim-rs/madsim) and [turmoil](https://github.com/tokio-rs/turmoil),
brought to Scala. Martin Fowler's
[article](https://martinfowler.com/articles/deterministic-simulation-testing.html) explains why
it finds bugs that no other test finds.

```scala
import dsim.*

// KvServer and Client are your code, written against dsim's NodeEnv.
Sim.check(seeds = 1L to 500L, SimConfig(datagramLoss = 0.2)) { sim =>
  for
    _ <- sim.node("kv")(env => KvServer.run(env))                // a server, restartable after crashes
    _ <- sim.chaos().surround(                                    // random crashes and partitions...
           sim.run("client")(env => Client.writeAll(env, 1 to 100)))
    n <- sim.run("checker")(env => Client.count(env))             // ...then check the system recovered
  yield assert(n == 100)
}
```

When a seed fails:

```
dsim.SimFailure: Simulation failed with seed 21: acknowledged writes lost: k2
Reproduce it with Sim.run(seed = 21L)(...). Last events:
     78.352 ms  crash      kv
     78.352 ms  reset      #1 writer:40001 <-> kv:9000 (kv is down)
     ...
   2499.651 ms  accept     #61 reader:40061 -> kv:9000
   2536.630 ms  exit       reader
```

(This is the real output of the key-value store example in the tests, which acknowledges writes
before syncing them.)

`Sim.run(seed = 21L)(scenario)` replays that run event for event: same interleavings, same
packet losses, same crash instant. Add logging, fix the bug, and run it again.

## How it works

- **Programs use a small environment instead of the real world.** A node program receives a
  `NodeEnv` with `net` (TCP-like streams that are fs2 `Socket[IO]`s, plus datagrams), `disk`,
  `random` and `buggify`. In tests `Sim` provides simulated ones; in production `NodeEnv.real`
  provides fs2 sockets and files. The program code is the same.
- **Everything runs on one deterministic runtime.** dsim runs the scenario on cats-effect's test
  runtime (`TestContext`): time is virtual, so `IO.sleep(1.hour)` takes no real time. Every
  random decision comes from the seed: latencies, losses, fault timing, and the order in which
  ready fibers run.
- **Faults are realistic.**
  - Latency is random but per-connection ordered.
  - Datagrams can be lost, duplicated and reordered.
  - Partitions reset connections, make new connections time out, and drop datagrams.
  - A crash kills a node at once: connections reset, fibers cancelled, unsynced disk writes lost
    (possibly torn). Fibers that outlive the crash are fenced: every operation they try fails.
    `restart` brings the node back with its durable disk content.

## Usage

```scala
libraryDependencies += "com.github.lolgab" %% "dsim-core" % "<version>"   // JVM, Scala.js, Scala Native
```

Requires Scala 3.9+ and cats-effect 3.7. With sbt 1, use `%%%` for Scala.js and Scala Native.

### Writing programs

```scala
def server(env: NodeEnv): IO[Unit] =
  env.net.bind(9000).use(_.serve { socket =>        // socket: fs2.io.net.Socket[IO]
    socket.reads.through(handle(env)).through(socket.writes).compile.drain
  })

def client(env: NodeEnv): IO[Unit] =
  env.net.connect(Address("server", 9000)).use(socket => ...)
```

| `NodeEnv` member | Gives |
| --- | --- |
| `net.bind(port)` | a `Listener`: `accept` (one connection) or `serve(handler)` (all, one fiber each) |
| `net.connect(address)` | an fs2 `Socket[IO]` |
| `net.datagrams(port)` | `send(to, bytes)` and `receive` |
| `disk` | `read`, `write`, `append`, `sync` (fsync), `delete`, `list` |
| `random` | a `cats.effect.std.Random[IO]`, seeded in simulations |
| `buggify(p)(fault)` | runs `fault` with probability `p`, only in simulations, as in FoundationDB |

Use `IO.sleep`, `IO.realTime` and `IO.monotonic` for time: they are virtual in simulations.

### Writing scenarios

| `Simulation` member | Does |
| --- | --- |
| `node(name)(program)` | starts a server node; `crash` and `restart` apply to it |
| `run(name)(program)` | runs a client node to completion and returns its result |
| `crash(name)` / `restart(name)` | kill / restart a node |
| `partition(a, b)` / `isolate(name)` / `heal` | cut the network between groups of nodes |
| `chaos(Chaos(...))` | random crashes and partitions while the resource is open; healed and restarted on release |
| `invariant(name)(check)` | a property checked every `invariantInterval` of virtual time and at the end |
| `random`, `log`, `trace` | the seeded generator, trace annotations, and the trace so far |

### Running

| Call | Does |
| --- | --- |
| `Sim.run(seed, config)(scenario)` | one run; `SimResult` has the value, the trace and a fingerprint |
| `Sim.check(seeds, config)(scenario)` | many runs; fails with the first `SimFailure`. The first seed runs twice to check determinism. |

`SimConfig` sets latency bounds, datagram loss and duplication, connect timeout, torn writes, the
invariant interval and whether node exceptions fail the run. `Chaos` sets the fault rate, the
fault mix and the downtime and partition lengths.

### Failures dsim reports

| Failure | Meaning |
| --- | --- |
| `SimFailure(seed, cause, trace)` | wraps every failure, with the seed and the last events |
| `InvariantViolation` | a registered invariant returned false |
| `SimDeadlock` | nothing can run and no timer is pending: every fiber waits for something that never happens |
| `SimLivelock` | fibers keep running without time passing: a loop that never waits (for example one that ignores end of stream) |
| `NonDeterminism` | the same seed produced two different runs; the message shows the first differing event |
| time limit exceeded | the scenario did not finish within `timeLimit` of virtual time (default 1 hour) |

## Determinism rules

A run is reproducible when everything that varies goes through the simulation. `Sim.check`
detects violations.

- Use `env.random`, not `scala.util.Random` or `UUID.randomUUID()`.
- Use `IO.sleep` / `IO.realTime`, not `System.currentTimeMillis` or `Thread.sleep`.
- Use `env.net` and `env.disk`, not real sockets or files.
- Do not use real threads: `IO.blocking` and `evalOn` with other executors break the simulation.
- Iterate collections in a defined order; avoid identity hash codes.

## Platforms

`dsim-core` is published for the JVM, Scala.js (Node.js) and Scala Native, and the whole test
suite runs on all three. The Scala.js linker must output CommonJS or ES modules (fs2 uses Node.js
modules).

## Limitations

- Programs must use `NodeEnv`. Libraries that open their own connections through fs2's `Network`
  (http4s Ember, skunk) can't be simulated yet: `Network` is a sealed trait in fs2.
- All nodes share one clock: no clock skew yet.
- Disk faults are lost and torn writes; no bit corruption or `fsync` errors yet.
- `IO` only, not tagless `F[_]`.
- Runs are sequential; a busy loop is reported, not interrupted mid-step.

## Development

```bash
sbt test                                    # JVM, Scala.js and Scala Native
sbt coreJVM/testFull                         # sbt 2 caches test results: testFull forces a run
sbt scalafmtAll
```

### Releasing

Pushing a tag `vX.Y.Z` runs the release workflow (sbt-ci-release to Maven Central through the
Central Portal). The repository needs the secrets `SONATYPE_USERNAME`, `SONATYPE_PASSWORD`,
`PGP_SECRET` (`gpg --armor --export-secret-keys <KEY_ID> | base64`) and `PGP_PASSPHRASE`.

## License

Apache License 2.0.
