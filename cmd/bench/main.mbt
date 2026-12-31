///|
priv struct Counter(Int32)

///|
impl @ra.Machine for Counter with fn apply(self, _, _) {
  (Counter(self.0 + 1), "ok", [])
}

///|
impl @ra.Machine for Counter with fn snapshot(self) {
  self.0.to_string()
}

///|
impl @ra.Machine for Counter with fn restore(_, _) {
  fail("benchmark does not take snapshots")
}

///|
/// In-process message delivery. Storage is real, one fsync per dirty turn.
/// Include all follower work and drain the network before starting a new wave.
async fn drain(nodes : Array[@runtime.Node[Counter]]) -> Int32 {
  let mut replies = 0
  for turn = 0; turn < 64; turn = turn + 1 {
    let mut worked = false
    for node in nodes {
      if node.step() is Some(outputs) {
        worked = true
        for output in outputs {
          match output {
            Send(p) => {
              guard nodes[p.to - 1].post(p.group, Receive(p)) else {
                fail("mailbox full")
              }
            }
            Reply(_, _, _) => replies += 1
            _ => fail("unexpected output")
          }
        }
      }
    }
    if !worked {
      return replies
    }
  }
  fail("network did not quiesce")
}

///|
async fn main {
  let root = @fs.tmpdir(prefix="ra-bench")
  defer @fs.remove(root, recursive=true)
  let nodes : Array[@runtime.Node[Counter]] = []
  defer (for n in nodes {
    n.close()
  })
  let peers = [1, 2, 3]
  let groups = 1000
  let waves = 30
  for id in peers {
    let dir = root + "/" + id.to_string()
    @fs.mkdir(dir)
    let node = @runtime.Node::open(dir, id)
    nodes.push(node)
    for g in 0..<groups {
      node.mount(g, peers, Counter(0))
    }
  }
  for g in 0..<groups {
    ignore(nodes[g % 3].post(g, Campaign))
  }
  ignore(drain(nodes))
  let latencies : Array[Int64] = []
  let start = @async.now()
  for wave in 0..<waves {
    let before = @async.now()
    for g in 0..<groups {
      guard nodes[g % 3].post(g, Propose(wave.to_string(), "+1")) else {
        fail("backpressure")
      }
    }
    guard drain(nodes) == groups else { fail("missing or duplicate replies") }
    latencies.push(@async.now() - before)
  }
  let elapsed = (@async.now() - start).max(1L)
  for n in nodes {
    for g in 0..<groups {
      guard n.local_state(g) == Some(waves.to_string()) else {
        fail("replica divergence")
      }
    }
  }
  latencies.sort()
  let rate = (groups * waves).to_int64() * 1000L / elapsed
  println(
    "3 nodes, \{groups} groups, \{waves} waves, in-process transport, synced files",
  )
  println(
    "elapsed_ms=\{elapsed} commands_per_s=\{rate} wave_p50_ms=\{latencies[14]} wave_max_ms=\{latencies[29]}",
  )
}
