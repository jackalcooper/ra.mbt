///|
priv struct State(String)

///|
impl @ra.Machine for State with fn apply(self, _, text) {
  (State(self.0 + text), text, [])
}

///|
impl @ra.Machine for State with fn restore(_, text) {
  State(text)
}

///|
impl @ra.Machine for State with fn snapshot(self) {
  self.0
}

///|
async test "reopen a shared WAL with a torn tail, repack and append again" {
  let dir = @fs.tmpdir(prefix="raft-restart")
  defer @fs.remove(dir, recursive=true)
  let path = dir + "/node.wal"
  {
    let n : Node[State] = Node::open(dir, 1)
    defer n.close()
    for g in [1, 2] {
      n.mount(g, [1], State(""))
      ignore(n.post(g, Campaign))
      ignore(n.post(g, Propose("r", "ok")))
      ignore(n.post(g, Checkpoint))
    }
    ignore(n.step())
    assert_true(n.step() is Some([Reply(1, _, _), Reply(2, _, _)]))
    ignore(n.step())
  }
  let size = @fs.file_size(path)
  @fs.write_binary(path, b"RAW1", append=true)
  {
    let n : Node[State] = Node::open(dir, 1)
    defer n.close()
    assert_true(@fs.file_size(path) == size)
    n.mount(2, [1], State(""))
    assert_true(n.local_state(2) == Some("ok"))
    ignore(n.post(2, Campaign))
    ignore(n.post(2, Propose("next", "!")))
    ignore(n.step())
    ignore(n.step())
  }
  let n : Node[State] = Node::open(dir, 1, repack=true)
  defer n.close()
  n.mount(1, [1], State(""))
  n.mount(2, [1], State(""))
  assert_true(n.local_state(1) == Some("ok"))
  assert_true(n.local_state(2) == Some("ok!"))
  assert_true(n.status(2).unwrap().compacted == 2)
}

///|
async test "three real TCP listeners reach quorum and all restart from synced files" {
  let root = @fs.tmpdir(prefix="raft-loopback")
  defer @fs.remove(root, recursive=true)
  let nodes : Map[Int32, Node[State]] = Map([])
  let sockets : Map[Int32, @socket.TcpServer] = Map([])
  let routes : Map[Int32, @socket.Addr] = Map([])
  let peers = [1, 2, 3]
  for id in peers {
    let dir = root + "/" + id.to_string()
    @fs.mkdir(dir)
    let n : Node[State] = Node::open(dir, id)
    n.mount(12, peers, State(""))
    n.mount(13, peers, State(""))
    nodes[id] = n
    let server = @socket.TcpServer::TcpServer(
      @socket.Addr::parse("127.0.0.1:0"),
    )
    sockets[id] = server
    routes[id] = server.local_addr()
  }
  defer (for _, n in nodes {
    n.close()
  })
  let replies : Array[(Int32, String, String)] = []
  @async.with_timeout(8000) <| () => {
    @async.with_task_group() <| group => {
      for id in peers {
        group.spawn_bg(no_wait=true) <| () => {
          nodes[id].run(
            sockets[id],
            routes,
            fn(o) {
              if o is Reply(g, tag, result) {
                replies.push((g, tag, result))
              }
            },
            tick_ms=50,
          )
        }
      }
      assert_true(nodes[1].post(12, Campaign))
      assert_true(nodes[1].post(13, Campaign))
      while !(nodes[1].status(12) is Some({ role: Leader, .. })) ||
            !(nodes[1].status(13) is Some({ role: Leader, .. })) {
        @async.sleep(5)
      }
      assert_true(nodes[1].post(12, Propose("req", "replicated")))
      assert_true(nodes[1].post(13, Propose("other", "second")))
      for id in peers {
        while nodes[id].local_state(12) != Some("replicated") ||
              nodes[id].local_state(13) != Some("second") {
          @async.sleep(5)
        }
      }
    }
  }
  assert_true(replies.length() == 2)
  assert_true(replies.contains((12, "req", "replicated")))
  assert_true(replies.contains((13, "other", "second")))
  for id in peers {
    nodes[id].close()
    let fresh : Node[State] = Node::open(root + "/" + id.to_string(), id)
    defer fresh.close()
    fresh.mount(12, peers, State(""))
    fresh.mount(13, peers, State(""))
    assert_true(fresh.local_state(13) == Some("second"))
    assert_true(fresh.local_state(12) == Some("replicated"))
  }
}
