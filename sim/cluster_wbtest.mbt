///|
priv struct Journal(String)

///|
impl @ra.Machine for Journal with fn apply(self, _, msg) {
  (Journal(self.0 + msg), msg, [msg])
}

///|
impl @ra.Machine for Journal with fn snapshot(self) {
  self.0
}

///|
impl @ra.Machine for Journal with fn restore(_, data) {
  Journal(data)
}

///|
fn trio() -> Cluster[Journal] raise {
  let c = Cluster::new([1, 2, 3], fn() { Journal("") })
  ignore(c.post(1, Campaign))
  ignore(c.run(2))
  guard c.status(1).unwrap().role == Leader else { fail("campaign failed") }
  c
}

///|
test "minority leader cannot commit and its divergent suffix is repaired" {
  let c = trio()
  ignore(c.post(1, Propose("a", "A")))
  assert_true(c.run(3) is [Reply(_, "a", "A"), Notify(_, _, "A")])
  c.isolate(1)
  ignore(c.post(1, Propose("lost", "X")))
  assert_true(c.run(2).is_empty())
  assert_true(c.state(1) == Some("A"))
  ignore(c.post(2, Campaign))
  ignore(c.run(2))
  assert_true(c.status(2).unwrap().role == Leader)
  ignore(c.post(2, Propose("b", "B")))
  ignore(c.run(2))
  c.heal()
  ignore(c.run(6))
  for id in [1, 2, 3] {
    assert_true(c.state(id) == Some("AB"))
    c.crash(id)
    c.restart(id)
    assert_true(c.state(id) == Some("AB"))
  }
}

///|
test "install snapshot on a lagging peer, then stream the retained suffix" {
  let c = trio()
  c.crash(3)
  ignore(c.post(1, Propose("1", "before")))
  ignore(c.run(2))
  ignore(c.post(1, Checkpoint))
  ignore(c.run(1))
  let boundary = c.status(1).unwrap().compacted
  assert_true(boundary > 0)
  ignore(c.post(1, Propose("2", "after")))
  ignore(c.run(2))
  c.restart(3)
  ignore(c.run(8))
  assert_true(c.status(3).unwrap().compacted == boundary)
  assert_true(c.state(3) == Some("beforeafter"))
  c.restart(3)
  assert_true(c.state(3) == Some("beforeafter"))
}

///|
test "duplicate vote and delayed traffic cannot manufacture a majority" {
  let c = Cluster::new([1, 2, 3, 4, 5], fn() { Journal("") })
  ignore(c.post(1, Campaign))
  ignore(c.step())
  let ballots = c.take_packets()
  assert_true(ballots.length() == 4)
  assert_true(c.deliver(ballots[0]))
  ignore(c.step())
  let vote = c.take_packets()[0]
  for i = 0; i < 4; i = i + 1 {
    assert_true(c.deliver(vote))
    ignore(c.step())
  }
  assert_true(c.status(1).unwrap().role == Candidate)
  assert_true(c.deliver(ballots[1]))
  ignore(c.step())
  ignore(c.step())
  assert_true(c.status(1).unwrap().role == Leader)
}

///|
test "logical ticks elect a replacement after the leader crashes" {
  let c = trio()
  c.crash(1)
  ignore(c.run(80))
  let a = c.status(2).unwrap()
  let b = c.status(3).unwrap()
  assert_true((a.role == Leader) != (b.role == Leader))
  assert_true(a.term == b.term && a.term > 1L)
}

///|
test "a candidate missing a committed entry loses to an up-to-date candidate" {
  let c = trio()
  ignore(c.post(1, Propose("k", "K")))
  ignore(c.run(3))
  c.isolate(3)
  ignore(c.post(1, Propose("v", "V")))
  ignore(c.run(3))
  c.crash(1)
  c.heal()
  ignore(c.post(3, Campaign))
  ignore(c.run(3))
  assert_true(c.status(3).unwrap().role != Leader)
  ignore(c.post(2, Campaign))
  ignore(c.run(4))
  assert_true(c.status(2).unwrap().role == Leader)
  assert_true(c.state(3) == Some("KV"))
}

///|
test "schedules with loss, reordering, duplicate packets and restarts preserve applied prefixes" {
  for seed in 1..<13 {
    let c = trio()
    let leaders : Map[Int64, Int32] = Map([])
    let mut rng = seed.reinterpret_as_uint()
    let mut history = ""
    for round in 0..<180 {
      rng = rng * 1664525U + 1013904223U
      let peer = 1 + ((rng >> 16) % 3U).reinterpret_as_int()
      if round % 31 == 3 {
        c.isolate(peer)
      }
      if round % 31 == 17 {
        c.heal()
      }
      if round % 43 == 23 {
        c.restart(peer)
      }
      if round % 19 == 4 {
        ignore(c.post(peer, Checkpoint))
      }
      if round % 7 == 0 {
        ignore(
          c.post(
            peer,
            Propose(round.to_string(), "/" + round.to_string() + "/"),
          ),
        )
      }
      if round % 3 == 0 {
        for id in [1, 2, 3] {
          ignore(c.post(id, Tick))
        }
      }
      let packets = c.take_packets()
      while packets.pop() is Some(p) {
        rng = rng * 1664525U + 1013904223U
        if rng % 5U != 0U {
          ignore(c.deliver(p))
        }
        if rng % 13U == 0U {
          ignore(c.deliver(p))
        }
      }
      ignore(c.step())
      for id in [1, 2, 3] {
        let status = c.status(id).unwrap()
        if status.role == Leader {
          assert_true(leaders.get_or_default(status.term, id) == id)
          leaders[status.term] = id
        }
        let state = c.state(id).unwrap()
        if state.length() > history.length() {
          assert_true(state.has_prefix(history))
          history = state
        } else {
          assert_true(history.has_prefix(state))
        }
      }
    }
    c.heal()
    ignore(c.run(100))
    for id in [1, 2, 3] {
      assert_true(c.state(id) == c.state(1))
      assert_true(c.state(id).unwrap().has_prefix(history))
    }
  }
}
