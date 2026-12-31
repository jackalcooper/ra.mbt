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
