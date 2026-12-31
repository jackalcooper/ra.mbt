///|
priv struct History {
  text : String
  reject : Bool
}

///|
impl Machine for History with fn apply(self, _, command) {
  if self.reject {
    fail("injected machine fault")
  }
  let state = self.text + command
  (History::{ text: state, reject: false, }, state, [command])
}

///|
impl Machine for History with fn snapshot(self) {
  self.text
}

///|
impl Machine for History with fn restore(self, data) {
  if self.reject {
    fail("restore error")
  }
  { text: data, reject: false, }
}

///|
fn initial() -> History {
  { text: "", reject: false, }
}

///|
test "only confirm publishes state, votes, replies and effects" {
  let h : Host[History] = Host::new(1, capacity=1)
  h.mount(7, [1], initial())
  assert_true(h.post(7, Campaign))
  assert_false(h.post(7, Tick))
  let election = h.prepare().unwrap()
  assert_true(election.writes == 1)
  assert_true(h.status(7) is None)
  assert_true(h.prepare() is None)
  assert_true(h.confirm(election).is_empty())
  assert_true(h.post(7, Propose("a", "A")))
  let write = h.prepare().unwrap()
  assert_true(h.local_state(7) is None)
  let stale = Some(h.confirm(election)) catch { _ => None }
  assert_true(stale is None)
  let effects = h.confirm(write)
  assert_true(effects is [Reply(7, "a", "A"), Notify(7, 2, "A")])
  let duplicate = Some(h.confirm(write)) catch { _ => None }
  assert_true(duplicate is None)
  let before : Host[History] = Host::open(recover(1, election.bytes))
  before.mount(7, [1], initial())
  assert_true(before.local_state(7) == Some(""))
  let after : Host[History] = Host::open(
    recover(1, election.bytes + write.bytes),
  )
  after.mount(7, [1], initial())
  assert_true(after.local_state(7) == Some("A"))
  assert_true(after.prepare() is None)
  assert_true(after.status(7).unwrap().role == Follower)
}

///|
test "all torn tails recover to the preceding complete batch, corruption fails closed" {
  let h : Host[History] = Host::new(1)
  h.mount(1, [1], initial())
  ignore(h.post(1, Campaign))
  let first = h.prepare().unwrap()
  ignore(h.confirm(first))
  ignore(h.post(1, Propose("1", "月")))
  let second = h.prepare().unwrap()
  let wal = first.bytes + second.bytes
  for end = first.bytes.length(); end < wal.length(); end = end + 1 {
    let recovery = recover(1, wal[:end].to_owned())
    assert_true(recovery.valid_bytes == first.bytes.length())
  }
  let damaged = wal.to_array()
  damaged[damaged.length() - 1] = b'!'
  assert_true(
    (Some(recover(1, Bytes::from_array(damaged[:]))) catch { _ => None })
    is None,
  )
  assert_true((Some(recover(1, second.bytes)) catch { _ => None }) is None)
  assert_true((Some(recover(2, wal)) catch { _ => None }) is None)
  let h2 : Host[History] = Host::open(recover(1, wal))
  assert_true(
    (Some(h2.mount(1, [1, 2], initial())) catch { _ => None }) is None,
  )
}

///|
test "one failed machine cannot cancel other groups in the shared batch" {
  let h : Host[History] = Host::new(1)
  h.mount(10, [1], { text: "", reject: true, })
  h.mount(11, [1], initial())
  for g in [10, 11] {
    ignore(h.post(g, Campaign))
    ignore(h.post(g, Propose("req", "x")))
  }
  let a = h.prepare().unwrap()
  assert_true(a.writes == 2)
  ignore(h.confirm(a))
  let b = h.prepare().unwrap()
  assert_true(b.writes == 2)
  assert_true(
    h.confirm(b) is [Stopped(10, _), Reply(11, _, "x"), Notify(11, _, _)],
  )
  assert_false(h.post(10, Tick))
  assert_true(h.post(11, Propose("next", "y")))
  ignore(h.confirm(h.prepare().unwrap()))
  assert_true(h.local_state(11) == Some("xy"))
  assert_true(h.restart(10, initial()) is Restarted(10))
  assert_true(h.local_state(10) == Some("x"))
  assert_true(h.status(10).unwrap().role == Follower)
}

///|
test "a persisted vote survives a crash before the reply is sent" {
  let candidate = Packet::{
    group: 4,
    from: 2,
    to: 1,
    term: 4L,
    rpc: Vote(0, 0L),
  }
  let wire = candidate.encode()
  let vote = decode_packet(wire[:16].to_owned(), wire[16:].to_owned())
  let h : Host[History] = Host::new(1)
  h.mount(4, [1, 2, 3], initial())
  ignore(h.post(4, Receive(vote)))
  let bytes = h.prepare().unwrap().bytes
  let fresh : Host[History] = Host::open(recover(1, bytes))
  fresh.mount(4, [1, 2, 3], initial())
  ignore(fresh.post(4, Receive({ ..candidate, from: 3, })))
  assert_true(
    fresh.confirm(fresh.prepare().unwrap()) is [Send({ rpc: Voted(false), .. })],
  )
  ignore(fresh.post(4, Receive(candidate)))
  assert_true(
    fresh.confirm(fresh.prepare().unwrap()) is [Send({ rpc: Voted(true), .. })],
  )
  ignore(fresh.post(4, Receive({ ..candidate, from: 9, term: 100L, })))
  assert_true(fresh.confirm(fresh.prepare().unwrap()).is_empty())
  assert_true(fresh.status(4).unwrap().term == 4L)
}

///|
test "an old-term majority waits for the new-term barrier" {
  let d = Disk::empty()
  d.term = 2L
  d.entries.push({ term: 1L, command: Some(("old", "x")), })
  let r = Replica::create(1, 1, [1, 2, 3], d, 9U)
  r.matched[1] = 1
  r.matched[2] = 1
  r.matched[3] = 0
  assert_false(r.advance())
  assert_true(d.commit == 0)
  d.entries.push({ term: 2L, command: None, })
  r.matched[1] = 2
  r.matched[2] = 2
  assert_true(r.advance())
  assert_true(d.commit == 2)
}

///|
test "out-of-order shorter append cannot erase the tail or commit beyond proven prefix" {
  let d = Disk::empty()
  d.term = 3L
  let r = Replica::create(9, 1, [1, 2, 3], d, 42U)
  let e : Entry = { term: 3L, command: None, }
  r.accept(2, 0, 0L, [e, e, e], 0, [])
  r.accept(2, 0, 0L, [e], 3, [])
  assert_true(d.last() == 3 && d.commit == 1)
  r.accept(2, 3, 3L, [], 3, [])
  assert_true(d.commit == 3)
}

///|
test "a mailbox flood does not starve a second group" {
  let h : Host[History] = Host::new(1, capacity=4)
  h.mount(1, [1], initial())
  h.mount(2, [1], initial())
  for _ in 0..<4 {
    assert_true(h.post(1, Tick))
  }
  assert_false(h.post(1, Campaign))
  assert_true(h.post(2, Campaign))
  ignore(h.confirm(h.prepare().unwrap()))
  assert_true(h.status(1).unwrap().queued == 3)
  assert_true(h.status(2).unwrap().role == Leader)
}

///|
test "an isolated leader bounds outstanding proposals but still handles control traffic" {
  let h : Host[History] = Host::new(1, capacity=2)
  h.mount(1, [1, 2, 3], initial())
  ignore(h.post(1, Campaign))
  ignore(h.confirm(h.prepare().unwrap()))
  let vote = Packet::{ group: 1, from: 2, to: 1, term: 1L, rpc: Voted(true), }
  ignore(h.post(1, Receive(vote)))
  ignore(h.confirm(h.prepare().unwrap()))
  ignore(h.post(1, Propose("a", "x")))
  ignore(h.confirm(h.prepare().unwrap()))
  ignore(h.post(1, Propose("b", "y")))
  assert_true(h.confirm(h.prepare().unwrap()) is [Busy(1, "b")])
  let ack : Packet = { ..vote, rpc: Accepted(2), }
  ignore(h.post(1, Receive(ack)))
  ignore(h.confirm(h.prepare().unwrap()))
  assert_true(h.local_state(1) == Some("x"))
}
