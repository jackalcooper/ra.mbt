///|
priv struct History {
  text : String
  reject : Bool
}

///|
impl Machine for History with apply(self, _, command) {
  if self.reject {
    fail("injected machine fault")
  }
  let state = self.text + command
  (History::{ text: state, reject: false }, state, [command])
}

///|
impl Machine for History with snapshot(self) {
  self.text
}

///|
impl Machine for History with restore(self, data) {
  if self.reject {
    fail("restore error")
  }
  { text: data, reject: false }
}

///|
fn initial() -> History {
  { text: "", reject: false }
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
  let stale = try Some(h.confirm(election)) catch { _ => None }
  assert_true(stale is None)
  let effects = h.confirm(write)
  assert_true(effects is [Reply(7, "a", "A"), Notify(7, 2, "A")])
  let duplicate = try Some(h.confirm(write)) catch { _ => None }
  assert_true(duplicate is None)
  let before : Host[History] = Host::open(recover(1, election.bytes))
  before.mount(7, [1], initial())
  assert_true(before.local_state(7) == Some(""))
  let after : Host[History] = Host::open(recover(1, election.bytes + write.bytes))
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
  assert_true((try Some(recover(1, Bytes::from_array(damaged[:]))) catch { _ => None }) is None)
  assert_true((try Some(recover(1, second.bytes)) catch { _ => None }) is None)
  assert_true((try Some(recover(2, wal)) catch { _ => None }) is None)
  let h2 : Host[History] = Host::open(recover(1, wal))
  assert_true((try Some(h2.mount(1, [1, 2], initial())) catch { _ => None }) is None)
}

///|
test "one failed machine cannot cancel other groups in the shared batch" {
  let h : Host[History] = Host::new(1)
  h.mount(10, [1], { text: "", reject: true })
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
  assert_true(h.confirm(b) is [Stopped(10, _), Reply(11, _, "x"), Notify(11, _, _)])
  assert_false(h.post(10, Tick))
  assert_true(h.post(11, Propose("next", "y")))
  ignore(h.confirm(h.prepare().unwrap()))
  assert_true(h.local_state(11) == Some("xy"))
  assert_true(h.restart(10, initial()) is Restarted(10))
  assert_true(h.local_state(10) == Some("x"))
  assert_true(h.status(10).unwrap().role == Follower)
}
