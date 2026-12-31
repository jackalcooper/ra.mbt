///|
/// A replicated key-value store. State, including request deduplication,
/// lives in the snapshot. Network side effects are returned to the host.
#derive(@json.ToJson, @json.FromJson)
priv struct KV {
  values : Map[String, String]
  seen : Map[String, String]
}

///|
#derive(@json.ToJson, @json.FromJson)
priv struct Put {
  request : String
  key : String
  value : String
}

///|
impl @ra.Machine for KV with fn apply(self, _, command) {
  let put : Put = @json.from_json(@json.parse(command))
  if self.seen.get(put.request) is Some(previous) {
    return (self, previous, [])
  }
  self.values[put.key] = put.value
  self.seen[put.request] = put.value
  (self, put.value, [put.key])
}

///|
impl @ra.Machine for KV with fn snapshot(self) {
  @json.to_json(self).stringify()
}

///|
impl @ra.Machine for KV with fn restore(_, text) {
  @json.from_json(@json.parse(text))
}

///|
fn main {
  let c = @sim.Cluster::new([1, 2, 3], fn() { KV::{ values: {}, seen: {}, } })
  ignore(c.post(1, Campaign))
  ignore(c.run(2))
  let put = Put::{ request: "a", key: "hello", value: "MoonBit", }
  let command = @json.to_json(put).stringify()
  ignore(c.post(1, Propose("first", command)))
  guard c.run(3) is [Reply(_, "first", "MoonBit"), Notify(_, _, "hello")] else {
    fail("expected a commit and one notification")
  }
  c.crash(1)
  ignore(c.post(2, Campaign))
  ignore(c.run(3))
  ignore(c.post(2, Propose("retry", command)))
  guard c.run(3) is [Reply(_, "retry", "MoonBit")] else {
    fail("retry emitted a duplicate effect")
  }
  c.restart(1)
  ignore(c.run(5))
  for id in [1, 2, 3] {
    let state = c.state(id).unwrap()
    guard state == c.state(2).unwrap() else { fail("replicas diverged") }
    println("node \{id}  \{state}")
  }
}
