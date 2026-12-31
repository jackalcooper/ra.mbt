///|
/// Deterministic, single-process transport. Every node uses the same host and
/// WAL codec as the native driver. Time advances only through explicit ticks.
pub struct Cluster[S] {
  priv peers : Array[Int32]
  group : Int32
  priv factory : () -> S
  priv hosts : Map[Int32, @ra.Host[S]]
  priv logs : Map[Int32, Bytes]
  priv isolated : Map[Int32, Bool]
  priv mut wire : Array[@ra.Packet]
}

///|
pub fn[S : @ra.Machine] Cluster::new(
  peers : Array[Int32],
  factory : () -> S,
  group~ : Int32 = 1,
) -> Cluster[S] raise {
  guard !peers.is_empty() else { fail("no peers") }
  let cluster : Cluster[S] = {
    peers: peers.copy(),
    group,
    factory,
    hosts: {},
    logs: {},
    isolated: {},
    wire: [],
  }
  for id in peers {
    cluster.logs[id] = b""
    cluster.restart(id)
  }
  cluster
}

///|
pub fn[S] Cluster::crash(self : Cluster[S], id : Int32) -> Unit {
  self.hosts.remove(id)
}

///|
pub fn[S : @ra.Machine] Cluster::restart(
  self : Cluster[S],
  id : Int32,
) -> Unit raise {
  guard self.logs.get(id) is Some(bytes) else { fail("unknown node") }
  let host = @ra.Host::open(@ra.recover(id, bytes))
  host.mount(self.group, self.peers, (self.factory)())
  self.hosts[id] = host
}

///|
pub fn[S] Cluster::isolate(self : Cluster[S], id : Int32) -> Unit {
  self.isolated[id] = true
}

///|
pub fn[S] Cluster::heal(self : Cluster[S]) -> Unit {
  self.isolated.clear()
}

///|
pub fn[S] Cluster::post(
  self : Cluster[S],
  id : Int32,
  event : @ra.Event,
) -> Bool {
  guard self.hosts.get(id) is Some(host) else { return false }
  host.post(self.group, event)
}

///|
pub fn[S] Cluster::status(self : Cluster[S], id : Int32) -> @ra.Status? {
  guard self.hosts.get(id) is Some(host) else { return None }
  host.status(self.group)
}

///|
pub fn[S : @ra.Machine] Cluster::state(
  self : Cluster[S],
  id : Int32,
) -> String? {
  guard self.hosts.get(id) is Some(host) else { return None }
  host.local_state(self.group)
}

///|
/// Expose the in-flight messages to a test for loss, delay or duplication.
pub fn[S] Cluster::take_packets(self : Cluster[S]) -> Array[@ra.Packet] {
  let packets = self.wire
  self.wire = []
  packets
}

///|
pub fn[S] Cluster::deliver(self : Cluster[S], packet : @ra.Packet) -> Bool {
  if self.isolated.contains(packet.from) || self.isolated.contains(packet.to) {
    return false
  }
  self.post(packet.to, Receive(packet))
}

///|
pub fn[S : @ra.Machine] Cluster::step(
  self : Cluster[S],
) -> Array[@ra.Output] raise {
  for p in self.take_packets() {
    ignore(self.deliver(p))
  }
  let effects = []
  for id in self.peers {
    guard self.hosts.get(id) is Some(h) else { continue }
    guard h.prepare() is Some(batch) else { continue }
    if batch.writes > 0 {
      self.logs[id] = self.logs[id] + batch.bytes
    }
    for output in h.confirm(batch) {
      match output {
        Send(packet) => self.wire.push(packet)
        _ => effects.push(output)
      }
    }
  }
  effects
}

///|
/// Each tick is followed by multiple transport turns, without wall-clock IO.
pub fn[S : @ra.Machine] Cluster::run(
  self : Cluster[S],
  ticks : Int32,
  turns~ : Int32 = 12,
) -> Array[@ra.Output] raise {
  let effects = []
  for t = 0; t < ticks; t = t + 1 {
    for id in self.peers {
      ignore(self.post(id, Tick))
    }
    for i = 0; i < turns; i = i + 1 {
      effects.append(self.step()[:])
    }
  }
  effects
}
