///|
priv struct Slot[S] {
  mut raft : Replica
  mut machine : S
  mut applied : Int32
  mut stopped : Bool
  inbox : Array[Event]
  mut cursor : Int32
  outgoing : Array[Output]
}

///|
/// One writer owns the host. A turn visits each runnable group at most once.
/// The only externally visible result before confirm is the WAL frame.
pub struct Host[S] {
  node : Int32
  priv unmounted : Map[Int32, (Array[Int32], Disk)]
  priv groups : Map[Int32, Slot[S]]
  priv capacity : Int32
  priv seed : UInt32
  priv mut ready : Array[Int32]
  priv mut pending : Batch?
  priv mut seq : Int64
}

///|
pub struct Batch {
  bytes : Bytes
  writes : Int32
  priv groups : Array[Int32]
}

///|
pub fn[S] Host::open(
  image : Recovery,
  capacity~ : Int32 = 256,
  seed~ : UInt32 = 1U,
) -> Host[S] {
  {
    node: image.node,
    unmounted: image.disks.copy(),
    groups: {},
    capacity: capacity.max(1),
    seed,
    ready: [],
    pending: None,
    seq: image.seq,
  }
}

///|
pub fn[S] Host::new(
  node : Int32,
  capacity~ : Int32 = 256,
  seed~ : UInt32 = 1U,
) -> Host[S] raise {
  Host::open(recover(node, b""), capacity~, seed~)
}

///|
/// Snapshot restore and replay never re-issue replies or external effects.
fn[S : Machine] Slot::apply_ready(self : Slot[S], live : Bool) -> Unit raise {
  let r = self.raft
  let d = r.disk
  if self.applied < d.snap.index {
    self.machine = self.machine.restore(d.snap.data)
    self.applied = d.snap.index
  }
  while self.applied < d.commit {
    let index = self.applied + 1
    let entry = d.entries[index - d.snap.index - 1]
    if entry.command is Some((tag, command)) {
      let meta = Meta::{ group: r.group, index, term: entry.term, }
      let (state, result, effects) = self.machine.apply(meta, command)
      self.machine = state
      if live && r.role == Leader {
        if entry.term == d.term {
          self.outgoing.push(Reply(r.group, tag, result))
        }
        for payload in effects {
          self.outgoing.push(Notify(r.group, index, payload))
        }
      }
    }
    self.applied = index
  }
}

///|
pub fn[S : Machine] Host::mount(
  self : Host[S],
  group : Int32,
  members : Array[Int32],
  initial : S,
) -> Unit raise {
  guard self.pending is None && !self.groups.contains(group) else {
    fail("busy or duplicate group")
  }
  let peers = members.copy()
  peers.sort()
  validate_members(self.node, peers)
  let disk = match self.unmounted.get(group) {
    None => Disk::empty()
    Some((old, d)) => {
      guard old == peers else { fail("wrong membership for recovered group") }
      Disk::{
        term: d.term,
        vote: d.vote,
        commit: d.commit,
        snap: d.snap,
        entries: d.entries.copy(),
      }
    }
  }
  let seed = self.seed ^
    (group.reinterpret_as_uint() * 7919U) ^
    (self.node.reinterpret_as_uint() * 104729U)
  let slot : Slot[S] = {
    raft: Replica::create(group, self.node, peers, disk, seed),
    machine: initial,
    applied: 0,
    stopped: false,
    inbox: [],
    cursor: 0,
    outgoing: [],
  }
  slot.apply_ready(false)
  self.unmounted.remove(group)
  self.groups[group] = slot
}

///|
/// Backpressure is explicit. Never silently evict a command from a full mailbox.
pub fn[S] Host::post(self : Host[S], group : Int32, event : Event) -> Bool {
  guard self.groups.get(group) is Some(slot) else { return false }
  let waiting = slot.inbox.length() - slot.cursor
  if slot.stopped || waiting >= self.capacity {
    return false
  }
  if waiting == 0 {
    self.ready.push(group)
  }
  slot.inbox.push(event)
  true
}

///|
pub fn[S] Host::tick(self : Host[S]) -> Int32 {
  let mut skipped = 0
  for group, _ in self.groups {
    if !self.post(group, Tick) {
      skipped += 1
    }
  }
  skipped
}

///|
fn[S : Machine] Slot::step(
  self : Slot[S],
  event : Event,
  limit : Int32,
) -> Unit {
  let r = self.raft
  let out = self.outgoing
  match event {
    Tick => r.tick(out)
    Campaign => r.campaign(out)
    Propose(tag, command) =>
      if r.role != Leader {
        out.push(Redirect(r.group, tag, r.leader))
      } else if r.disk.last() - r.disk.commit >= limit {
        // Keep an isolated leader from accepting an unbounded log tail.
        out.push(Busy(r.group, tag))
      } else {
        r.append_local(Some((tag, command)), out)
      }
    Receive(p) => r.receive_packet(p, out)
    Checkpoint => r.compact(self.machine.snapshot())
  }
}

///|
pub fn[S : Machine] Host::prepare(self : Host[S]) -> Batch? {
  if self.pending is Some(_) || self.ready.is_empty() {
    return None
  }
  let active = self.ready
  self.ready = []
  let records : Array[Record] = []
  for group in active {
    let slot = self.groups[group]
    let r = slot.raft
    let d = r.disk
    let previous = (d.term, d.vote, d.commit)
    r.edit = Hard
    slot.step(slot.inbox[slot.cursor], self.capacity)
    slot.cursor += 1
    if slot.cursor < slot.inbox.length() {
      self.ready.push(group)
    }
    if slot.cursor == slot.inbox.length() || slot.cursor >= self.capacity {
      let remaining = slot.inbox[slot.cursor:].to_owned()
      slot.inbox.clear()
      slot.inbox.append(remaining[:])
      slot.cursor = 0
    }
    if previous != (d.term, d.vote, d.commit) || r.edit != Hard {
      records.push(r.record())
    }
  }
  let batch = Batch::{
    groups: active,
    writes: records.length(),
    bytes: encode_transaction(self.node, self.seq + 1L, records),
  }
  self.pending = Some(batch)
  Some(batch)
}

///|
/// Call exactly once after the complete frame is durable. On an uncertain
/// write discard this host and reopen from disk, never confirm or skip it.
pub fn[S : Machine] Host::confirm(
  self : Host[S],
  batch : Batch,
) -> Array[Output] raise {
  guard self.pending is Some(expected) && physical_equal(expected, batch) else {
    fail("wrong or already confirmed batch")
  }
  if batch.writes > 0 {
    self.seq += 1L
  }
  let outputs : Array[Output] = []
  for group in batch.groups {
    let slot = self.groups[group]
    slot.apply_ready(true) catch {
      _ => {
        slot.stopped = true
        slot.cursor = 0
        slot.inbox.clear()
        slot.outgoing.clear()
        self.ready = self.ready.filter(fn(g) { g != group })
        outputs.push(
          Stopped(group, "state machine failed during apply or restore"),
        )
      }
    }
    outputs.append(slot.outgoing[:])
    slot.outgoing.clear()
  }
  self.pending = None
  outputs
}

///|
/// Restart just one failed actor from its durable snapshot and committed log.
/// A failing replay leaves it stopped. Other groups continue running.
pub fn[S : Machine] Host::restart(
  self : Host[S],
  group : Int32,
  initial : S,
) -> Output raise {
  guard self.pending is None &&
    self.groups.get(group) is Some(slot) &&
    slot.stopped else {
    fail("group is not stopped or host busy")
  }
  let r = slot.raft
  slot.raft = Replica::create(group, self.node, r.peers, r.disk, r.rng)
  slot.applied = 0
  slot.machine = initial
  slot.apply_ready(false)
  slot.stopped = false
  Restarted(group)
}

///|
pub fn[S] Host::status(self : Host[S], group : Int32) -> Status? {
  guard self.pending is None && self.groups.get(group) is Some(slot) else {
    return None
  }
  let r = slot.raft
  let d = r.disk
  Some({
    role: r.role,
    term: d.term,
    leader: r.leader,
    last: d.last(),
    committed: d.commit,
    applied: slot.applied,
    compacted: d.snap.index,
    stopped: slot.stopped,
    queued: slot.inbox.length() - slot.cursor,
  })
}

///|
/// Local observation only. This is not a linearizable read.
pub fn[S : Machine] Host::local_state(self : Host[S], group : Int32) -> String? {
  guard self.pending is None &&
    self.groups.get(group) is Some(slot) &&
    !slot.stopped else {
    return None
  }
  Some(slot.machine.snapshot())
}
