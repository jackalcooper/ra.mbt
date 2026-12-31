///|
// A member is local to a group. Node identifiers are positive; zero is unknown.
#derive(Eq)
pub(all) enum Role {
  Follower
  Candidate
  Leader
}

///|
pub struct Meta {
  group : Int32
  index : Int32
  term : Int64
}

///|
/// The seed passed to mount/restart is the initial state. Keep apply and
/// restore deterministic. Only the leader emits application notifications.
pub(open) trait Machine {
  fn apply(Self, Meta, String) -> (Self, String, Array[String]) raise
  fn snapshot(Self) -> String
  fn restore(Self, String) -> Self raise
}

///|
pub struct Status {
  role : Role
  term : Int64
  leader : Int32
  last : Int32
  committed : Int32
  applied : Int32
  compacted : Int32
  stopped : Bool
  queued : Int32
}

///|
#derive(Eq, @json.ToJson, @json.FromJson)
priv struct Entry {
  term : Int64
  command : (String, String)?
}

///|
#derive(Eq, @json.ToJson, @json.FromJson)
priv struct Snapshot {
  index : Int32
  term : Int64
  data : String
}

///|
#derive(@json.ToJson, @json.FromJson)
priv enum Rpc {
  Vote(Int32, Int64)
  Voted(Bool)
  Append(Int32, Int64, Array[Entry], Int32)
  Accepted(Int32)
  Rejected(Int32, Int32)
  Install(Snapshot)
}

///|
#derive(@json.ToJson, @json.FromJson)
pub struct Packet {
  group : Int32
  from : Int32
  to : Int32
  term : Int64
  priv rpc : Rpc
}

///|
/// One bounded mailbox per group. Campaign explicitly expires the election
/// timer. A successful enqueue is not an acknowledgement of the command.
pub(all) enum Event {
  Tick
  Campaign
  Propose(String, String)
  Receive(Packet)
  Checkpoint
}

///|
/// Reply(group, request, result), Notify(group, index, payload).
/// A caller that needs exactly-once execution must deduplicate in Machine.
pub enum Output {
  Send(Packet)
  Redirect(Int32, String, Int32)
  Busy(Int32, String)
  Reply(Int32, String, String)
  Notify(Int32, Int32, String)
  Stopped(Int32, String)
  Restarted(Int32)
}

///|
priv struct Replica {
  group : Int32
  node : Int32
  peers : Array[Int32]
  disk : Disk
  mut role : Role
  mut leader : Int32
  mut elapsed : Int32
  mut timeout : Int32
  mut rng : UInt32
  votes : Map[Int32, Bool]
  matched : Map[Int32, Int32]
  next : Map[Int32, Int32]
  mut edit : Edit
}

///|
fn Replica::create(
  group : Int32,
  node : Int32,
  peers : Array[Int32],
  disk : Disk,
  seed : UInt32,
) -> Replica {
  let r = Replica::{
    group,
    node,
    peers,
    disk,
    role: Follower,
    leader: 0,
    elapsed: 0,
    timeout: 0,
    rng: seed,
    votes: {},
    matched: {},
    next: {},
    edit: Hard,
  }
  r.reset_timer()
  r
}

///|
fn Replica::reset_timer(self : Replica) -> Unit {
  self.elapsed = 0
  self.rng = self.rng * 1664525U + 1013904223U
  self.timeout = 10 + ((self.rng >> 16) % 11U).reinterpret_as_int()
}
