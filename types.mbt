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
  group : Int
  index : Int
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
  leader : Int
  last : Int
  committed : Int
  applied : Int
  compacted : Int
  stopped : Bool
  queued : Int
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
  index : Int
  term : Int64
  data : String
}

///|
#derive(@json.ToJson, @json.FromJson)
priv enum Rpc {
  Vote(Int, Int64)
  Voted(Bool)
  Append(Int, Int64, Array[Entry], Int)
  Accepted(Int)
  Rejected(Int, Int)
  Install(Snapshot)
}

///|
#derive(@json.ToJson, @json.FromJson)
pub struct Packet {
  group : Int
  from : Int
  to : Int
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
  Redirect(Int, String, Int)
  Reply(Int, String, String)
  Notify(Int, Int, String)
  Stopped(Int, String)
  Restarted(Int)
}

///|
priv struct Replica {
  group : Int
  node : Int
  peers : Array[Int]
  disk : Disk
  mut role : Role
  mut leader : Int
  mut elapsed : Int
  mut timeout : Int
  mut rng : UInt
  votes : Map[Int, Bool]
  matched : Map[Int, Int]
  next : Map[Int, Int]
  mut edit : Edit
}

///|
fn Replica::create(group : Int, node : Int, peers : Array[Int], disk : Disk, seed : UInt) -> Replica {
  let r = Replica::{
    group, node, peers, disk, role: Follower, leader: 0,
    elapsed: 0, timeout: 0, rng: seed,
    votes: {}, matched: {}, next: {}, edit: Hard,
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
