///|
/// Only the suffix above the snapshot is resident. Index 0 is the sentinel.
priv struct Disk {
  mut term : Int64
  mut vote : Int32
  mut commit : Int32
  mut snap : Snapshot
  mut entries : Array[Entry]
}

///|
fn Disk::empty() -> Disk {
  {
    term: 0L,
    vote: 0,
    commit: 0,
    snap: { index: 0, term: 0L, data: "", },
    entries: [],
  }
}

///|
fn Disk::last(self : Disk) -> Int32 {
  self.snap.index + self.entries.length()
}

///|
fn Disk::term_at(self : Disk, i : Int32) -> Int64 {
  if i == self.snap.index {
    self.snap.term
  } else if i < self.snap.index || i > self.last() {
    -1L
  } else {
    self.entries[i - self.snap.index - 1].term
  }
}

///|
/// Hard changes only metadata. Splice replaces the suffix after a matched
/// prefix. Reset installs a complete snapshot and the retained suffix.
#derive(Eq, @json.ToJson, @json.FromJson)
priv enum Edit {
  Hard
  Splice(Int32, Array[Entry])
  Reset(Snapshot, Array[Entry])
}

///|
#derive(@json.ToJson, @json.FromJson)
priv struct Record {
  group : Int32
  members : Array[Int32]
  term : Int64
  vote : Int32
  commit : Int32
  edit : Edit
}

///|
fn Disk::change(self : Disk, edit : Edit) -> Unit {
  match edit {
    Hard => ()
    Splice(after, suffix) => {
      self.entries.truncate(after - self.snap.index)
      self.entries.append(suffix[:])
    }
    Reset(snap, suffix) => {
      self.snap = snap
      self.entries = suffix.copy()
    }
  }
}

///|
/// A replica takes exactly one turn per batch. Thus at most one log edit
/// accompanies any number of metadata changes, including winning an election.
fn Replica::change(self : Replica, edit : Edit) -> Unit {
  self.disk.change(edit)
  self.edit = edit
}

///|
fn Replica::record(self : Replica) -> Record {
  let d = self.disk
  {
    group: self.group,
    members: self.peers,
    term: d.term,
    vote: d.vote,
    commit: d.commit,
    edit: self.edit,
  }
}

///|
fn Replica::compact(self : Replica, data : String) -> Unit {
  let d = self.disk
  let index = d.commit
  if index > d.snap.index {
    let snap = Snapshot::{ index, term: d.term_at(index), data, }
    self.change(Reset(snap, d.entries[index - d.snap.index:].to_owned()))
  }
}
