///|
fn Replica::send(
  self : Replica,
  to : Int32,
  rpc : Rpc,
  out : Array[Output],
) -> Unit {
  out.push(
    Send({ group: self.group, from: self.node, to, term: self.disk.term, rpc, }),
  )
}

///|
fn Replica::follow(self : Replica, term : Int64, leader : Int32) -> Unit {
  if term > self.disk.term {
    self.disk.term = term
    self.disk.vote = 0
  }
  self.role = Follower
  self.leader = leader
  self.votes.clear()
}

///|
fn Replica::replicate(
  self : Replica,
  peer : Int32,
  out : Array[Output],
) -> Unit {
  let d = self.disk
  let prev = self.next[peer] - 1
  if prev < d.snap.index {
    self.send(peer, Install(d.snap), out)
    return
  }
  let start = prev - d.snap.index
  let end = (start + 32).min(d.entries.length())
  self.send(
    peer,
    Append(prev, d.term_at(prev), d.entries[start:end].to_owned(), d.commit),
    out,
  )
}

///|
fn Replica::broadcast(self : Replica, out : Array[Output]) -> Unit {
  for peer in self.peers {
    if peer != self.node {
      self.replicate(peer, out)
    }
  }
}

///|
/// The quorum watermark only commits an entry in our term. Its prefix,
/// including any inherited commands, then becomes committed as well.
fn Replica::advance(self : Replica) -> Bool {
  let positions = self.matched.values().to_array()
  positions.sort()
  let majority = positions[(self.peers.length() - 1) / 2]
  let d = self.disk
  if majority > d.commit && d.term_at(majority) == d.term {
    d.commit = majority
    true
  } else {
    false
  }
}

///|
fn Replica::append_local(
  self : Replica,
  command : (String, String)?,
  out : Array[Output],
) -> Unit {
  let d = self.disk
  self.change(Splice(d.last(), [{ term: d.term, command, }]))
  self.matched[self.node] = d.last()
  ignore(self.advance())
  self.broadcast(out)
}

///|
fn Replica::check_votes(self : Replica, out : Array[Output]) -> Unit {
  if self.votes.length() <= self.peers.length() / 2 {
    return
  }
  self.role = Leader
  self.leader = self.node
  self.elapsed = 0
  self.next.clear()
  self.matched.clear()
  for peer in self.peers {
    self.next[peer] = self.disk.last() + 1
    self.matched[peer] = 0
  }
  // Establish a current-term entry even in a cluster with no client traffic.
  self.append_local(None, out)
}

///|
fn Replica::campaign(self : Replica, out : Array[Output]) -> Unit {
  if self.role == Leader {
    return
  }
  let d = self.disk
  self.role = Candidate
  self.leader = 0
  d.term += 1L
  d.vote = self.node
  self.reset_timer()
  self.votes.clear()
  self.votes[self.node] = true
  for peer in self.peers {
    if peer != self.node {
      self.send(peer, Vote(d.last(), d.term_at(d.last())), out)
    }
  }
  self.check_votes(out)
}

///|
fn Replica::tick(self : Replica, out : Array[Output]) -> Unit {
  self.elapsed += 1
  if self.role == Leader {
    if self.elapsed >= 2 {
      self.elapsed = 0
      self.broadcast(out)
    }
  } else if self.elapsed >= self.timeout {
    self.campaign(out)
  }
}

///|
/// Only truncate at a real conflict. An older, shorter Append may arrive
/// after a longer one. It proves nothing about the unmentioned suffix.
fn Replica::accept(
  self : Replica,
  peer : Int32,
  prev : Int32,
  prev_term : Int64,
  entries : Array[Entry],
  commit : Int32,
  out : Array[Output],
) -> Unit {
  let d = self.disk
  self.follow(d.term, peer)
  self.reset_timer()
  if prev < d.snap.index || prev > d.last() || d.term_at(prev) != prev_term {
    self.send(peer, Rejected(prev, d.last() + 1), out)
    return
  }
  for offset, entry in entries {
    let i = prev + offset + 1
    if d.term_at(i) != entry.term {
      if i <= d.commit {
        self.send(peer, Rejected(prev, d.commit + 1), out)
        return
      }
      self.change(Splice(i - 1, entries[offset:].to_owned()))
      break
    }
  }
  let through = prev + entries.length()
  d.commit = d.commit.max(commit.min(through))
  self.send(peer, Accepted(through), out)
}

///|
fn Replica::receive_packet(
  self : Replica,
  p : Packet,
  out : Array[Output],
) -> Unit {
  let d = self.disk
  let peer = p.from
  if p.group != self.group ||
    p.to != self.node ||
    peer == self.node ||
    !self.peers.contains(peer) ||
    p.term <= 0L {
    return
  }
  if p.term < d.term {
    match p.rpc {
      Vote(_, _) => self.send(peer, Voted(false), out)
      Append(prev, _, _, _) =>
        self.send(peer, Rejected(prev, d.last() + 1), out)
      Install(s) => self.send(peer, Rejected(s.index, d.last() + 1), out)
      _ => ()
    }
    return
  }
  if p.term > d.term {
    self.follow(p.term, 0)
  }
  match p.rpc {
    Vote(last, term) => {
      let last_term = d.term_at(d.last())
      let current = term > last_term || (term == last_term && last >= d.last())
      let grant = current && (d.vote == 0 || d.vote == peer)
      if grant {
        d.vote = peer
        self.reset_timer()
      }
      self.send(peer, Voted(grant), out)
    }
    Voted(grant) =>
      if self.role == Candidate && grant {
        self.votes[peer] = true
        self.check_votes(out)
      }
    Append(prev, term, entries, commit) =>
      self.accept(peer, prev, term, entries, commit, out)
    Install(snap) => {
      self.follow(d.term, peer)
      self.reset_timer()
      if snap.index > d.commit {
        let keep = if d.term_at(snap.index) == snap.term {
          d.entries[snap.index - d.snap.index:].to_owned()
        } else {
          []
        }
        self.change(Reset(snap, keep))
        d.commit = snap.index
      }
      self.send(peer, Accepted(snap.index), out)
    }
    Accepted(index) => {
      if self.role != Leader || index > d.last() || index < self.matched[peer] {
        return
      }
      self.matched[peer] = index
      self.next[peer] = index + 1
      if self.advance() {
        self.broadcast(out)
      } else if index < d.last() {
        self.replicate(peer, out)
      }
    }
    Rejected(prev, hint) =>
      // Ignore a delayed rejection for a probe already superseded by an ACK.
      if self.role == Leader &&
        prev == self.next[peer] - 1 &&
        prev > self.matched[peer] {
        self.next[peer] = prev.min(hint).max(self.matched[peer] + 1)
        self.replicate(peer, out)
      }
  }
}
