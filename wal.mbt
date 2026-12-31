///|
/// The file consists of complete, ordered transactions. Every transaction
/// includes all groups that changed in one scheduler turn.
#derive(@json.ToJson, @json.FromJson)
priv struct Transaction {
  node : Int32
  seq : Int64
  records : Array[Record]
}

///|
pub struct Recovery {
  node : Int32
  valid_bytes : Int32
  priv seq : Int64
  priv disks : Map[Int32, (Array[Int32], Disk)]
}

///|
fn word(v : UInt32) -> Bytes {
  Bytes::from_array([
    v.to_byte(),
    (v >> 8).to_byte(),
    (v >> 16).to_byte(),
    (v >> 24).to_byte(),
  ])
}

///|
fn read_word(b : Bytes, pos : Int32) -> UInt32 {
  b[pos].to_uint() |
  (b[pos + 1].to_uint() << 8) |
  (b[pos + 2].to_uint() << 16) |
  (b[pos + 3].to_uint() << 24)
}

///|
// CRC-32 of payload, for accidental corruption detection.
fn checksum(b : Bytes) -> UInt32 {
  let mut crc = 0xffffffffU
  for byte in b {
    crc = crc ^ byte.to_uint()
    for i = 0; i < 8; i = i + 1 {
      crc = if (crc & 1U) == 1U { (crc >> 1) ^ 0xedb88320U } else { crc >> 1 }
    }
  }
  crc ^ 0xffffffffU
}

///|
fn frame(magic : Bytes, payload : Bytes) -> Bytes {
  let n = payload.length().reinterpret_as_uint()
  magic + word(n) + word(n ^ 0xffffffffU) + word(checksum(payload)) + payload
}

///|
fn frame_size(header : Bytes, magic : Bytes) -> Int32 raise {
  guard header.length() == 16 && header[:4].to_owned() == magic else {
    fail("invalid frame header")
  }
  let n = read_word(header, 4)
  guard n > 0U && n <= 0x7fffffe0U && (n ^ 0xffffffffU) == read_word(header, 8) else {
    fail("invalid frame length")
  }
  n.reinterpret_as_int()
}

///|
fn parse_payload(header : Bytes, payload : Bytes) -> Json raise {
  guard checksum(payload) == read_word(header, 12) else {
    fail("frame checksum mismatch")
  }
  @json.parse(@utf8.decode(payload), reject_duplicate_keys=true)
}

///|
fn encode_transaction(
  node : Int32,
  seq : Int64,
  records : Array[Record],
) -> Bytes {
  if records.is_empty() {
    return b""
  }
  let tx = Transaction::{ node, seq, records, }
  frame(b"RAW1", @utf8.encode(@json.to_json(tx).stringify()))
}

///|
fn validate_members(node : Int32, members : Array[Int32]) -> Unit raise {
  guard members.contains(node) else { fail("not a member") }
  let mut last = 0
  for peer in members {
    guard peer > last else { fail("members must be positive and distinct") }
    last = peer
  }
}

///|
fn Disk::replay(self : Disk, record : Record) -> Unit raise {
  guard record.term >= self.term &&
    record.commit >= self.commit &&
    (record.vote == 0 || record.members.contains(record.vote)) &&
    (record.term > self.term || self.vote == 0 || self.vote == record.vote) else {
    fail("invalid hard state")
  }
  match record.edit {
    Hard => ()
    Splice(after, _) => {
      guard after >= self.commit && after <= self.last() else {
        fail("bad log splice")
      }
    }
    Reset(snap, _) => {
      guard snap.index >= self.commit &&
        snap.index <= record.commit &&
        snap.term > 0L &&
        snap.term <= record.term else {
        fail("bad snapshot")
      }
    }
  }
  self.change(record.edit)
  guard record.commit <= self.last() else { fail("commit beyond log") }
  self.term = record.term
  self.vote = record.vote
  self.commit = record.commit
}

///|
/// A short final header or body is a torn write. Corruption in a complete
/// frame, a sequence gap or a different node identity fails closed.
pub fn recover(node : Int32, wal : Bytes) -> Recovery raise {
  let disks : Map[Int32, (Array[Int32], Disk)] = Map([])
  let mut pos = 0
  let mut seq = 0L
  while wal.length() - pos >= 16 {
    let h = wal[pos:pos + 16].to_owned()
    let n = frame_size(h, b"RAW1")
    if n > wal.length() - pos - 16 {
      break
    }
    let end = pos + 16 + n
    let tx : Transaction = @json.from_json(
      parse_payload(h, wal[pos + 16:end].to_owned()),
    )
    guard tx.node == node && tx.seq == seq + 1L else {
      fail("wrong WAL identity or sequence")
    }
    for record in tx.records {
      let disk = match disks.get(record.group) {
        None => {
          validate_members(node, record.members)
          let d = Disk::empty()
          disks[record.group] = (record.members, d)
          d
        }
        Some((peers, d)) => {
          guard peers == record.members else { fail("membership mismatch") }
          d
        }
      }
      disk.replay(record)
    }
    pos = end
    seq = tx.seq
  }
  { node, valid_bytes: pos, seq, disks, }
}

///|
pub fn Packet::encode(self : Packet) -> Bytes {
  frame(b"RAP1", @utf8.encode(@json.to_json(self).stringify()))
}

///|
pub fn packet_size(header : Bytes) -> Int32 raise {
  frame_size(header, b"RAP1")
}

///|
pub fn decode_packet(header : Bytes, payload : Bytes) -> Packet raise {
  guard packet_size(header) == payload.length() else { fail("short packet") }
  @json.from_json(parse_payload(header, payload))
}

///|
/// Rewrite a recovered WAL as a single generation. Every group retains
/// its last snapshot plus all post-snapshot entries, including uncommitted ones.
pub fn Recovery::repack(self : Recovery) -> Bytes {
  let records : Array[Record] = []
  for group, item in self.disks {
    let (members, d) = item
    let edit = if d.snap.index > 0 {
      Edit::Reset(d.snap, d.entries)
    } else if d.entries.is_empty() {
      Edit::Hard
    } else {
      Edit::Splice(0, d.entries)
    }
    records.push({
      group,
      members,
      term: d.term,
      vote: d.vote,
      commit: d.commit,
      edit,
    })
  }
  encode_transaction(self.node, 1L, records)
}
