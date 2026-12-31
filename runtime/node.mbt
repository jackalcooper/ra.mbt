///|
/// One exclusive writer, one file per node. The parent directory must exist
/// and be dedicated to the node. Call close only after the driver has exited.
pub struct Node[S] {
  id : Int32
  priv host : @ra.Host[S]
  priv lock : @fs.File
  priv file : @fs.File
  priv mut busy : Bool
  priv mut closed : Bool
  priv mut running : Bool
  priv mut dropped : Int32
}

///|
/// Use a separate lock inode so replacing the WAL never releases the lease.
/// On Linux sync the directory after creation or replacement as well.
pub async fn[S] Node::open(
  dir : String,
  id : Int32,
  capacity~ : Int32 = 256,
  repack~ : Bool = false,
) -> Node[S] {
  let path = dir + "/node.wal"
  let lock = @fs.open(
    dir + "/node.lock",
    mode=ReadWrite,
    create_mode=OpenOrCreate,
  )
  errdefer lock.close()
  guard lock.try_lock(Exclusive) else { fail("WAL already open") }
  let raw = if @fs.exists(path) { @fs.read_binary(path) } else { b"" }
  let mut image = @ra.recover(id, raw)
  if image.valid_bytes != raw.length() || repack {
    let clean = if repack {
      image.repack()
    } else {
      raw[:image.valid_bytes].to_owned()
    }
    let tmp = path + ".new"
    {
      let replacement = @fs.create(tmp)
      defer replacement.close()
      replacement.write(clean)
      replacement.sync()
    }
    @fs.rename(tmp, path)
    image = @ra.recover(id, clean)
  }
  let file = @fs.open(
    path,
    mode=WriteOnly,
    append=true,
    create_mode=OpenOrCreate,
  )
  errdefer file.close()
  // A crashed writer may have left a complete frame only in the page cache.
  // Make it durable before a retry can receive a no-op acknowledgement.
  file.sync()
  let parent = @fs.open(dir, mode=ReadOnly)
  defer parent.close()
  parent.sync()
  {
    id,
    host: @ra.Host::open(image, capacity~),
    lock,
    file,
    busy: false,
    closed: false,
    running: false,
    dropped: 0,
  }
}

///|
pub fn[S] Node::close(self : Node[S]) -> Unit {
  if !self.closed {
    self.closed = true
    self.file.close()
    self.lock.close()
  }
}

///|
pub fn[S : @ra.Machine] Node::mount(
  self : Node[S],
  group : Int32,
  members : Array[Int32],
  initial : S,
) -> Unit raise {
  guard !self.closed && !self.running else {
    fail("mount before starting the driver")
  }
  self.host.mount(group, members, initial)
}

///|
pub fn[S] Node::post(self : Node[S], group : Int32, event : @ra.Event) -> Bool {
  !self.closed && self.host.post(group, event)
}

///|
pub fn[S] Node::status(self : Node[S], group : Int32) -> @ra.Status? {
  self.host.status(group)
}

///|
pub fn[S : @ra.Machine] Node::local_state(
  self : Node[S],
  group : Int32,
) -> String? {
  self.host.local_state(group)
}

///|
pub fn[S : @ra.Machine] Node::restart(
  self : Node[S],
  group : Int32,
  initial : S,
) -> @ra.Output raise {
  guard !self.closed && !self.busy else { fail("node closed or writing") }
  self.host.restart(group, initial)
}

///|
/// A failed/cancelled write has an unknown outcome. Poison the handle and
/// require recovery before serving any more requests.
async fn[S : @ra.Machine] Node::flush(self : Node[S]) -> Array[@ra.Output]? {
  guard !self.closed && !self.busy else { fail("node closed or writing") }
  guard self.host.prepare() is Some(batch) else { return None }
  self.busy = true
  defer {
    self.busy = false
  }
  errdefer self.close()
  if batch.writes > 0 {
    self.file.write(batch.bytes)
    self.file.sync()
  }
  Some(self.host.confirm(batch))
}

///|
/// Embed the durable driver in another transport or event loop.
pub async fn[S : @ra.Machine] Node::step(self : Node[S]) -> Array[@ra.Output]? {
  guard !self.running else { fail("driver already running") }
  self.flush()
}
