///|
/// Trusted peers only. A separate sender per peer prevents a stalled socket
/// from blocking disk, elections or another destination.
async fn[S] Node::sender(
  self : Node[S],
  addr : @socket.Addr,
  queue : @aqueue.Queue[Bytes],
) -> Unit {
  let mut connection : @socket.Tcp? = None
  defer (if connection is Some(c) { c.close() })
  while true {
    let frame = queue.get()
    try
      @async.with_timeout(1500) <| () => {
        let conn = match connection {
          Some(c) => c
          None => {
            let c = @socket.Tcp::connect(addr)
            connection = Some(c)
            c
          }
        }
        conn.write(frame)
      }
    catch {
      _ => {
        if connection is Some(c) {
          c.close()
        }
        connection = None
        self.dropped += 1
        @async.sleep(20)
      }
    }
  }
}

///|
async fn[S] Node::reader(
  self : Node[S],
  conn : @socket.Tcp,
  limit : Int32,
) -> Unit {
  while true {
    let packet = @async.with_timeout(10000) <| () => {
      let header = conn.read_exactly(16)
      let size = @ra.packet_size(header)
      guard size <= limit else { fail("oversized Raft packet") }
      @ra.decode_packet(header, conn.read_exactly(size))
    }
    if packet.to != self.id || !self.post(packet.group, Receive(packet)) {
      self.dropped += 1
    }
  }
}

///|
/// Includes outbound queue overflow, write failures and refused ingress.
/// Raft will probe again on a later heartbeat.
pub fn[S] Node::dropped(self : Node[S]) -> Int32 {
  self.dropped
}

///|
/// Drive all groups until cancelled. The driver owns the listener.
/// The caller owns the node. Keep the callback non-blocking. Call post to submit more work.
pub async fn[S : @ra.Machine] Node::run(
  self : Node[S],
  listener : @socket.TcpServer,
  routes : Map[Int32, @socket.Addr],
  on_output : (@ra.Output) -> Unit,
  tick_ms~ : Int32 = 100,
  queue_capacity~ : Int32 = 256,
  max_frame~ : Int32 = 16777216,
) -> Unit {
  guard !self.closed &&
    !self.busy &&
    !self.running &&
    tick_ms > 0 &&
    queue_capacity > 0 &&
    max_frame > 0 else {
    fail("invalid driver state or limits")
  }
  self.running = true
  defer {
    self.running = false
  }
  @async.with_task_group() <| group => {
    let queues : Map[Int32, @aqueue.Queue[Bytes]] = Map([])
    for peer, addr in routes {
      if peer != self.id {
        let q : @aqueue.Queue[Bytes] = Queue(kind=Blocking(queue_capacity))
        queues[peer] = q
        group.spawn_bg() <| () => { self.sender(addr, q) }
      }
    }
    group.spawn_bg() <| () => {
      listener.run_forever(allow_failure=true, max_connections=128) <| conn => {
        self.reader(conn, max_frame)
      }
    }
    group.spawn_bg() <| () => {
      while true {
        @async.sleep(tick_ms)
        ignore(self.host.tick())
      }
    }
    while true {
      guard self.flush() is Some(outputs) else {
        @async.sleep(1)
        continue
      }
      // Keep independent framing but share writes and queue slots across
      // groups. Do not queue one item per idle group on a heartbeat tick.
      let bundles : Map[Int32, @buffer.Buffer] = Map([])
      for output in outputs {
        match output {
          Send(packet) => {
            let bytes = packet.encode()
            guard queues.get(packet.to) is Some(queue) &&
              bytes.length() - 16 <= max_frame else {
              self.dropped += 1
              continue
            }
            let bundle = bundles.get_or_init(packet.to, fn() {
              @buffer.Buffer()
            })
            if !bundle.is_empty() && bundle.length() + bytes.length() > 65536 {
              if !queue.try_put(bundle.to_bytes()) {
                self.dropped += 1
              }
              bundle.reset()
            }
            bundle.write_bytesview(bytes)
          }
          _ => on_output(output)
        }
      }
      for peer, bundle in bundles {
        if !queues[peer].try_put(bundle.to_bytes()) {
          self.dropped += 1
        }
      }
      @async.pause()
    }
  }
}
