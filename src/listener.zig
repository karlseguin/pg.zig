const std = @import("std");
const lib = @import("lib.zig");
const Buffer = @import("buffer").Buffer;

const proto = lib.proto;
const Conn = lib.Conn;
const Reader = lib.Reader;
const NotificationResponse = lib.proto.NotificationResponse;

const Stream = lib.Stream;
const Allocator = std.mem.Allocator;
const Io = std.Io;

const ListenError = union(enum) {
    err: anyerror,
    pg: lib.proto.Error,
};

pub const Listener = struct {
    err: ?ListenError = null,
    closed: bool = false,

    _stream: Stream,

    // A buffer used for writing to PG. This can grow dynamically as needed.
    _buf: Buffer,

    // Used to read data from PG. Has its own buffer which can grow dynamically
    _reader: Reader,

    // If we get a PG error, we'll return a LIstenError.pg, and we'll own its
    // memory.
    _err_data: ?[]const u8 = null,

    // Notifications that arrived while we were waiting for the reply to a
    // LISTEN. next() returns these first. We own the memory.
    _pending: std.ArrayList([]const u8) = .empty,

    // The pending notification that next() last returned, valid until it's
    // called again.
    _current: ?[]const u8 = null,

    _allocator: Allocator,

    _io: Io,

    pub fn open(io: Io, allocator: Allocator, opts: Conn.Opts) !Listener {
        var stream = try Stream.connect(io, allocator, opts, null);
        errdefer stream.close();

        const buf = try Buffer.init(allocator, opts.write_buffer orelse 2048);
        errdefer buf.deinit();

        const reader = try Reader.init(allocator, opts.read_buffer orelse 8192, stream);
        errdefer reader.deinit();

        return .{
            ._buf = buf,
            ._stream = stream,
            ._reader = reader,
            ._allocator = allocator,
            ._io = io,
        };
    }

    pub fn deinit(self: *Listener) void {
        if (self._err_data) |err_data| {
            self._allocator.free(err_data);
        }
        if (self._current) |current| {
            self._allocator.free(current);
        }
        for (self._pending.items) |pending| {
            self._allocator.free(pending);
        }
        self._pending.deinit(self._allocator);
        self._buf.deinit();
        self._reader.deinit();

        self.stop() catch {};
        self._stream.close();
    }

    pub fn stop(self: *Listener) !void {
        if (@atomicRmw(bool, &self.closed, .Xchg, true, .monotonic) == true) {
            return;
        }

        // Shielded from cancellation: `closed` is already set, so a canceled
        // shutdown would never be retried and a next() blocked in another task
        // would never wake up. It also keeps deinit, which ignores stop's
        // errors, from swallowing a cancellation.
        const prev = self._io.swapCancelProtection(.blocked);
        defer _ = self._io.swapCancelProtection(prev);

        lib.sendTerminate(&self._stream, self._io);
        return self._stream.shutdown(.both);
    }

    pub fn auth(self: *Listener, opts: Conn.AuthOpts) !void {
        try self._reader.startFlow(null, opts.timeout);
        // endFlow may free the buffer raw_pg_err points into, so it must run
        // after setErr has copied it; a return expression is evaluated before
        // the defers.
        defer self._reader.endFlow() catch {};

        if (try lib.auth.auth(self._io, &self._stream, &self._buf, &self._reader, opts)) |raw_pg_err| {
            return self.setErr(raw_pg_err);
        }

        while (true) {
            const msg = try self.read();
            switch (msg.type) {
                'Z' => return,
                'K' => {}, // TODO: BackendKeyData
                else => return error.UnexpectedDBMessage,
            }
        }
    }

    const ListenOpts = struct {
        timeout: u32 = 0,
    };
    pub fn listen(self: *Listener, channel: []const u8, opts: ListenOpts) !void {
        // LISTEN doesn't support parameterized queries. It has to be a simple query.
        // We don't use proto.Query because we want to quote the identifier.

        const buf = &self._buf;
        buf.reset();

        // 'Q' (1) + length (4) + LISTEN " (8) + the channel, with every
        // character possibly a quote that we double (2 * len) + the closing
        // quote (1) + the null terminator (1)
        try buf.ensureTotalCapacity(15 + 2 * channel.len);
        buf.writeByteAssumeCapacity('Q');

        var len_view = try buf.skip(4);

        buf.writeAssumeCapacity("LISTEN \"");

        // + 4 for the length itself
        // + 7 for the LISTEN
        // + 2 for the quotes
        // + 1 for the null terminator
        var len = 11 + channel.len + 3;
        for (channel) |c| {
            if (c == '"') {
                len += 1;
                buf.writeAssumeCapacity("\"\"");
            } else {
                buf.writeByteAssumeCapacity(c);
            }
        }
        buf.writeByteAssumeCapacity('"');
        buf.writeByteAssumeCapacity(0);

        // fill in the length
        len_view.writeIntBig(u32, @intCast(len));

        try self._stream.writeAll(buf.string());

        {
            // we expect a command complete ('C')
            const msg = try self.readReply();
            switch (msg.type) {
                'C' => {},
                else => return error.UnexpectedDBMessage,
            }
        }

        {
            // followed by a ReadyForQuery ('Z')
            const msg = try self.readReply();
            switch (msg.type) {
                'Z' => {},
                else => return error.UnexpectedDBMessage,
            }
        }

        try self._reader.startFlow(null, opts.timeout);
    }

    pub fn next(self: *Listener) ?NotificationResponse {
        if (@atomicLoad(bool, &self.closed, .acquire) == true) {
            return null;
        }

        if (self._current) |current| {
            self._allocator.free(current);
            self._current = null;
        }

        if (self._pending.items.len > 0) {
            const pending = self._pending.orderedRemove(0);
            self._current = pending;
            return self.parseNotification(pending);
        }

        const msg = self.read() catch |err| {
            self.err = .{ .err = err };
            return null;
        };

        switch (msg.type) {
            'A' => return self.parseNotification(msg.data),
            else => {
                self.err = .{ .err = error.UnexpectedDBMessage };
                return null;
            },
        }
    }

    fn parseNotification(self: *Listener, data: []const u8) ?NotificationResponse {
        return NotificationResponse.parse(data) catch |err| {
            self.err = .{ .err = err };
            return null;
        };
    }

    // Reads the reply to a command. Once we're listening to a channel, a
    // notification can arrive before it.
    fn readReply(self: *Listener) !lib.Message {
        const allocator = self._allocator;
        while (true) {
            const msg = try self.read();
            if (msg.type != 'A') {
                return msg;
            }
            try self._pending.ensureUnusedCapacity(allocator, 1);
            self._pending.appendAssumeCapacity(try allocator.dupe(u8, msg.data));
        }
    }

    fn read(self: *Listener) !lib.Message {
        var reader = &self._reader;
        while (true) {
            const msg = try reader.next();
            switch (msg.type) {
                'N' => {}, // TODO: NoticeResponse
                'S' => {}, // TODO: ParameterStatus
                'E' => return self.setErr(msg.data),
                else => return msg,
            }
        }
    }

    fn setErr(self: *Listener, data: []const u8) error{ PG, OutOfMemory } {
        const allocator = self._allocator;

        // The proto.Error that we're about to create is going to reference data.
        // But data is owned by our Reader and its lifetime doesn't necessarily match
        // what we want here. So we're going to dupe it and make the connection own
        // the data so it can tie its lifecycle to the error.

        // That means clearing out any previous duped error data we had
        if (self._err_data) |err_data| {
            allocator.free(err_data);
        }

        const owned = try allocator.dupe(u8, data);
        self._err_data = owned;
        self.err = .{ .pg = proto.Error.parse(owned) };
        return error.PG;
    }
};

const t = lib.testing;
test "Listener" {
    var l = try Listener.open(t.io, t.allocator, .{ .host = "127.0.0.1" });
    defer l.deinit();
    try l.auth(t.authOpts(.{}));
    try testListener(&l);
}

test "Listener: channel longer than the write buffer" {
    var l = try Listener.open(t.io, t.allocator, .{ .host = "127.0.0.1", .write_buffer = 128 });
    defer l.deinit();
    try l.auth(t.authOpts(.{}));

    // every quote is doubled, so this needs twice its length
    const name: [3000]u8 = @splat('"');
    try l.listen(&name, .{});
}

test "Listener: listen while there are notifications" {
    var l = try Listener.open(t.io, t.allocator, .{ .host = "127.0.0.1" });
    defer l.deinit();
    try l.auth(t.authOpts(.{}));

    var c = try t.connect(.{});
    defer c.deinit();

    try l.listen("chan_p1", .{});
    _ = try c.exec("select pg_notify('chan_p1', 'pl-1')", .{});
    _ = try c.exec("select pg_notify('chan_p1', 'pl-2')", .{});
    // PostgreSQL sends these on its own, let them arrive ahead of the reply
    try t.io.sleep(.fromMilliseconds(100), .awake);

    try l.listen("chan_p2", .{});
    _ = try c.exec("select pg_notify('chan_p2', 'pl-3')", .{});

    try t.expectString("pl-1", l.next().?.payload);
    try t.expectString("pl-2", l.next().?.payload);
    const n = l.next().?;
    try t.expectString("chan_p2", n.channel);
    try t.expectString("pl-3", n.payload);
}

test "Listener: ParameterStatus" {
    var l = try Listener.open(t.io, t.allocator, .{ .host = "127.0.0.1" });
    defer l.deinit();
    try l.auth(t.authOpts(.{}));

    // sent whenever one of the reported settings changes
    l._buf.reset();
    try (proto.Query{ .sql = "set DateStyle = 'German'" }).write(&l._buf);
    try l._stream.writeAll(l._buf.string());
    try t.expectEqual('C', (try l.read()).type);
    try t.expectEqual('Z', (try l.read()).type);
}

test "Listener: from Pool" {
    var pool = try lib.Pool.init(t.io, t.allocator, .{
        .size = 1,
        .auth = t.authOpts(.{}),
    });
    defer pool.deinit();

    var l = try pool.newListener();
    defer l.deinit();

    try testListener(&l);
}

fn testListener(l: *Listener) !void {
    const io = t.io;
    var reset: std.Io.Event = .unset;
    var tt = try std.Thread.spawn(.{}, struct {
        fn shutdown(io_p: Io, ll: *Listener, r: *std.Io.Event) !void {
            try r.wait(io_p);
            try ll.stop();
        }
    }.shutdown, .{ io, l, &reset });
    tt.detach();

    try l.listen("chan-1", .{});
    try l.listen("chan_2", .{});

    const thrd = try std.Thread.spawn(.{}, testNotifier, .{});
    {
        const notification = l.next().?;
        try t.expectString("chan-1", notification.channel);
        try t.expectString("pl-1", notification.payload);
    }

    {
        const notification = l.next().?;
        try t.expectString("chan_2", notification.channel);
        try t.expectString("pl-2", notification.payload);
    }

    {
        const notification = l.next().?;
        try t.expectString("chan-1", notification.channel);
        try t.expectString("", notification.payload);
    }

    reset.set(io);
    try t.expectEqual(null, l.next());
    thrd.join();
}

fn testNotifier() !void {
    var c = try t.connect(.{});
    defer c.deinit();
    _ = c.exec("select pg_notify($1, $2)", .{ "chan_x", "pl-x" }) catch unreachable;
    _ = c.exec("select pg_notify($1, $2)", .{ "chan-1", "pl-1" }) catch unreachable;
    _ = c.exec("select pg_notify($1, $2)", .{ "chan_2", "pl-2" }) catch unreachable;
    _ = c.exec("select pg_notify($1, null)", .{"chan-1"}) catch unreachable;
}
