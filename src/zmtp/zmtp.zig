// SPDX-License-Identifier: MPL-2.0
//! ZMTP building blocks used by the stream engine: frame codecs and
//! security mechanisms.

const c = @import("zmq_h");
const mechanism = @import("mechanism.zig");

pub const Encoder = @import("encoder.zig").Encoder;
pub const Decoder = @import("decoder.zig").Decoder;
pub const Mechanism = mechanism.Mechanism;
pub const MechanismKind = mechanism.Kind;
pub const Host = mechanism.Host;

/// The mechanism name in the ZMTP 3.x greeting.
pub fn mechanismName(m: c_int) []const u8 {
    return switch (m) {
        c.ZMQ_NULL => "NULL",
        c.ZMQ_PLAIN => "PLAIN",
        c.ZMQ_CURVE => "CURVE",
        c.ZMQ_GSSAPI => "GSSAPI",
        else => unreachable,
    };
}
