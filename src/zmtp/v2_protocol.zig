// SPDX-License-Identifier: MPL-2.0
//! ZMTP 2.0+ frame header flag bits (v2_protocol.hpp) and the ZMTP 3.1
//! command names that carry SUBSCRIBE/CANCEL on the wire (msg.hpp).

const msg = @import("../core/msg.zig");

pub const more_flag: u8 = 1;
pub const large_flag: u8 = 2;
pub const command_flag: u8 = 4;

/// Length-prefixed command names, as they appear at the start of a 3.1
/// command frame body.
pub const sub_cmd_name = "\x09SUBSCRIBE";
pub const cancel_cmd_name = "\x06CANCEL";

comptime {
    if (sub_cmd_name.len != msg.sub_cmd_name_size) @compileError("sub_cmd_name size");
    if (cancel_cmd_name.len != msg.cancel_cmd_name_size) @compileError("cancel_cmd_name size");
}
