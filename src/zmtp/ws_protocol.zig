// SPDX-License-Identifier: MPL-2.0
//! ZWS 2.0 (ZeroMQ over WebSocket, RFC 6455) constants (libzmq's
//! ws_protocol.hpp).

/// Flags byte at the start of each binary frame's payload.
pub const more_flag: u8 = 1;
pub const command_flag: u8 = 2;

pub const opcode_continuation: u8 = 0;
pub const opcode_text: u8 = 0x01;
pub const opcode_binary: u8 = 0x02;
pub const opcode_close: u8 = 0x08;
pub const opcode_ping: u8 = 0x09;
pub const opcode_pong: u8 = 0x0a;
