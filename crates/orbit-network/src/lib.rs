#![deny(warnings)]
use std::collections::HashSet;
use std::net::Ipv4Addr;
use thiserror::Error;

const NLMSG_HEADER_LEN: usize = 16;
const NLMSG_ERROR: u16 = 2;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum NetlinkError {
    #[error("netlink message is shorter than its header")] ShortMessage,
    #[error("netlink message length is inconsistent")] InvalidLength,
    #[error("kernel rejected netlink operation with errno {0}")] Kernel(i32),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetlinkHeader { pub message_type: u16, pub flags: u16, pub sequence: u32, pub pid: u32 }

pub fn encode_netlink(header: NetlinkHeader, payload: &[u8]) -> Result<Vec<u8>, NetlinkError> {
    let length = NLMSG_HEADER_LEN.checked_add(payload.len()).ok_or(NetlinkError::InvalidLength)?;
    let length_u32 = u32::try_from(length).map_err(|_| NetlinkError::InvalidLength)?;
    let mut bytes = Vec::with_capacity(length);
    bytes.extend_from_slice(&length_u32.to_ne_bytes());
    bytes.extend_from_slice(&header.message_type.to_ne_bytes());
    bytes.extend_from_slice(&header.flags.to_ne_bytes());
    bytes.extend_from_slice(&header.sequence.to_ne_bytes());
    bytes.extend_from_slice(&header.pid.to_ne_bytes());
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

pub fn parse_netlink_ack(bytes: &[u8]) -> Result<Option<i32>, NetlinkError> {
    if bytes.len() < NLMSG_HEADER_LEN { return Err(NetlinkError::ShortMessage); }
    let length = u32::from_ne_bytes(bytes[0..4].try_into().map_err(|_| NetlinkError::ShortMessage)?) as usize;
    let message_type = u16::from_ne_bytes(bytes[4..6].try_into().map_err(|_| NetlinkError::ShortMessage)?);
    if length < NLMSG_HEADER_LEN || length > bytes.len() { return Err(NetlinkError::InvalidLength); }
    if message_type != NLMSG_ERROR { return Ok(None); }
    if length < NLMSG_HEADER_LEN + 4 { return Err(NetlinkError::InvalidLength); }
    let error = i32::from_ne_bytes(bytes[NLMSG_HEADER_LEN..NLMSG_HEADER_LEN + 4].try_into().map_err(|_| NetlinkError::InvalidLength)?);
    if error < 0 { Err(NetlinkError::Kernel(error.saturating_abs())) } else { Ok(Some(error)) }
}

#[derive(Debug)]
pub struct Ipv4Pool { first: u32, last: u32, cursor: u32, allocated: HashSet<Ipv4Addr> }
impl Ipv4Pool {
    pub fn new(network: Ipv4Addr, prefix: u8) -> Result<Self, &'static str> {
        if prefix > 30 { return Err("pool prefix must leave network and broadcast addresses"); }
        let mask = u32::MAX.checked_shl(u32::from(32 - prefix)).unwrap_or(0);
        let base = u32::from(network) & mask;
        let broadcast = base | !mask;
        Ok(Self { first: base + 1, last: broadcast - 1, cursor: base + 1, allocated: HashSet::new() })
    }
    pub fn allocate(&mut self) -> Option<Ipv4Addr> {
        let capacity = self.last.saturating_sub(self.first).saturating_add(1);
        for _ in 0..capacity {
            let candidate = self.cursor;
            self.cursor = if self.cursor >= self.last { self.first } else { self.cursor + 1 };
            let address = Ipv4Addr::from(candidate);
            if self.allocated.insert(address) { return Some(address); }
        }
        None
    }
    pub fn release(&mut self, address: Ipv4Addr) -> bool {
        let released = self.allocated.remove(&address);
        if released {
            self.cursor = u32::from(address);
        }
        released
    }
    pub fn allocated_count(&self) -> usize { self.allocated.len() }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn netlink_ack_parser_validates_lengths() {
        let mut message = encode_netlink(NetlinkHeader { message_type: NLMSG_ERROR, flags: 0, sequence: 7, pid: 0 }, &0_i32.to_ne_bytes()).expect("encode");
        assert_eq!(parse_netlink_ack(&message).expect("parse"), Some(0));
        message[0] = 1;
        assert_eq!(parse_netlink_ack(&message), Err(NetlinkError::InvalidLength));
    }
    #[test] fn ipam_allocates_unique_addresses_and_reuses_released_lease() {
        let mut pool = Ipv4Pool::new(Ipv4Addr::new(10, 42, 0, 0), 29).expect("pool");
        let first = pool.allocate().expect("first lease");
        let second = pool.allocate().expect("second lease");
        assert_ne!(first, second);
        assert!(pool.release(first));
        assert_eq!(pool.allocate(), Some(first));
    }
}
