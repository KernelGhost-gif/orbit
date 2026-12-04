#![deny(warnings)]
use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::time::timeout;

const NLMSG_HEADER_LEN: usize = 16;
const NLMSG_ERROR: u16 = 2;
const NLMSG_ALIGNTO: usize = 4;
const NLA_F_NESTED: u16 = 1 << 15;
const NETLINK_ROUTE: libc::c_int = 0;
const NLM_F_REQUEST: u16 = 1;
const NLM_F_ACK: u16 = 4;
const NLM_F_EXCL: u16 = 0x200;
const NLM_F_CREATE: u16 = 0x400;
const RTM_NEWLINK: u16 = 16;
const RTM_SETLINK: u16 = 19;
const RTM_DELLINK: u16 = 17;
const RTM_NEWADDR: u16 = 20;
const RTM_NEWROUTE: u16 = 24;
const IFLA_IFNAME: u16 = 3;
const IFLA_MASTER: u16 = 10;
const IFLA_LINKINFO: u16 = 18;
const IFLA_NET_NS_PID: u16 = 19;
const IFLA_INFO_KIND: u16 = 1;
const IFLA_INFO_DATA: u16 = 2;
const IFA_ADDRESS: u16 = 1;
const IFA_LOCAL: u16 = 2;
const RTA_OIF: u16 = 4;
const RTA_GATEWAY: u16 = 5;
const RT_TABLE_MAIN: u8 = 254;
const RTPROT_BOOT: u8 = 3;
const RT_SCOPE_UNIVERSE: u8 = 0;
const RTN_UNICAST: u8 = 1;
const IFLA_VXLAN_ID: u16 = 1;
const IFLA_VXLAN_GROUP: u16 = 2;
const IFLA_VXLAN_LINK: u16 = 3;
const IFLA_VXLAN_LOCAL: u16 = 4;
const IFLA_VXLAN_PORT: u16 = 15;
const VETH_INFO_PEER: u16 = 1;
static NETLINK_SEQUENCE: AtomicU32 = AtomicU32::new(1);

#[derive(Debug, Error, PartialEq, Eq)]
pub enum NetlinkError {
    #[error("netlink message is shorter than its header")]
    ShortMessage,
    #[error("netlink message length is inconsistent")]
    InvalidLength,
    #[error("kernel rejected netlink operation with errno {0}")]
    Kernel(i32),
    #[error("interface name is invalid")]
    InvalidInterfaceName,
    #[error("netlink operation timed out waiting for ACK")]
    AckTimeout,
    #[error("DNS message is malformed")]
    InvalidDnsMessage,
    #[error("service name is invalid")]
    InvalidServiceName,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetlinkHeader {
    pub message_type: u16,
    pub flags: u16,
    pub sequence: u32,
    pub pid: u32,
}

pub fn encode_netlink(header: NetlinkHeader, payload: &[u8]) -> Result<Vec<u8>, NetlinkError> {
    let length = NLMSG_HEADER_LEN.checked_add(payload.len()).ok_or(NetlinkError::InvalidLength)?;
    let length_u32 = u32::try_from(length).map_err(|_| NetlinkError::InvalidLength)?;
    let mut bytes = Vec::with_capacity(align4(length));
    bytes.extend_from_slice(&length_u32.to_ne_bytes());
    bytes.extend_from_slice(&header.message_type.to_ne_bytes());
    bytes.extend_from_slice(&header.flags.to_ne_bytes());
    bytes.extend_from_slice(&header.sequence.to_ne_bytes());
    bytes.extend_from_slice(&header.pid.to_ne_bytes());
    bytes.extend_from_slice(payload);
    bytes.resize(align4(length), 0);
    Ok(bytes)
}

fn align4(value: usize) -> usize {
    (value + NLMSG_ALIGNTO - 1) & !(NLMSG_ALIGNTO - 1)
}

fn append_attr(buffer: &mut Vec<u8>, kind: u16, payload: &[u8]) -> Result<(), NetlinkError> {
    let length = 4_usize.checked_add(payload.len()).ok_or(NetlinkError::InvalidLength)?;
    let length_u16 = u16::try_from(length).map_err(|_| NetlinkError::InvalidLength)?;
    buffer.extend_from_slice(&length_u16.to_ne_bytes());
    buffer.extend_from_slice(&kind.to_ne_bytes());
    buffer.extend_from_slice(payload);
    buffer.resize(align4(buffer.len()), 0);
    Ok(())
}

fn append_nested_attr(buffer: &mut Vec<u8>, kind: u16, payload: &[u8]) -> Result<(), NetlinkError> {
    append_attr(buffer, kind | NLA_F_NESTED, payload)
}

fn parse_netlink_ack(bytes: &[u8]) -> Result<Option<i32>, NetlinkError> {
    if bytes.len() < NLMSG_HEADER_LEN {
        return Err(NetlinkError::ShortMessage);
    }
    let length = u32::from_ne_bytes(bytes[0..4].try_into().map_err(|_| NetlinkError::ShortMessage)?) as usize;
    let message_type = u16::from_ne_bytes(bytes[4..6].try_into().map_err(|_| NetlinkError::ShortMessage)?);
    if length < NLMSG_HEADER_LEN || length > bytes.len() {
        return Err(NetlinkError::InvalidLength);
    }
    if message_type != NLMSG_ERROR {
        return Ok(None);
    }
    if length < NLMSG_HEADER_LEN + 4 {
        return Err(NetlinkError::InvalidLength);
    }
    let error = i32::from_ne_bytes(
        bytes[NLMSG_HEADER_LEN..NLMSG_HEADER_LEN + 4]
            .try_into()
            .map_err(|_| NetlinkError::InvalidLength)?,
    );
    if error < 0 {
        Err(NetlinkError::Kernel(error.saturating_abs()))
    } else {
        Ok(Some(error))
    }
}

#[repr(C)]
struct SockAddrNl {
    family: libc::sa_family_t,
    pad: u16,
    pid: u32,
    groups: u32,
}

pub struct NetlinkRoute {
    socket: OwnedFd,
    sequence: AtomicU32,
}

impl NetlinkRoute {
    pub fn open() -> Result<Self, NetlinkError> {
        // SAFETY: socket has no pointer arguments; returned descriptor ownership is transferred to OwnedFd.
        let fd = unsafe { libc::socket(libc::AF_NETLINK, libc::SOCK_RAW | libc::SOCK_CLOEXEC, NETLINK_ROUTE) };
        if fd == -1 {
            return Err(NetlinkError::Kernel(io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)));
        }
        // SAFETY: fd is a fresh descriptor returned by socket(2).
        let socket = unsafe { OwnedFd::from_raw_fd(fd) };
        let address = SockAddrNl {
            family: libc::AF_NETLINK as libc::sa_family_t,
            pad: 0,
            pid: 0,
            groups: 0,
        };
        // SAFETY: address is a valid sockaddr_nl and its size is exact.
        let result = unsafe {
            libc::bind(
                socket.as_raw_fd(),
                (&address as *const SockAddrNl).cast(),
                std::mem::size_of::<SockAddrNl>() as libc::socklen_t,
            )
        };
        if result == -1 {
            return Err(NetlinkError::Kernel(io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)));
        }
        Ok(Self {
            socket,
            sequence: AtomicU32::new(NETLINK_SEQUENCE.fetch_add(1, Ordering::Relaxed)),
        })
    }

    fn transact(&self, message_type: u16, flags: u16, payload: &[u8]) -> Result<(), NetlinkError> {
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        let bytes = encode_netlink(
            NetlinkHeader {
                message_type,
                flags: flags | NLM_F_REQUEST | NLM_F_ACK,
                sequence,
                pid: 0,
            },
            payload,
        )?;
        let kernel = SockAddrNl {
            family: libc::AF_NETLINK as libc::sa_family_t,
            pad: 0,
            pid: 0,
            groups: 0,
        };
        // SAFETY: bytes and kernel address remain alive for sendto duration.
        let sent = unsafe {
            libc::sendto(
                self.socket.as_raw_fd(),
                bytes.as_ptr().cast(),
                bytes.len(),
                0,
                (&kernel as *const SockAddrNl).cast(),
                std::mem::size_of::<SockAddrNl>() as libc::socklen_t,
            )
        };
        if sent == -1 {
            return Err(NetlinkError::Kernel(io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)));
        }
        if sent as usize != bytes.len() {
            return Err(NetlinkError::InvalidLength);
        }

        let mut response = [0_u8; 64 * 1024];
        loop {
            // SAFETY: response is valid writable memory for recv.
            let received = unsafe {
                libc::recv(self.socket.as_raw_fd(), response.as_mut_ptr().cast(), response.len(), 0)
            };
            if received == -1 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                return Err(NetlinkError::Kernel(error.raw_os_error().unwrap_or(libc::EIO)));
            }
            let length = received as usize;
            let mut offset = 0;
            while offset + NLMSG_HEADER_LEN <= length {
                let message = &response[offset..length];
                let message_length = u32::from_ne_bytes(
                    message[0..4].try_into().map_err(|_| NetlinkError::ShortMessage)?,
                ) as usize;
                if message_length < NLMSG_HEADER_LEN || message_length > message.len() {
                    return Err(NetlinkError::InvalidLength);
                }
                let message_sequence = u32::from_ne_bytes(
                    message[8..12].try_into().map_err(|_| NetlinkError::ShortMessage)?,
                );
                if message_sequence == sequence {
                    if let Some(0) = parse_netlink_ack(&message[..message_length])? {
                        return Ok(());
                    }
                }
                offset += align4(message_length);
            }
        }
    }

    fn ifindex(name: &str) -> Result<u32, NetlinkError> {
        let name = CString::new(name).map_err(|_| NetlinkError::InvalidInterfaceName)?;
        // SAFETY: name is NUL-terminated and valid for the call.
        let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
        if index == 0 {
            Err(NetlinkError::Kernel(io::Error::last_os_error().raw_os_error().unwrap_or(libc::ENODEV)))
        } else {
            Ok(index)
        }
    }

    fn link_message(index: i32, flags: u32, change: u32) -> Vec<u8> {
        let mut payload = vec![0_u8; 16];
        payload[4..8].copy_from_slice(&index.to_ne_bytes());
        payload[8..12].copy_from_slice(&flags.to_ne_bytes());
        payload[12..16].copy_from_slice(&change.to_ne_bytes());
        payload
    }

    pub fn create_bridge(&self, name: &str) -> Result<u32, NetlinkError> {
        let mut payload = Self::link_message(0, 0, 0);
        append_attr(&mut payload, IFLA_IFNAME, name.as_bytes())?;
        append_attr(&mut payload, IFLA_LINKINFO, &{
            let mut info = Vec::new();
            append_attr(&mut info, IFLA_INFO_KIND, b"bridge\0")?;
            info
        })?;
        self.transact(RTM_NEWLINK, NLM_F_CREATE | NLM_F_EXCL, &payload)?;
        Self::ifindex(name)
    }

    pub fn ensure_bridge(
        &self,
        name: &str,
        gateway: Ipv4Addr,
        prefix: u8,
    ) -> Result<u32, NetlinkError> {
        let index = match self.create_bridge(name) {
            Ok(index) => index,
            Err(NetlinkError::Kernel(libc::EEXIST)) => Self::ifindex(name)?,
            Err(error) => return Err(error),
        };
        self.set_link_up(name)?;
        match self.add_ipv4(name, gateway, prefix) {
            Ok(()) | Err(NetlinkError::Kernel(libc::EEXIST)) => {}
            Err(error) => return Err(error),
        }
        Ok(index)
    }

    pub fn create_veth(&self, host_name: &str, peer_name: &str) -> Result<(u32, u32), NetlinkError> {
        let peer_c = CString::new(peer_name).map_err(|_| NetlinkError::InvalidInterfaceName)?;
        let mut veth_data = Vec::new();
        // VETH_INFO_PEER contains exactly one ifinfomsg followed by peer attributes.
        let mut peer_payload = vec![0_u8; 16];
        append_attr(&mut peer_payload, IFLA_IFNAME, peer_c.as_bytes_with_nul())?;
        append_attr(&mut veth_data, VETH_INFO_PEER, &peer_payload)?;

        let mut info = Vec::new();
        append_attr(&mut info, IFLA_INFO_KIND, b"veth\0")?;
        append_nested_attr(&mut info, IFLA_INFO_DATA, &veth_data)?;

        let host_name_c = CString::new(host_name).map_err(|_| NetlinkError::InvalidInterfaceName)?;
        let mut payload = Self::link_message(0, 0, 0);
        append_attr(&mut payload, IFLA_IFNAME, host_name_c.as_bytes_with_nul())?;
        append_nested_attr(&mut payload, IFLA_LINKINFO, &info)?;
        self.transact(RTM_NEWLINK, NLM_F_CREATE | NLM_F_EXCL, &payload)?;
        Ok((Self::ifindex(host_name)?, Self::ifindex(peer_name)?))
    }

    pub fn set_link_up(&self, name: &str) -> Result<(), NetlinkError> {
        let index = Self::ifindex(name)? as i32;
        let payload = Self::link_message(index, libc::IFF_UP as u32, libc::IFF_UP as u32);
        self.transact(RTM_SETLINK, 0, &payload)
    }

    pub fn rename_link(&self, current_name: &str, new_name: &str) -> Result<(), NetlinkError> {
        let index = Self::ifindex(current_name)? as i32;
        let new_name = CString::new(new_name).map_err(|_| NetlinkError::InvalidInterfaceName)?;
        let mut payload = Self::link_message(index, 0, 0);
        append_attr(&mut payload, IFLA_IFNAME, new_name.as_bytes_with_nul())?;
        self.transact(RTM_SETLINK, 0, &payload)
    }

    pub fn set_master(&self, name: &str, master: &str) -> Result<(), NetlinkError> {
        let index = Self::ifindex(name)? as i32;
        let master_index = Self::ifindex(master)?;
        let mut payload = Self::link_message(index, 0, 0);
        append_attr(&mut payload, IFLA_MASTER, &master_index.to_ne_bytes())?;
        self.transact(RTM_SETLINK, 0, &payload)
    }

    pub fn move_link_to_pid(&self, name: &str, pid: u32) -> Result<(), NetlinkError> {
        let index = Self::ifindex(name)? as i32;
        let mut payload = Self::link_message(index, 0, 0);
        append_attr(&mut payload, IFLA_NET_NS_PID, &pid.to_ne_bytes())?;
        self.transact(RTM_SETLINK, 0, &payload)
    }

    /// Delete an interface if it still exists. A veth peer is automatically
    /// removed when the network namespace owning its counterpart is destroyed,
    /// so cleanup must treat ENODEV as an already-completed deletion.
    pub fn delete_link(&self, name: &str) -> Result<(), NetlinkError> {
        let index = match Self::ifindex(name) {
            Ok(index) => index as i32,
            Err(NetlinkError::Kernel(code)) if code == libc::ENODEV || code == libc::ENXIO => return Ok(()),
            Err(error) => return Err(error),
        };
        let payload = Self::link_message(index, 0, 0);
        match self.transact(RTM_DELLINK, 0, &payload) {
            Ok(()) => Ok(()),
            Err(NetlinkError::Kernel(code)) if code == libc::ENODEV || code == libc::ENXIO => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub fn add_ipv4(&self, name: &str, address: Ipv4Addr, prefix: u8) -> Result<(), NetlinkError> {
        if prefix > 32 {
            return Err(NetlinkError::InvalidLength);
        }
        let index = Self::ifindex(name)?;
        let mut payload = vec![0_u8; 8];
        payload[0] = libc::AF_INET as u8;
        payload[1] = prefix;
        payload[3] = RT_SCOPE_UNIVERSE;
        payload[4..8].copy_from_slice(&index.to_ne_bytes());
        let octets = address.octets();
        append_attr(&mut payload, IFA_ADDRESS, &octets)?;
        append_attr(&mut payload, IFA_LOCAL, &octets)?;
        self.transact(RTM_NEWADDR, NLM_F_CREATE | NLM_F_EXCL, &payload)
    }

    pub fn add_default_route(&self, interface: &str, gateway: Ipv4Addr) -> Result<(), NetlinkError> {
        let index = Self::ifindex(interface)?;
        let mut payload = [0_u8; 12].to_vec();
        payload[0] = libc::AF_INET as u8;
        payload[4] = RT_TABLE_MAIN;
        payload[5] = RTPROT_BOOT;
        payload[6] = RT_SCOPE_UNIVERSE;
        payload[7] = RTN_UNICAST;
        append_attr(&mut payload, RTA_OIF, &index.to_ne_bytes())?;
        append_attr(&mut payload, RTA_GATEWAY, &gateway.octets())?;
        self.transact(RTM_NEWROUTE, NLM_F_CREATE | NLM_F_EXCL, &payload)
    }

    pub fn create_vxlan(
        &self,
        name: &str,
        vni: u32,
        underlay_interface: &str,
        local: Ipv4Addr,
        group: Ipv4Addr,
        port: u16,
    ) -> Result<u32, NetlinkError> {
        let link_index = Self::ifindex(underlay_interface)?;
        let mut data = Vec::new();
        append_attr(&mut data, IFLA_VXLAN_ID, &vni.to_ne_bytes())?;
        append_attr(&mut data, IFLA_VXLAN_LINK, &link_index.to_ne_bytes())?;
        append_attr(&mut data, IFLA_VXLAN_LOCAL, &local.octets())?;
        append_attr(&mut data, IFLA_VXLAN_GROUP, &group.octets())?;
        append_attr(&mut data, IFLA_VXLAN_PORT, &port.to_be_bytes())?;
        let mut info = Vec::new();
        append_attr(&mut info, IFLA_INFO_KIND, b"vxlan\0")?;
        append_nested_attr(&mut info, IFLA_INFO_DATA, &data)?;
        let interface_name = CString::new(name).map_err(|_| NetlinkError::InvalidInterfaceName)?;
        let mut payload = Self::link_message(0, 0, 0);
        append_attr(&mut payload, IFLA_IFNAME, interface_name.as_bytes_with_nul())?;
        append_nested_attr(&mut payload, IFLA_LINKINFO, &info)?;
        self.transact(RTM_NEWLINK, NLM_F_CREATE | NLM_F_EXCL, &payload)?;
        Self::ifindex(name)
    }
}

#[derive(Debug)]
pub struct Ipv4Pool {
    first: u32,
    last: u32,
    cursor: u32,
    allocated: HashSet<Ipv4Addr>,
}

impl Ipv4Pool {
    pub fn new(network: Ipv4Addr, prefix: u8) -> Result<Self, &'static str> {
        if prefix > 30 {
            return Err("pool prefix must leave network and broadcast addresses");
        }
        let mask = u32::MAX.checked_shl(u32::from(32 - prefix)).unwrap_or(0);
        let base = u32::from(network) & mask;
        let broadcast = base | !mask;
        Ok(Self {
            first: base + 1,
            last: broadcast - 1,
            cursor: base + 1,
            allocated: HashSet::new(),
        })
    }

    pub fn allocate(&mut self) -> Option<Ipv4Addr> {
        let capacity = self.last.saturating_sub(self.first).saturating_add(1);
        for _ in 0..capacity {
            let candidate = self.cursor;
            self.cursor = if self.cursor >= self.last { self.first } else { self.cursor + 1 };
            let address = Ipv4Addr::from(candidate);
            if self.allocated.insert(address) {
                return Some(address);
            }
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

    pub fn allocated_count(&self) -> usize {
        self.allocated.len()
    }
}

#[derive(Clone, Default)]
pub struct ServiceDns {
    records: Arc<RwLock<HashMap<String, Ipv4Addr>>>,
}

impl ServiceDns {
    pub fn register(&self, service: &str, address: Ipv4Addr) -> Result<(), NetlinkError> {
        let name = normalize_service_name(service)?;
        self.records.write().map_err(|_| NetlinkError::InvalidServiceName)?.insert(name, address);
        Ok(())
    }

    pub fn remove(&self, service: &str) -> Result<bool, NetlinkError> {
        let name = normalize_service_name(service)?;
        Ok(self.records.write().map_err(|_| NetlinkError::InvalidServiceName)?.remove(&name).is_some())
    }

    pub fn resolve(&self, name: &str) -> Option<Ipv4Addr> {
        let normalized = normalize_service_name(name).ok()?;
        self.records.read().ok()?.get(&normalized).copied()
    }

    pub async fn serve_udp(&self, address: SocketAddr) -> io::Result<()> {
        let socket = UdpSocket::bind(address).await?;
        let mut buffer = vec![0_u8; 4096];
        loop {
            let (length, peer) = socket.recv_from(&mut buffer).await?;
            if let Some(response) = self.handle_dns_query(&buffer[..length]) {
                socket.send_to(&response, peer).await?;
            }
        }
    }

    pub async fn serve_tcp(&self, address: SocketAddr) -> io::Result<()> {
        let listener = TcpListener::bind(address).await?;
        loop {
            let (mut stream, _) = listener.accept().await?;
            let dns = self.clone();
            tokio::spawn(async move {
                let _ = dns.handle_tcp_client(&mut stream).await;
            });
        }
    }

    async fn handle_tcp_client(&self, stream: &mut TcpStream) -> io::Result<()> {
        loop {
            let length = match stream.read_u16().await {
                Ok(length) => usize::from(length),
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(error) => return Err(error),
            };
            if !(12..=4096).contains(&length) {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid DNS TCP frame length"));
            }
            let mut request = vec![0_u8; length];
            stream.read_exact(&mut request).await?;
            let response = self.handle_dns_query(&request).unwrap_or_default();
            stream.write_u16(u16::try_from(response.len()).unwrap_or(0)).await?;
            stream.write_all(&response).await?;
        }
    }

    fn handle_dns_query(&self, request: &[u8]) -> Option<Vec<u8>> {
        let (question_end, name, record_type) = parse_dns_question(request).ok()?;
        if request.len() < 12 || request[4..6] != [0, 1] {
            return None;
        }
        let registered_address = self.resolve(&name);
        let address = if record_type == 1 {
            registered_address
        } else {
            None
        };
        let mut response = Vec::with_capacity(question_end + 32);
        response.extend_from_slice(&request[0..2]);
        let request_flags = u16::from_be_bytes([request[2], request[3]]);
        // A known service queried for an unsupported RR type (for example AAAA)
        // must receive NOERROR/NODATA rather than NXDOMAIN; libc/musl resolvers
        // otherwise discard the name before retrying its A query.
        let response_code = if registered_address.is_some() { 0 } else { 3 };
        let response_flags = 0x8000 | 0x0080 | (request_flags & 0x0100) | response_code;
        response.extend_from_slice(&response_flags.to_be_bytes());
        response.extend_from_slice(&1_u16.to_be_bytes());
        response.extend_from_slice(&(u16::from(address.is_some())).to_be_bytes());
        response.extend_from_slice(&0_u16.to_be_bytes());
        response.extend_from_slice(&0_u16.to_be_bytes());
        response.extend_from_slice(&request[12..question_end]);
        if let Some(address) = address {
            response.extend_from_slice(&[0xc0, 0x0c]);
            response.extend_from_slice(&1_u16.to_be_bytes());
            response.extend_from_slice(&1_u16.to_be_bytes());
            response.extend_from_slice(&30_u32.to_be_bytes());
            response.extend_from_slice(&4_u16.to_be_bytes());
            response.extend_from_slice(&address.octets());
        }
        Some(response)
    }
}

fn normalize_service_name(service: &str) -> Result<String, NetlinkError> {
    let service = service.trim_end_matches('.');
    let name = service.strip_suffix(".orbit.internal").unwrap_or(service);
    if name.is_empty()
        || name.len() > 63
        || !name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(NetlinkError::InvalidServiceName);
    }
    Ok(name.to_ascii_lowercase())
}

fn parse_dns_question(request: &[u8]) -> Result<(usize, String, u16), NetlinkError> {
    if request.len() < 17 {
        return Err(NetlinkError::InvalidDnsMessage);
    }
    let mut offset = 12;
    let mut labels = Vec::new();
    loop {
        let length = *request.get(offset).ok_or(NetlinkError::InvalidDnsMessage)? as usize;
        offset += 1;
        if length == 0 {
            break;
        }
        if length > 63 || offset + length > request.len() {
            return Err(NetlinkError::InvalidDnsMessage);
        }
        let label = std::str::from_utf8(&request[offset..offset + length]).map_err(|_| NetlinkError::InvalidDnsMessage)?;
        labels.push(label.to_ascii_lowercase());
        offset += length;
    }
    if offset + 4 > request.len() {
        return Err(NetlinkError::InvalidDnsMessage);
    }
    let record_type = u16::from_be_bytes([request[offset], request[offset + 1]]);
    let name = labels.join(".");
    offset += 4;
    Ok((offset, name, record_type))
}

/// Starts a TCP host-port forwarder. It remains active until the supplied task is aborted.
pub async fn forward_tcp(listen: SocketAddr, target: SocketAddr) -> io::Result<()> {
    let listener = TcpListener::bind(listen).await?;
    loop {
        let (mut incoming, _) = listener.accept().await?;
        tokio::spawn(async move {
            if let Ok(mut outgoing) = TcpStream::connect(target).await {
                let _ = tokio::io::copy_bidirectional(&mut incoming, &mut outgoing).await;
            }
        });
    }
}

/// Starts a UDP host-port forwarder with one short-lived upstream socket per datagram.
pub async fn forward_udp(listen: SocketAddr, target: SocketAddr) -> io::Result<()> {
    let socket = Arc::new(UdpSocket::bind(listen).await?);
    let mut buffer = vec![0_u8; 65_535];
    loop {
        let (length, peer) = socket.recv_from(&mut buffer).await?;
        let payload = buffer[..length].to_vec();
        let listener = Arc::clone(&socket);
        tokio::spawn(async move {
            let bind_address = match target {
                SocketAddr::V4(_) => SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
                SocketAddr::V6(_) => "[::]:0".parse().unwrap_or(target),
            };
            let Ok(upstream) = UdpSocket::bind(bind_address).await else { return; };
            if upstream.connect(target).await.is_err() || upstream.send(&payload).await.is_err() {
                return;
            }
            let mut response = vec![0_u8; 65_535];
            if let Ok(Ok(received)) = timeout(Duration::from_secs(2), upstream.recv(&mut response)).await {
                let _ = listener.send_to(&response[..received], peer).await;
            }
        });
    }
}

/// Connect a new veth peer to a Linux bridge and configure its address inside a PID's netns.
/// Call only while the caller owns the target PID and the bridge/veth naming namespace.
pub fn attach_container_veth(
    bridge: &str,
    host_ifname: &str,
    peer_ifname: &str,
    pid: u32,
    address: Ipv4Addr,
    prefix: u8,
    gateway: Ipv4Addr,
) -> Result<(), NetlinkError> {
    let route = NetlinkRoute::open()?;
    route.ensure_bridge(bridge, gateway, prefix)?;
    let temporary_peer = format!("op{:x}", pid);
    route.create_veth(host_ifname, &temporary_peer)?;
    let setup = (|| {
        route.set_master(host_ifname, bridge)?;
        route.set_link_up(host_ifname)?;
        route.move_link_to_pid(&temporary_peer, pid)?;
        configure_interface_in_namespace(pid, &temporary_peer, peer_ifname, address, prefix, gateway)?;
        Ok::<(), NetlinkError>(())
    })();
    if let Err(error) = setup {
        let _ = route.delete_link(host_ifname);
        return Err(error);
    }
    Ok(())
}

/// Configure the peer inside its network namespace using a dedicated temporary thread.
/// setns is per-thread for network namespaces; other Tokio/runtime threads are unaffected.
pub fn configure_interface_in_namespace(
    pid: u32,
    temporary_interface: &str,
    final_interface: &str,
    address: Ipv4Addr,
    prefix: u8,
    gateway: Ipv4Addr,
) -> Result<(), NetlinkError> {
    let path = format!("/proc/{pid}/ns/net");
    let ns_path = CString::new(path).map_err(|_| NetlinkError::InvalidLength)?;
    // SAFETY: the path is a NUL-terminated procfs namespace path.
    let ns_fd = unsafe { libc::open(ns_path.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
    if ns_fd == -1 {
        return Err(NetlinkError::Kernel(io::Error::last_os_error().raw_os_error().unwrap_or(libc::ENOENT)));
    }
    // SAFETY: the descriptor is valid and transferred to OwnedFd.
    let namespace = unsafe { OwnedFd::from_raw_fd(ns_fd) };
    let temporary_interface = temporary_interface.to_owned();
    let final_interface = final_interface.to_owned();
    std::thread::spawn(move || {
        // SAFETY: setns changes only this dedicated thread's network namespace.
        if unsafe { libc::setns(namespace.as_raw_fd(), libc::CLONE_NEWNET) } == -1 {
            return Err(NetlinkError::Kernel(io::Error::last_os_error().raw_os_error().unwrap_or(libc::EPERM)));
        }
        let route = NetlinkRoute::open()?;
        route.rename_link(&temporary_interface, &final_interface)?;
        route.set_link_up(&final_interface)?;
        route.add_ipv4(&final_interface, address, prefix)?;
        route.add_default_route(&final_interface, gateway)?;
        Ok(())
    })
    .join()
    .map_err(|_| NetlinkError::Kernel(libc::EFAULT))?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dns_question(name: &str, record_type: u16) -> Vec<u8> {
        let mut request = vec![0x12, 0x34, 0x01, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0];
        for label in name.split('.') {
            request.push(label.len() as u8);
            request.extend_from_slice(label.as_bytes());
        }
        request.push(0);
        request.extend_from_slice(&record_type.to_be_bytes());
        request.extend_from_slice(&1_u16.to_be_bytes());
        request
    }

    #[test]
    fn netlink_ack_parser_validates_lengths() {
        let mut message = encode_netlink(NetlinkHeader { message_type: NLMSG_ERROR, flags: 0, sequence: 7, pid: 0 }, &0_i32.to_ne_bytes()).expect("encode");
        assert_eq!(parse_netlink_ack(&message).expect("parse"), Some(0));
        message[0] = 1;
        assert_eq!(parse_netlink_ack(&message), Err(NetlinkError::InvalidLength));
    }

    #[test]
    fn ipam_allocates_unique_addresses_and_reuses_released_lease() {
        let mut pool = Ipv4Pool::new(Ipv4Addr::new(10, 42, 0, 0), 29).expect("pool");
        let first = pool.allocate().expect("first lease");
        let second = pool.allocate().expect("second lease");
        assert_ne!(first, second);
        assert!(pool.release(first));
        assert_eq!(pool.allocate(), Some(first));
    }

    #[test]
    fn dns_registry_answers_service_a_records() {
        let dns = ServiceDns::default();
        dns.register("api", Ipv4Addr::new(10, 88, 0, 4)).expect("register");
        let response = dns.handle_dns_query(&dns_question("api.orbit.internal", 1)).expect("answer");
        assert_eq!(&response[0..2], &[0x12, 0x34]);
        assert_eq!(u16::from_be_bytes([response[6], response[7]]), 1);
        assert_eq!(&response[response.len() - 4..], &[10, 88, 0, 4]);
        assert_eq!(dns.resolve("api.orbit.internal"), Some(Ipv4Addr::new(10, 88, 0, 4)));
    }

    #[test]
    fn dns_rejects_invalid_service_names() {
        let dns = ServiceDns::default();
        assert!(dns.register("../etc/passwd", Ipv4Addr::LOCALHOST).is_err());
    }

    #[test]
    fn dns_returns_noerror_nodata_for_registered_aaaa_question() {
        let dns = ServiceDns::default();
        dns.register("api", Ipv4Addr::new(10, 88, 0, 2)).expect("register");
        let response = dns.handle_dns_query(&dns_question("api.orbit.internal", 28)).expect("AAAA response");
        let flags = u16::from_be_bytes([response[2], response[3]]);
        let answers = u16::from_be_bytes([response[6], response[7]]);
        assert_eq!(flags & 0x000f, 0, "registered service AAAA query must not be NXDOMAIN");
        assert_eq!(answers, 0, "no AAAA RR should be fabricated");
    }
}
