#![deny(warnings)]
use std::io::{self, BufRead, Read, Write};
use std::ffi::CString;
use std::os::unix::fs::MetadataExt;
use std::net::{Ipv4Addr, TcpListener, TcpStream, UdpSocket};
use std::str::FromStr;
use std::thread;
use std::time::Duration;

fn parse_ipv4(value: &str) -> Result<Ipv4Addr, Box<dyn std::error::Error>> {
    Ok(Ipv4Addr::from_str(value)?)
}

fn wait_for_go() -> io::Result<()> {
    let mut line = String::new();
    io::stdin().lock().read_line(&mut line)?;
    if line.trim() == "GO" {
        Ok(())
    } else {
        Err(io::Error::new(io::ErrorKind::PermissionDenied, "parent did not release namespace helper"))
    }
}

fn run_server(address: Ipv4Addr) -> Result<(), Box<dyn std::error::Error>> {
    let tcp_listener = TcpListener::bind((address, 9000))?;
    let udp_socket = UdpSocket::bind((address, 9001))?;
    udp_socket.set_read_timeout(Some(Duration::from_millis(250)))?;
    thread::spawn(move || {
        let mut buffer = [0_u8; 2048];
        loop {
            match udp_socket.recv_from(&mut buffer) {
                Ok((length, peer)) => {
                    let _ = udp_socket.send_to(&buffer[..length], peer);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock || error.kind() == io::ErrorKind::TimedOut => {}
                Err(_) => return,
            }
        }
    });

    for incoming in tcp_listener.incoming() {
        let mut stream = incoming?;
        let mut buffer = [0_u8; 2048];
        loop {
            let length = stream.read(&mut buffer)?;
            if length == 0 {
                break;
            }
            let stop = &buffer[..length] == b"ORBIT_STOP";
            stream.write_all(&buffer[..length])?;
            if stop {
                return Ok(());
            }
        }
    }
    Ok(())
}

fn build_dns_query(name: &str, id: u16) -> Vec<u8> {
    let mut request = Vec::with_capacity(128);
    request.extend_from_slice(&id.to_be_bytes());
    request.extend_from_slice(&0x0100_u16.to_be_bytes());
    request.extend_from_slice(&1_u16.to_be_bytes());
    request.extend_from_slice(&0_u16.to_be_bytes());
    request.extend_from_slice(&0_u16.to_be_bytes());
    request.extend_from_slice(&0_u16.to_be_bytes());
    for label in name.split('.') {
        request.push(label.len() as u8);
        request.extend_from_slice(label.as_bytes());
    }
    request.push(0);
    request.extend_from_slice(&1_u16.to_be_bytes());
    request.extend_from_slice(&1_u16.to_be_bytes());
    request
}

fn dns_answer_ipv4(response: &[u8], id: u16) -> Result<Ipv4Addr, Box<dyn std::error::Error>> {
    if response.len() < 12 || u16::from_be_bytes([response[0], response[1]]) != id {
        return Err("DNS transaction ID mismatch".into());
    }
    let answers = u16::from_be_bytes([response[6], response[7]]);
    if answers == 0 || u16::from_be_bytes([response[2], response[3]]) & 0x000f != 0 {
        return Err("DNS service record was not resolved".into());
    }
    let mut offset = 12;
    loop {
        let label_len = *response.get(offset).ok_or("short DNS question")? as usize;
        offset += 1;
        if label_len == 0 {
            break;
        }
        offset = offset.checked_add(label_len).ok_or("DNS offset overflow")?;
        if offset > response.len() {
            return Err("short DNS question label".into());
        }
    }
    offset += 4;
    if response.get(offset).is_some_and(|byte| byte & 0xc0 == 0xc0) {
        offset += 2;
    } else {
        return Err("DNS answer owner name is not compressed".into());
    }
    offset += 8;
    let data_len = u16::from_be_bytes([
        *response.get(offset).ok_or("short DNS answer length")?,
        *response.get(offset + 1).ok_or("short DNS answer length")?,
    ]) as usize;
    offset += 2;
    if data_len != 4 || offset + 4 > response.len() {
        return Err("DNS answer is not an IPv4 A record".into());
    }
    Ok(Ipv4Addr::new(response[offset], response[offset + 1], response[offset + 2], response[offset + 3]))
}

fn query_dns_udp(gateway: Ipv4Addr) -> Result<Ipv4Addr, Box<dyn std::error::Error>> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
    socket.set_read_timeout(Some(Duration::from_secs(4)))?;
    let request = build_dns_query("api.orbit.internal", 0x4321);
    socket.send_to(&request, (gateway, 1053))?;
    let mut response = [0_u8; 4096];
    let (length, _) = socket.recv_from(&mut response)?;
    dns_answer_ipv4(&response[..length], 0x4321)
}

fn query_dns_tcp(gateway: Ipv4Addr) -> Result<Ipv4Addr, Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect((gateway, 1053))?;
    stream.set_read_timeout(Some(Duration::from_secs(4)))?;
    let request = build_dns_query("api.orbit.internal", 0x5678);
    stream.write_all(&(request.len() as u16).to_be_bytes())?;
    stream.write_all(&request)?;
    let mut size = [0_u8; 2];
    stream.read_exact(&mut size)?;
    let length = usize::from(u16::from_be_bytes(size));
    let mut response = vec![0_u8; length];
    stream.read_exact(&mut response)?;
    dns_answer_ipv4(&response, 0x5678)
}

fn run_client(address: Ipv4Addr, gateway: Ipv4Addr) -> Result<(), Box<dyn std::error::Error>> {
    let udp_dns_ip = query_dns_udp(gateway)?;
    let tcp_dns_ip = query_dns_tcp(gateway)?;
    let service_ip = Ipv4Addr::new(10, 88, 0, 2);
    if udp_dns_ip != service_ip || tcp_dns_ip != service_ip {
        return Err(format!("DNS mismatch: UDP={udp_dns_ip}, TCP={tcp_dns_ip}, expected={service_ip}").into());
    }

    let mut tcp = TcpStream::connect((udp_dns_ip, 9000))?;
    tcp.set_read_timeout(Some(Duration::from_secs(4)))?;
    tcp.write_all(b"namespace-tcp-probe")?;
    let mut tcp_reply = [0_u8; 19];
    tcp.read_exact(&mut tcp_reply)?;
    if &tcp_reply != b"namespace-tcp-probe" {
        return Err("cross-namespace TCP echo mismatch".into());
    }

    let udp = UdpSocket::bind((address, 0))?;
    udp.set_read_timeout(Some(Duration::from_secs(4)))?;
    udp.send_to(b"namespace-udp-probe", (udp_dns_ip, 9001))?;
    let mut udp_reply = [0_u8; 19];
    let (length, _) = udp.recv_from(&mut udp_reply)?;
    if &udp_reply[..length] != b"namespace-udp-probe" {
        return Err("cross-namespace UDP echo mismatch".into());
    }
    println!("CLIENT_NETWORK_GATE_OK");
    Ok(())
}


fn run_container_app_server() -> Result<(), Box<dyn std::error::Error>> {
    let tcp_listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 9000))?;
    let udp_socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 9001))?;
    udp_socket.set_read_timeout(Some(Duration::from_millis(250)))?;
    thread::spawn(move || {
        let mut buffer = [0_u8; 65_535];
        loop {
            match udp_socket.recv_from(&mut buffer) {
                Ok((length, peer)) => {
                    let _ = udp_socket.send_to(&buffer[..length], peer);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock || error.kind() == io::ErrorKind::TimedOut => {}
                Err(_) => return,
            }
        }
    });
    for incoming in tcp_listener.incoming() {
        let mut stream = incoming?;
        thread::spawn(move || {
            let mut request = [0_u8; 2048];
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = stream.read(&mut request);
            let body = b"ORBIT-NETWORK-OK\n";
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(header.as_bytes());
            let _ = stream.write_all(body);
        });
    }
    Ok(())
}

fn run_low_port_http_server() -> Result<(), Box<dyn std::error::Error>> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let effective_capabilities = status.lines()
        .find_map(|line| line.strip_prefix("CapEff:\t"))
        .ok_or("container effective capability set is missing")?;
    const EXPECTED_CAPABILITY_MASK: u64 = (1 << 0) | (1 << 6) | (1 << 7);
    let effective = u64::from_str_radix(effective_capabilities, 16)?;
    if effective != EXPECTED_CAPABILITY_MASK {
        return Err(format!(
            "container effective capability set {effective:#x} differs from the minimal CHOWN/SETGID/SETUID baseline {EXPECTED_CAPABILITY_MASK:#x}"
        ).into());
    }
    let bounding_capabilities = status.lines()
        .find_map(|line| line.strip_prefix("CapBnd:\t"))
        .ok_or("container capability bounding set is missing")?;
    let bounding = u64::from_str_radix(bounding_capabilities, 16)?;
    if bounding != EXPECTED_CAPABILITY_MASK {
        return Err(format!(
            "container capability bounding set {bounding:#x} differs from the minimal baseline {EXPECTED_CAPABILITY_MASK:#x}"
        ).into());
    }
    // Reproduce the ownership and identity setup used by nginx:alpine.
    // All IDs must be mapped into this container's user namespace.
    const WORKER_ID: libc::uid_t = 101;
    let ownership_probe = "/tmp/orbit-userns-owner-probe";
    std::fs::write(ownership_probe, b"probe")?;
    let ownership_probe_c = CString::new(ownership_probe)?;
    // SAFETY: ownership_probe_c is a valid, NUL-terminated path that remains alive
    // for the duration of chown; the requested IDs are the mapped container IDs.
    if unsafe { libc::chown(ownership_probe_c.as_ptr(), WORKER_ID, WORKER_ID) } != 0 {
        return Err(format!("chown to mapped worker UID/GID 101 failed: {}", io::Error::last_os_error()).into());
    }
    let metadata = std::fs::metadata(ownership_probe)?;
    if metadata.uid() != WORKER_ID || metadata.gid() != WORKER_ID {
        return Err(format!(
            "ownership mapping mismatch: file is {}:{}, expected 101:101",
            metadata.uid(), metadata.gid()
        ).into());
    }
    // SAFETY: supplementary_groups points to a live, one-element GID array for
    // the duration of setgroups; the GID is mapped in the rootful user namespace.
    let supplementary_groups = [WORKER_ID];
    if unsafe { libc::setgroups(supplementary_groups.len(), supplementary_groups.as_ptr()) } != 0 {
        return Err(format!("setgroups([101]) failed: {}", io::Error::last_os_error()).into());
    }
    // SAFETY: setgid/setuid change only this helper process's credentials within
    // its dedicated user namespace; the minimal workload capability set includes
    // the corresponding namespace-scoped capabilities.
    if unsafe { libc::setgid(WORKER_ID) } != 0 {
        return Err(format!("setgid(101) failed: {}", io::Error::last_os_error()).into());
    }
    // SAFETY: setuid changes only this helper process's credentials in the user namespace.
    if unsafe { libc::setuid(WORKER_ID) } != 0 {
        return Err(format!("setuid(101) failed: {}", io::Error::last_os_error()).into());
    }
    // SAFETY: geteuid/getegid are scalar queries with no pointer arguments.
    if unsafe { libc::geteuid() } != WORKER_ID || unsafe { libc::getegid() } != WORKER_ID {
        return Err("container did not adopt worker identity 101:101".into());
    }
    // Linux clears effective capabilities when this root process switches to
    // a non-root worker. The bounding set remains the explicit three-capability
    // baseline, but the worker itself must run with no effective capabilities.
    let worker_status = std::fs::read_to_string("/proc/self/status")?;
    let worker_effective = worker_status.lines()
        .find_map(|line| line.strip_prefix("CapEff:\t"))
        .ok_or("worker effective capability set is missing")?;
    if u64::from_str_radix(worker_effective, 16)? != 0 {
        return Err("non-root worker unexpectedly retained effective capabilities".into());
    }
    let worker_bounding = worker_status.lines()
        .find_map(|line| line.strip_prefix("CapBnd:\t"))
        .ok_or("worker capability bounding set is missing")?;
    if u64::from_str_radix(worker_bounding, 16)? != EXPECTED_CAPABILITY_MASK {
        return Err("non-root worker bounding set differs from the minimal baseline".into());
    }
    std::fs::remove_file(ownership_probe)?;
    // Port 80 is available to this non-root worker only because the setting is
    // isolated to this container's network namespace; CAP_NET_BIND_SERVICE is absent.
    let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 80))?;
    let (mut stream, _) = listener.accept()?;
    let mut request = [0_u8; 2048];
    let _ = stream.read(&mut request)?;
    let body = b"ORBIT-LOW-PORT-OK\n";
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body)?;
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let role = arguments.next().ok_or("helper role missing")?;
    if role == "app-server-low-port" {
        return run_low_port_http_server();
    }
    let address = parse_ipv4(&arguments.next().ok_or("container address missing")?)?;
    let gateway = parse_ipv4(&arguments.next().ok_or("gateway address missing")?)?;
    if role == "app-server" {
        return run_container_app_server();
    }

    // This helper is a fresh, single-threaded executable. It does not fork a
    // post-fork Rust child from a multi-threaded Tokio process.
    // SAFETY: unshare changes only this new helper process's network namespace.
    if unsafe { libc::unshare(libc::CLONE_NEWNET) } == -1 {
        return Err(io::Error::last_os_error().into());
    }
    println!("READY");
    io::stdout().flush()?;
    wait_for_go()?;

    match role.as_str() {
        "server" => run_server(address),
        "client" => run_client(address, gateway),
        _ => Err(format!("unknown helper role: {role}").into()),
    }
}
