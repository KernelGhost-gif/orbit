#![deny(warnings)]
use orbit_network::{attach_container_veth, forward_tcp, forward_udp, NetlinkRoute, ServiceDns};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream as StdTcpStream, UdpSocket};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket as TokioUdpSocket};

struct NamespaceHelper {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl NamespaceHelper {
    fn start(role: &str, address: Ipv4Addr, gateway: Ipv4Addr) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_orbit-netns-helper"))
            .arg(role)
            .arg(address.to_string())
            .arg(gateway.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn isolated network namespace helper");
        let input = child.stdin.take().expect("helper stdin");
        let mut output = BufReader::new(child.stdout.take().expect("helper stdout"));
        let mut ready = String::new();
        output.read_line(&mut ready).expect("read helper readiness");
        assert_eq!(ready.trim(), "READY", "namespace helper failed before readiness");
        Self { child, input, output }
    }

    fn release(&mut self) {
        self.input.write_all(b"GO\n").expect("release network namespace helper");
        self.input.flush().expect("flush helper release");
    }

    fn read_line(&mut self) -> String {
        let mut line = String::new();
        self.output.read_line(&mut line).expect("read helper result");
        line
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }
}

fn free_tcp_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .expect("reserve TCP port")
        .local_addr()
        .expect("TCP local address")
        .port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind(("127.0.0.1", 0))
        .expect("reserve UDP port")
        .local_addr()
        .expect("UDP local address")
        .port()
}

#[test]
fn two_network_namespaces_resolve_services_exchange_packets_and_accept_host_forwards() {
    if std::env::var_os("ORBIT_PRIVILEGED_TESTS").as_deref() != Some(std::ffi::OsStr::new("1")) {
        eprintln!("skipping privileged Netlink gate; set ORBIT_PRIVILEGED_TESTS=1 to execute it");
        return;
    }
    // SAFETY: geteuid returns the effective user ID and takes no pointers.
    assert_eq!(unsafe { libc::geteuid() }, 0, "network gate must run as root or with CAP_NET_ADMIN");

    let gateway = Ipv4Addr::new(10, 88, 0, 1);
    let server_ip = Ipv4Addr::new(10, 88, 0, 2);
    let client_ip = Ipv4Addr::new(10, 88, 0, 3);
    let pid_suffix = std::process::id() % 900_000;
    let bridge = format!("ob{pid_suffix}");
    let server_host_if = format!("os{pid_suffix}");
    let server_peer_if = "eth0";
    let client_host_if = format!("oc{pid_suffix}");
    let client_peer_if = "eth0";

    let route = NetlinkRoute::open().expect("open NETLINK_ROUTE");
    route.ensure_bridge(&bridge, gateway, 24).expect("create and configure Linux bridge");

    let mut server = NamespaceHelper::start("server", server_ip, gateway);
    attach_container_veth(
        &bridge,
        &server_host_if,
        server_peer_if,
        server.pid(),
        server_ip,
        24,
        gateway,
    ).expect("attach server veth to isolated namespace");

    let mut client = NamespaceHelper::start("client", client_ip, gateway);
    attach_container_veth(
        &bridge,
        &client_host_if,
        client_peer_if,
        client.pid(),
        client_ip,
        24,
        gateway,
    ).expect("attach client veth to isolated namespace");

    let dns = ServiceDns::default();
    dns.register("api", server_ip).expect("register api service");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("create network test runtime");
    let dns_udp_task = runtime.spawn({
        let dns = dns.clone();
        async move {
            dns.serve_udp(SocketAddr::from((gateway, 1053))).await
        }
    });
    let dns_tcp_task = runtime.spawn({
        let dns = dns.clone();
        async move {
            dns.serve_tcp(SocketAddr::from((gateway, 1053))).await
        }
    });

    let host_tcp_port = free_tcp_port();
    let host_udp_port = free_udp_port();
    let tcp_forward_task = runtime.spawn(async move {
        forward_tcp(
            SocketAddr::from(([127, 0, 0, 1], host_tcp_port)),
            SocketAddr::from((server_ip, 9000)),
        ).await
    });
    let udp_forward_task = runtime.spawn(async move {
        forward_udp(
            SocketAddr::from(([127, 0, 0, 1], host_udp_port)),
            SocketAddr::from((server_ip, 9001)),
        ).await
    });

    std::thread::sleep(Duration::from_millis(150));
    server.release();
    client.release();

    let client_result = client.read_line();
    assert_eq!(client_result.trim(), "CLIENT_NETWORK_GATE_OK", "client failed its DNS/TCP/UDP probes");
    assert!(client.child.wait().expect("wait client helper").success());

    runtime.block_on(async {
        let mut tcp = TcpStream::connect(("127.0.0.1", host_tcp_port))
            .await
            .expect("connect through host TCP forwarder");
        tcp.write_all(b"host-forward-tcp").await.expect("write through TCP forwarder");
        let mut tcp_reply = [0_u8; 16];
        tcp.read_exact(&mut tcp_reply).await.expect("read through TCP forwarder");
        assert_eq!(&tcp_reply, b"host-forward-tcp");

        let udp = TokioUdpSocket::bind(("127.0.0.1", 0)).await.expect("bind host UDP probe");
        udp.send_to(b"host-forward-udp", ("127.0.0.1", host_udp_port))
            .await
            .expect("send through host UDP forwarder");
        let mut reply = [0_u8; 64];
        let (length, _) = tokio::time::timeout(Duration::from_secs(4), udp.recv_from(&mut reply))
            .await
            .expect("UDP forwarding timeout")
            .expect("receive UDP echo");
        assert_eq!(&reply[..length], b"host-forward-udp");
    });

    // Ask the namespace server to stop; it echoes the token before exiting.
    let mut stop = StdTcpStream::connect((server_ip, 9000)).expect("connect namespace server shutdown");
    stop.write_all(b"ORBIT_STOP").expect("send server shutdown");
    let mut stop_reply = [0_u8; 10];
    stop.read_exact(&mut stop_reply).expect("read server shutdown echo");
    assert_eq!(&stop_reply, b"ORBIT_STOP");
    assert!(server.child.wait().expect("wait server helper").success());

    dns_udp_task.abort();
    dns_tcp_task.abort();
    tcp_forward_task.abort();
    udp_forward_task.abort();
    runtime.block_on(async {
        let _ = dns_udp_task.await;
        let _ = dns_tcp_task.await;
        let _ = tcp_forward_task.await;
        let _ = udp_forward_task.await;
    });

    route.delete_link(&server_host_if).expect("remove server veth pair");
    route.delete_link(&client_host_if).expect("remove client veth pair");
    route.delete_link(&bridge).expect("remove test bridge");
}
