#![deny(warnings)]
use orbit_network::{forward_tcp, forward_udp, ServiceDns};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream as TokioTcpStream;
use tokio::net::UdpSocket as TokioUdpSocket;

fn free_tcp_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .expect("reserve host TCP port")
        .local_addr()
        .expect("TCP address")
        .port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind(("127.0.0.1", 0))
        .expect("reserve host UDP port")
        .local_addr()
        .expect("UDP address")
        .port()
}

fn wait_for_server(address: SocketAddr, child: &mut Child) {
    for _ in 0..80 {
        if let Some(status) = child.try_wait().expect("check server process") {
            panic!("container server exited before listening: {status}");
        }
        if TcpStream::connect_timeout(&address, Duration::from_millis(100)).is_ok() {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!("container HTTP server did not become ready at {address}");
}

fn run_cli(executable: &str, args: &[&str], home: &std::path::Path) -> std::process::Output {
    Command::new(executable)
        .args(args)
        .env("ORBIT_HOME", home)
        .env("ORBIT_CGROUP_ROOT", "/sys/fs/cgroup")
        .output()
        .expect("run orbit CLI container")
}

#[test]
fn two_alpine_containers_resolve_service_dns_and_receive_host_forwarded_tcp_udp() {
    if std::env::var_os("ORBIT_PRIVILEGED_TESTS").as_deref() != Some(std::ffi::OsStr::new("1")) {
        eprintln!("skipping privileged container network gate; set ORBIT_PRIVILEGED_TESTS=1");
        return;
    }
    // SAFETY: geteuid returns the effective user ID and takes no pointers.
    assert_eq!(unsafe { libc::geteuid() }, 0, "container network gate must run as root");

    let nonce = std::process::id();
    let home = std::env::temp_dir().join(format!("orbit-network-container-gate-{nonce}"));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).expect("create ORBIT test home");

    let gateway = Ipv4Addr::new(10, 88, 0, 1);
    let server_ip = Ipv4Addr::new(10, 88, 0, 2);
    let service_dns = ServiceDns::default();
    service_dns.register("api", server_ip).expect("register API service");

    let executable = env!("CARGO_BIN_EXE_orbit");
    let server_script = concat!(
        "mkdir -p /tmp/www; ",
        "printf 'ORBIT-NETWORK-OK\\n' > /tmp/www/index.html; ",
        "(while true; do busybox nc -u -l -p 9001 -e /bin/cat; done) >/dev/null 2>&1 & ",
        "exec busybox httpd -f -p 9000 -h /tmp/www"
    );
    let mut server = Command::new(executable)
        .args([
            "run",
            "--cpu", "1",
            "--memory", "128M",
            "--pids", "64",
            "--network-ip", "10.88.0.2",
            "alpine:latest",
            "--",
            "/bin/sh",
            "-c",
            server_script,
        ])
        .env("ORBIT_HOME", &home)
        .env("ORBIT_CGROUP_ROOT", "/sys/fs/cgroup")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn server container");
    wait_for_server(SocketAddr::from((server_ip, 9000)), &mut server);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("create integration runtime");
    let dns_udp_task = runtime.spawn({
        let service_dns = service_dns.clone();
        async move {
            service_dns.serve_udp(SocketAddr::from((gateway, 53))).await
        }
    });
    let dns_tcp_task = runtime.spawn({
        let service_dns = service_dns.clone();
        async move {
            service_dns.serve_tcp(SocketAddr::from((gateway, 53))).await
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

    runtime.block_on(async {
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let client_script = concat!(
        "set -e; ",
        "RESULT=\"$(busybox wget -qO- http://api.orbit.internal:9000/)\"; ",
        "test \"$RESULT\" = ORBIT-NETWORK-OK"
    );
    let client = run_cli(
        executable,
        &[
            "run",
            "--cpu", "1",
            "--memory", "128M",
            "--pids", "64",
            "--network-ip", "10.88.0.3",
            "alpine:latest",
            "--",
            "/bin/sh",
            "-c",
            client_script,
        ],
        &home,
    );
    assert!(
        client.status.success(),
        "client container could not resolve/reach api.orbit.internal\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&client.stdout),
        String::from_utf8_lossy(&client.stderr),
    );

    runtime.block_on(async {
        let mut tcp = TokioTcpStream::connect(("127.0.0.1", host_tcp_port))
            .await
            .expect("connect to host TCP forwarder");
        tcp.write_all(b"host-container-tcp").await.expect("write TCP probe");
        let mut response = vec![0_u8; 512];
        let length = tcp.read(&mut response).await.expect("read HTTP response");
        assert!(
            String::from_utf8_lossy(&response[..length]).contains("ORBIT-NETWORK-OK"),
            "host TCP forward did not reach the container HTTP server"
        );

        let udp = TokioUdpSocket::bind(("127.0.0.1", 0)).await.expect("bind host UDP client");
        udp.send_to(b"host-container-udp", ("127.0.0.1", host_udp_port))
            .await
            .expect("send UDP through port forwarder");
        let mut response = [0_u8; 128];
        let (length, _) = tokio::time::timeout(Duration::from_secs(5), udp.recv_from(&mut response))
            .await
            .expect("UDP forwarding timed out")
            .expect("receive UDP echo");
        assert_eq!(&response[..length], b"host-container-udp");
    });

    // Terminate the server workload and let the runtime remove its veth and cgroup.
    server.kill().expect("terminate server container");
    let status = server.wait().expect("wait server container");
    assert!(!status.success(), "SIGKILL should terminate the server CLI process");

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
    std::fs::remove_dir_all(home).expect("remove ORBIT test home");
}
