// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Test-only transparent transport fault; TLS still terminates at the real MySQL server.

use super::MySqlConnectionConfig;
use std::net::{SocketAddr, TcpListener};
use tokio::{
    io::copy_bidirectional,
    net::TcpStream,
    sync::{mpsc, oneshot},
};

pub(super) enum Command {
    Cut(oneshot::Sender<()>),
    Stop,
}

pub(super) struct Relay {
    listener: TcpListener,
    upstream: SocketAddr,
}

impl Relay {
    pub(super) fn new(config: &MySqlConnectionConfig) -> Self {
        let upstream = SocketAddr::new(
            config.host().parse().expect("loopback IP fixture"),
            config.port(),
        );
        assert!(
            upstream.ip().is_loopback(),
            "test relay must stay on loopback"
        );
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("owned ephemeral listener");
        listener.set_nonblocking(true).unwrap();
        Self { listener, upstream }
    }

    pub(super) fn port(&self) -> u16 {
        self.listener.local_addr().unwrap().port()
    }

    pub(super) async fn run(self, mut commands: mpsc::Receiver<Command>) -> usize {
        let listener = tokio::net::TcpListener::from_std(self.listener).unwrap();
        let mut connections = 0;
        loop {
            let mut client = tokio::select! {
                command = commands.recv() => {
                    assert!(matches!(command, Some(Command::Stop)), "relay stopped explicitly");
                    return connections;
                },
                accepted = listener.accept() => accepted.expect("loopback accept").0,
            };
            connections += 1;
            assert!(connections <= 2, "bounded original/replacement connections");
            let mut server = TcpStream::connect(self.upstream)
                .await
                .expect("real fixture transport");
            let command = tokio::select! {
                command = commands.recv() => command.expect("owned relay command"),
                result = copy_bidirectional(&mut client, &mut server) => {
                    assert!(result.is_ok() || result.as_ref().is_err_and(|error| matches!(
                        error.kind(), std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::UnexpectedEof
                    )), "only normal connection teardown");
                    continue;
                },
            };
            // Owned sockets are dropped before the handoff; no driver error is injected.
            drop(client);
            drop(server);
            match command {
                Command::Cut(done) => done.send(()).expect("observed real transport closure"),
                Command::Stop => return connections,
            }
        }
    }
}
