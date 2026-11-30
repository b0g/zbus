//! A full broadcast channel must never block the socket reader.
//!
//! This fork enables overflow unconditionally on the connection's message broadcast channels.
//! When a subscription's channel is full, the oldest message is dropped instead of suspending
//! the socket reader — which dispatches every message, signals and method call replies alike.
//! Suspending it freezes the whole connection.
//!
//! Note: with overflow always on there is no way to observe the frozen behaviour, so the
//! opposite case (upstream's default) is not covered here.

#![cfg(all(feature = "comms", feature = "service", feature = "default-rt"))]

use std::{sync::mpsc, time::Duration};

use futures_util::{StreamExt, future::Either, pin_mut};
use ntest::timeout;
use test_log::test;
use zbus::{Connection, block_on, connection, interface, object_server::InterfaceRef};

struct OverflowTestIface;

#[interface(name = "org.zbus.test.Overflow")]
impl OverflowTestIface {
    #[zbus(signal)]
    async fn state_changed(
        emitter: &zbus::object_server::SignalEmitter<'_>,
        state: &str,
    ) -> zbus::Result<()>;
}

#[zbus::proxy(interface = "org.zbus.test.Overflow", assume_defaults = true)]
trait OverflowTest {
    #[zbus(signal)]
    async fn state_changed(&self, state: &str) -> zbus::Result<()>;
}

async fn setup_server() -> zbus::Result<(Connection, InterfaceRef<OverflowTestIface>)> {
    let conn = connection::Builder::session()
        .serve_at("/org/zbus/test/Overflow", OverflowTestIface)
        .name("org.zbus.test.Overflow")
        .build()
        .await?;

    let iface_ref = conn
        .object_server()
        .interface::<_, OverflowTestIface>("/org/zbus/test/Overflow")
        .await?;

    Ok((conn, iface_ref))
}

/// Emit signals from a separate thread (server-side) so the client side is the only one
/// running on this thread's runtime.
fn emit_signals(iface_ref: InterfaceRef<OverflowTestIface>, count: u32) {
    std::thread::spawn(move || {
        block_on(async move {
            for i in 0..count {
                let emitter = iface_ref.signal_emitter();
                let _ = OverflowTestIface::state_changed(emitter, &format!("State{}", i)).await;
            }
        });
    });
}

fn emit_one_signal(iface_ref: InterfaceRef<OverflowTestIface>, state: &str) {
    let state = state.to_string();
    std::thread::spawn(move || {
        block_on(async move {
            let emitter = iface_ref.signal_emitter();
            let _ = OverflowTestIface::state_changed(emitter, &state).await;
        });
    });
}

/// Basic sanity: a signal can be received.
#[test]
#[timeout(15000)]
fn basic_signal_reception() {
    let (server_conn, iface_ref) = block_on(async { setup_server().await.unwrap() });
    let server_name = server_conn.unique_name().expect("unique name").clone();

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        block_on(async move {
            let client_conn = connection::Builder::session().build().await.unwrap();
            let proxy = OverflowTestProxy::builder(&client_conn)
                .destination(server_name)
                .path("/org/zbus/test/Overflow")
                .build()
                .await
                .unwrap();

            let mut stream = proxy.receive_state_changed().await.unwrap();

            emit_one_signal(iface_ref, "Hello");

            let received = stream.next().await.is_some();
            tx.send(received).unwrap();
        });
    });

    let received = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("timed out waiting for the signal");
    assert!(received, "Should receive the signal");

    drop(server_conn);
}

/// Subscribing to a signal still works after another subscription's buffer is full: the
/// connection is not frozen, so the socket reader kept reading (including the AddMatch reply).
#[test]
#[timeout(30000)]
fn allows_new_subscriptions_when_buffer_full() {
    let (server_conn, iface_ref) = block_on(async { setup_server().await.unwrap() });
    let server_name = server_conn.unique_name().expect("unique name").clone();

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        block_on(async move {
            let client_conn = connection::Builder::session().build().await.unwrap();
            let proxy = OverflowTestProxy::builder(&client_conn)
                .destination(server_name)
                .path("/org/zbus/test/Overflow")
                .build()
                .await
                .unwrap();

            // Subscribe to the signal but do NOT consume the stream.
            let _stream_a = proxy.receive_state_changed().await.unwrap();

            // Exceed the 64-slot default buffer.
            emit_signals(iface_ref.clone(), 70);

            async_io::Timer::after(Duration::from_millis(500)).await;

            // The connection is not frozen: subscribing again works.
            let mut stream_b = proxy.receive_state_changed().await.unwrap();

            emit_one_signal(iface_ref, "FreshState");

            let timer = async_io::Timer::after(Duration::from_secs(2));
            let signal = stream_b.next();
            pin_mut!(timer);
            pin_mut!(signal);

            let received = match futures_util::future::select(timer, signal).await {
                Either::Left((_, _)) => false,
                Either::Right((msg, _)) => msg.is_some(),
            };
            tx.send(received).unwrap();
        });
    });

    let received = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out: the connection should not be frozen");

    assert!(received, "The connection should not be frozen");

    drop(server_conn);
}

/// A full channel drops its oldest messages: after emitting 100 signals into a 64-slot buffer,
/// the receiver gets the most recent ~64.
#[test]
#[timeout(30000)]
fn drops_oldest_messages_when_buffer_full() {
    let (server_conn, iface_ref) = block_on(async { setup_server().await.unwrap() });
    let server_name = server_conn.unique_name().expect("unique name").clone();

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        block_on(async move {
            let client_conn = connection::Builder::session().build().await.unwrap();
            let proxy = OverflowTestProxy::builder(&client_conn)
                .destination(server_name)
                .path("/org/zbus/test/Overflow")
                .build()
                .await
                .unwrap();

            let mut stream = proxy.receive_state_changed().await.unwrap();

            // Emit 100 signals with distinct values.
            emit_signals(iface_ref, 100);

            async_io::Timer::after(Duration::from_millis(500)).await;

            // Collect whatever arrives within a short window per message.
            let mut count = 0u32;
            let mut first_state = String::new();
            let mut last_state = String::new();

            loop {
                let timer = async_io::Timer::after(Duration::from_millis(100));
                let signal = stream.next();
                pin_mut!(timer);
                pin_mut!(signal);

                match futures_util::future::select(timer, signal).await {
                    Either::Left((_, _)) => break,
                    Either::Right((Some(signal), _)) => {
                        let args = signal.args().unwrap();
                        if count == 0 {
                            first_state = args.state.to_string();
                        }
                        last_state = args.state.to_string();
                        count += 1;
                    }
                    Either::Right((None, _)) => break,
                }
            }

            tx.send((count, first_state, last_state)).unwrap();
        });
    });

    let (count, first_state, last_state) = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out draining signals");

    assert!(
        count >= 60,
        "Should receive approximately 64 messages (buffer size), got {count}"
    );
    assert!(
        !first_state.contains("State0"),
        "First received should NOT be State0 — oldest messages should be dropped"
    );
    assert!(
        last_state.contains("State9"),
        "Last received should be near State99 — newest messages should be kept, got {last_state}"
    );

    drop(server_conn);
}
