// SPDX-FileCopyrightText: Copyright (c) 2017-2025 slowtec GmbH <post@slowtec.de>
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Minimal reproducible example for TCP connection hanging issue

use std::{future, net::SocketAddr, time::Duration};

use tokio::{net::TcpListener, time::timeout};

use tokio_modbus::{
    prelude::*,
    server::tcp::{Server, accept_tcp_connection},
};

#[derive(Clone)]
struct DemoService;

impl tokio_modbus::server::Service for DemoService {
    type Request = Request<'static>;
    type Response = Response;
    type Exception = ExceptionCode;
    type Future = future::Ready<Result<Self::Response, Self::Exception>>;

    fn call(&self, req: Self::Request) -> Self::Future {
        let res = match req {
            Request::ReadInputRegisters(_addr, cnt) => {
                Ok(Response::ReadInputRegisters(vec![42; cnt as usize]))
            }
            _ => Err(ExceptionCode::IllegalFunction),
        };
        future::ready(res)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    let socket_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = TcpListener::bind(socket_addr).await.unwrap();
    let server_addr = listener.local_addr().unwrap();

    println!("Starting server on {}", server_addr);

    let server = Server::new(listener);
    let (abort_tx, abort_rx) = tokio::sync::oneshot::channel::<()>();

    // Start the server with abort signal
    let server_task = tokio::spawn(async move {
        let new_service = |_socket_addr| Ok(Some(DemoService));
        let on_connected = |stream, socket_addr| async move {
            accept_tcp_connection(stream, socket_addr, new_service)
        };
        let on_process_error = |err| {
            eprintln!("Server error: {err}");
        };
        let abort_signal = Box::pin(async move {
            abort_rx.await.ok();
        });
        server
            .serve_until(&on_connected, on_process_error, abort_signal)
            .await
    });

    // Create a client that we'll test after shutdown
    println!("Creating test client...");
    let mut test_client = tokio_modbus::client::tcp::connect(server_addr)
        .await
        .unwrap();

    // Verify client works initially
    println!("Testing client before shutdown...");
    match test_client.read_input_registers(0, 1).await {
        Ok(response) => println!("✅ Initial request successful: {:?}", response),
        Err(e) => println!("❌ Initial request failed: {}", e),
    }

    // Wait a bit then shutdown server
    tokio::time::sleep(Duration::from_millis(100)).await;
    println!("Shutting down server...");
    abort_tx.send(()).unwrap();

    // Wait for server shutdown
    let shutdown_result = timeout(Duration::from_secs(1), server_task).await;
    match shutdown_result {
        Ok(Ok(Ok(terminated))) => {
            println!("✅ Server shut down: {:?}", terminated);
        }
        Ok(Ok(Err(e))) => {
            eprintln!("❌ Server error during shutdown: {}", e);
            return Err(e.into());
        }
        Ok(Err(e)) => {
            eprintln!("❌ Server task panicked: {}", e);
            return Err(e.into());
        }
        Err(_) => {
            eprintln!("❌ Server shutdown timed out!");
            return Err("Server shutdown timeout".into());
        }
    }

    // Test the existing client after shutdown
    println!("\nTesting client after server shutdown...");
    let mut success_count = 0;
    let mut failure_count = 0;

    for i in 1..=4 {
        match timeout(
            Duration::from_millis(200),
            test_client.read_input_registers(0, 1),
        )
        .await
        {
            Ok(Ok(response)) => {
                println!("❌ Request {}: Unexpected success: {:?}", i, response);
                success_count += 1;
            }
            Ok(Err(e)) => {
                println!("✅ Request {}: Failed as expected: {}", i, e);
                failure_count += 1;
            }
            Err(_) => {
                println!("✅ Request {}: Timed out as expected", i);
                failure_count += 1;
            }
        }

        // Small delay between requests
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    println!("\n=== Test Results ===");
    println!("Successful requests after shutdown: {}", success_count);
    println!("Failed requests after shutdown: {}", failure_count);

    if success_count > 0 {
        println!(
            "❌ ISSUE REPRODUCED: {} requests succeeded when they should have failed!",
            success_count
        );
        println!(
            "This indicates TCP connections are not being properly closed during server shutdown."
        );
        return Err("Connection hanging issue reproduced".into());
    } else {
        println!("✅ No hanging connections detected - all requests failed as expected");
    }

    Ok(())
}
