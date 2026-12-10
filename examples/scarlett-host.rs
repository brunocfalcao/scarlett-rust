//! The Scarlett test host as a program: the host tests start it as real queue workers and as the
//! `scarlett:stress` command. Run it with `cargo run --example scarlett-host -- <command>`.

use std::process::ExitCode;

#[allow(dead_code)]
#[path = "../tests/host/app/mod.rs"]
mod app;

fn main() -> ExitCode {
    // Windows gives the main thread a 1 MiB stack by default, which is tight for debug async
    // command futures. Give the host CLI an 8 MiB stack matching Unix defaults.
    std::thread::Builder::new()
        .name("scarlett-host".to_owned())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| app::configure(app::lab_from_env(), app::engine_from_env()).run())
        .expect("spawn scarlett-host thread")
        .join()
        .expect("join scarlett-host thread")
}
