//! The Scarlett test host as a program: the host tests start it as real queue workers and as the
//! `scarlett:stress` command. Run it with `cargo run --example scarlett-host -- <command>`.

use std::process::ExitCode;

#[allow(dead_code)]
#[path = "../tests/host/app/mod.rs"]
mod app;

fn main() -> ExitCode {
    app::configure(app::lab_from_env(), app::engine_from_env()).run()
}
