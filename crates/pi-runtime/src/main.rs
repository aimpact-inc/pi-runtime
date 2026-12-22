// SPDX-License-Identifier: Apache-2.0
use std::process::ExitCode;

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(_) => return ExitCode::FAILURE,
    };
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let status = runtime.block_on(pi_runtime::run(&args));
    // A blocked stdin reader belongs to the controller. Stop must not wait for EOF.
    runtime.shutdown_background();
    ExitCode::from(status as u8)
}
