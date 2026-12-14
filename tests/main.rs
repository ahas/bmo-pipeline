//! The program's checks: it stands only where it is told the port its routes are answered on.

use std::process::Command;

#[test]
fn the_program_refuses_to_start_without_the_port_of_its_routes() {
  let out = Command::new(env!("CARGO_BIN_EXE_bmo-pipeline"))
    .env_clear()
    .output()
    .expect("the program runs");

  assert!(!out.status.success());
  assert!(String::from_utf8_lossy(&out.stderr).contains("--port"));
}
