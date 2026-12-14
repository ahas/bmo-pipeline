//! Agency's own server as a test stands it: started on the store and a data root of the test's own, under a
//! home of the test's own so it reaches no herdr of the machine's, its control port and its quota source
//! each on a port the machine picks, once a seat of the test server's connections is free for its pool;
//! and its control port once it listens. The machine's own Claude login stands signed in under that home,
//! where the variables name no directory of their own. It is stopped when the guard goes, and its seat given
//! back.

#![allow(dead_code)]

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use crate::support::binary;
use crate::support::connections::Seat;
use crate::support::grounds::signed_in;

/// A server standing, and the port its control routes listen on.
pub struct Standing {
  child: Child,
  pub port: u16,
  /// What it said on its output before the line its start was waited to.
  pub said: Vec<String>,
  lines: mpsc::Receiver<std::io::Result<String>>,
  // Given back after the drop has ended the child, and its connections with it.
  _seat: Seat,
}

impl Standing {
  // The first line said from here on that opens so, what was said before it kept.
  fn said_line(&mut self, opening: &str) -> String {
    loop {
      let line = self
        .lines
        .recv_timeout(Duration::from_secs(120))
        .unwrap_or_else(|_| panic!("it said {opening:?}, after {:?}", self.said))
        .unwrap();

      if line.starts_with(opening) {
        return line;
      }

      self.said.push(line);
    }
  }

  /// The process the server runs as, for a test that reads what its environment came to.
  pub fn pid(&self) -> u32 {
    self.child.id()
  }

  /// Asked to stop as the service manager asks it, by `SIGTERM`, and waited on until it has ended: how it
  /// ended, or none where it stood past `bound`.
  pub fn stop(&mut self, bound: std::time::Duration) -> Option<std::process::ExitStatus> {
    unsafe {
      libc::kill(self.child.id() as i32, libc::SIGTERM);
    }

    let until = std::time::Instant::now() + bound;

    loop {
      if let Some(ended) = self.child.try_wait().unwrap() {
        return Some(ended);
      }

      if std::time::Instant::now() >= until {
        return None;
      }

      std::thread::sleep(std::time::Duration::from_millis(20));
    }
  }
}

impl Drop for Standing {
  fn drop(&mut self) {
    let _ = self.child.kill();
    let _ = self.child.wait();
  }
}

/// The server started under `home` on the data root `data` and the store `store`, under `token`.
pub fn stand_server(home: &Path, data: &Path, store: &str, token: &str) -> Standing {
  stand_server_with(home, data, store, token, &[])
}

/// The server started as `stand_server` starts it, with these variables beside its own.
pub fn stand_server_with(
  home: &Path,
  data: &Path,
  store: &str,
  token: &str,
  variables: &[(&str, &str)],
) -> Standing {
  stand_server_seated(Seat::take(), home, data, store, token, variables)
}

/// The server started as `stand_server_with` starts it, on seats the test took.
pub fn stand_server_seated(
  seat: Seat,
  home: &Path,
  data: &Path,
  store: &str,
  token: &str,
  variables: &[(&str, &str)],
) -> Standing {
  if !variables.iter().any(|(name, _)| *name == "CLAUDE_CONFIG_DIR") {
    signed_in(&home.join(".claude"));
  }

  let mut command = program("agency-server", home, data, store, token);

  command
    .env("AGENCY_CONTROL_PORT", "0")
    .env("AGENCY_QUOTA_PORT", "0")
    // The roads the run of the suite asks the jobs' sessions and seats to take.
    .envs(
      ["AGENCY_JOB_SESSIONS", "AGENCY_JOB_SLOTS"]
        .into_iter()
        .filter_map(|name| std::env::var(name).ok().map(|road| (name, road))),
    )
    .envs(variables.iter().copied());

  let mut standing = started(command, seat);

  standing.port = address_said(&mut standing, "agency: control routes on http://");
  standing
}

/// The job pipeline started apart from the agency on `agency_port`, on its data root and store, answering its
/// routes on `port`, standing once it has taken the jobs up. It stands on the seats its agency's test took.
pub fn stand_pipeline(
  home: &Path,
  data: &Path,
  store: &str,
  token: &str,
  (port, agency_port): (u16, u16),
  variables: &[(&str, &str)],
) -> Standing {
  let mut command = program("agency-pipeline", home, data, store, token);

  command
    .env("AGENCY_PIPELINE_PORT", port.to_string())
    .env("AGENCY_CONTROL_PORT", agency_port.to_string())
    .envs(variables.iter().copied());

  let mut standing = started(command, Seat::take_of(0));

  standing.said_line("agency-pipeline: the jobs are taken up");
  standing.port = port;
  standing
}

// One of agency's programs on the test's own data root and store.
fn program(name: &str, home: &Path, data: &Path, store: &str, token: &str) -> Command {
  // The test server's environment is built here, not inherited: the worker runs the suite with the
  // deployment's own peer addresses and tokens in its environment, and a test must reach none of them. A
  // test that needs a stand-in names it in `variables`; the marker keeps even that from being called.
  let path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_owned());
  let mut command = Command::new(binary::path(name));

  command
    .env_clear()
    .env("PATH", path)
    .arg("--data-root")
    .arg(data)
    .current_dir(home)
    .env("HOME", home)
    .env("XDG_CONFIG_HOME", home.join(".config"))
    .env("LANG", "C.UTF-8")
    .env("BMO_DEPLOY_DIR", crate::ROOT)
    .env("BMO_ARCHIVE_URL", store)
    .env("AGENCY_CONTROL_TOKEN", token)
    .env("BMO_TEST_GROUND", "1")
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::null());

  command
}

// The program started, what it says on its output read on from here.
fn started(mut command: Command, seat: Seat) -> Standing {
  let mut child = command.spawn().unwrap();
  let output = BufReader::new(child.stdout.take().unwrap());
  let (sender, lines) = mpsc::channel();

  // Read to its end, so the program never writes into a closed pipe.
  std::thread::spawn(move || {
    for line in output.lines() {
      let _ = sender.send(line);
    }
  });

  // Standing before anything of it is waited for, so a program that never says it is ended with the test's
  // failure.
  Standing {
    child,
    port: 0,
    said: Vec::new(),
    lines,
    _seat: seat,
  }
}

// The port the server says its routes are on.
fn address_said(standing: &mut Standing, opening: &str) -> u16 {
  let line = standing.said_line(opening);

  line.rsplit(':').next().unwrap().trim().parse().unwrap()
}
