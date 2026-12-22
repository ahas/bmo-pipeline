//! Gates a test hands agency in place of the published one: none, which translates nothing; one publishing the
//! order it is given; and a translator that reads each original out of a table the test sets, writes down every
//! call it is asked.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use agency_server::peers::gate::{Gate, NoGate};
use agency_server::peers::{Asking, PeerFault};
use bmo_gate_client::Reading;

/// No gate deployed.
pub fn none() -> Arc<dyn Gate> {
  Arc::new(NoGate)
}

/// A translator reading originals out of a table, with the calls it was asked.
#[derive(Default)]
pub struct Translator {
  pub readings: BTreeMap<String, String>,
  /// Each call's language and originals, in the order asked.
  pub asked: Mutex<Vec<(String, Vec<String>)>>,
  /// Each reference reading's supervisor, in the order asked.
  pub references: Mutex<Vec<String>>,
}

impl Translator {
  /// A translator answering whole from the pairs given, each an original and its reading.
  pub fn reading(pairs: &[(&str, &str)]) -> Self {
    Self {
      readings: pairs
        .iter()
        .map(|(original, reading)| ((*original).to_owned(), (*reading).to_owned()))
        .collect(),
      ..Self::default()
    }
  }

  /// The calls asked so far.
  pub fn calls(&self) -> Vec<(String, Vec<String>)> {
    self.asked.lock().unwrap().clone()
  }

  /// The supervisors its reference readings were asked for, in the order asked.
  pub fn read_for(&self) -> Vec<String> {
    self.references.lock().unwrap().clone()
  }
}

impl Gate for Translator {
  fn reference<'a>(
    &'a self,
    supervisor: &'a str,
    _lines: Vec<String>,
  ) -> Asking<'a, Vec<bmo_gate_client::Entry>> {
    self.references.lock().unwrap().push(supervisor.to_owned());

    Box::pin(async { Ok(Vec::new()) })
  }

  fn translate<'a>(&'a self, language: &'a str, originals: Vec<String>) -> Asking<'a, Vec<Reading>> {
    self.asked.lock().unwrap().push((language.to_owned(), originals.clone()));

    let readings: Vec<Reading> = originals
      .iter()
      .map(|original| Reading {
        text: self.readings.get(original).cloned().unwrap_or_else(|| original.clone()),
        whole: true,
      })
      .collect();
    Box::pin(async move { Ok::<_, PeerFault>(readings) })
  }
}
