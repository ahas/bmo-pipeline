//! What the pipeline reads or asks of agency's process: the cancel of a run, a turn's mark, words offered to a
//! working turn, the supply a job's turn was chosen and what each run's turn waits on. In agency's own process
//! each is read there; a pipeline standing apart reaches the agency it stands beside over its routes
//! (docs/api.md, 「executions」, 「turn marks and asides」, 「supply choices」 and 「turn waits」).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use agency_server::control::{Call, Refused};
use agency_server::door::aside;
use agency_server::door::turn::AsideOutcome;
use agency_server::places::Ground;
use agency_server::queue::stops::Stops;
use agency_server::supply::Chosen;
use agency_server::turn_marks::{self, Mark};
use agency_server::turn_waits::{HOLDING_COMMAND, HOLDING_WORK};
use axum::http::StatusCode;
use bmo_agency_client::{
  AgencyClient, AsideAsk, AsideSaid, ClientFailure, ExecutionChange, SupplyChoice, TurnWait,
};

// Filled by the pipeline's own program alone.
static APART: OnceLock<AgencyClient> = OnceLock::new();

/// Stands this process apart from the agency whose routes are at `base`.
pub fn stand(base: &str, token: &str) -> Result<(), String> {
  let client = AgencyClient::new(base, token)?;

  APART.get_or_init(|| client);
  Ok(())
}

/// The agency this process stands apart from; none where the pipeline runs inside agency's.
pub fn apart() -> Option<&'static AgencyClient> {
  APART.get()
}

/// What cancels the runs of the jobs' turns.
pub enum RunStops {
  Here(Stops),
  Over(AgencyClient),
}

impl RunStops {
  pub fn of_call(call: &Call) -> Self {
    apart().map_or_else(|| Self::Here(call.stops()), |agency| Self::Over(agency.clone()))
  }

  pub fn of_ground(ground: &Ground) -> Self {
    apart().map_or_else(|| Self::Here(Stops::of(ground, None)), |agency| Self::Over(agency.clone()))
  }

  /// The run and every execution it owns cancelled.
  pub async fn cancel(&self, run: &str) -> Result<(), Refused> {
    match self {
      Self::Here(stops) => {
        stops.cancel(run).await?;
      }
      Self::Over(agency) => {
        let cancel = ExecutionChange {
          cancelled: Some(true),
        };

        crate::sessions::asked("run stop", || agency.change_execution(run, &cancel))
          .await
          .map_err(unanswered)?;
      }
    }

    Ok(())
  }
}

/// The room turn the program a call of `agent` came from carries now.
pub async fn mark_of_caller(agent: &str, place: Option<&str>) -> Result<Option<Mark>, Refused> {
  match apart() {
    Some(agency) => mark_over(agency, agent, place).await,
    None => Ok(turn_marks::of_caller(agent, place)),
  }
}

/// `mark_of_caller` of the agency given.
pub async fn mark_over(
  agency: &AgencyClient,
  agent: &str,
  place: Option<&str>,
) -> Result<Option<Mark>, Refused> {
  // No turn is an unnamed agent's, and the route refuses the question rather than answering it.
  if agent.is_empty() {
    return Ok(None);
  }

  match crate::sessions::asked("turn mark", || agency.get_turn_mark(agent, place)).await {
    Ok(mark) => Ok(Some(Mark {
      chat_id: mark.chat_id,
      privileged: mark.privileged,
      answers: mark.answers,
    })),
    Err(ClientFailure::Answered {
      answer: Some(answer),
      ..
    }) if answer.code == "no-turn" => Ok(None),
    Err(failure) => Err(unanswered(failure)),
  }
}

/// Words offered to the run's working turn, answered once a look of the turn says what became of them; none
/// where no door of the run listens for words.
pub async fn offer_aside(run: &str, words: &str) -> Option<AsideOutcome> {
  match apart() {
    Some(agency) => offer_over(agency, run, words).await,
    None => {
      let offer = aside::offer(run, words)?;

      Some(offer.answer.await.unwrap_or(AsideOutcome::Refused))
    }
  }
}

/// `offer_aside` to the agency given, asked once: words asked again after a cut could reach the program twice.
pub async fn offer_over(agency: &AgencyClient, run: &str, words: &str) -> Option<AsideOutcome> {
  let ask = AsideAsk {
    run: run.to_owned(),
    words: words.to_owned(),
  };

  match agency.create_asides(&ask).await {
    Ok(taken) => Some(match taken.said {
      AsideSaid::Delivered => AsideOutcome::Delivered,
      AsideSaid::Waiting => AsideOutcome::Waiting,
      AsideSaid::Refused => AsideOutcome::Refused,
    }),
    Err(ClientFailure::Answered {
      answer: Some(answer),
      ..
    }) if answer.code == "not-listening" => None,
    Err(failure) => {
      eprintln!("agency: words for the run {run} were not offered: {failure}");

      None
    }
  }
}

/// The supply a job's turn was chosen, told under each name its launch reads it by to the agency this process
/// stands apart from; in agency's own process the launch reads what the choice kept there.
pub async fn tell_supply(names: &[&str], chosen: &Chosen) -> Result<(), String> {
  match apart() {
    Some(agency) => supply_over(agency, names, chosen).await,
    None => Ok(()),
  }
}

/// `tell_supply` to the agency given.
pub async fn supply_over(agency: &AgencyClient, names: &[&str], chosen: &Chosen) -> Result<(), String> {
  let choice = SupplyChoice::from(chosen);

  for name in names {
    crate::sessions::asked("supply choice", || agency.put_supply_choice(name, &choice))
      .await
      .map_err(|why| format!("the job's supply was not told to agency: {why}"))?;
  }

  Ok(())
}

/// What each run's turn waited on at one reading.
#[derive(Clone, Debug, Default)]
pub struct TurnWaits(BTreeMap<String, TurnWait>);

impl TurnWaits {
  fn of(items: Vec<TurnWait>) -> Self {
    Self(items.into_iter().map(|wait| (wait.run.clone(), wait)).collect())
  }

  /// The waits this process's own watches read now.
  pub fn here() -> Self {
    Self::of(agency_server::turn_waits::snapshot())
  }

  pub fn run(&self, run: &str) -> Option<&TurnWait> {
    self.0.get(run)
  }

  /// Which part of the reading holds the run, by its code; none where no part names it.
  pub fn holding(&self, run: &str) -> Option<&'static str> {
    let wait = self.run(run)?;

    if wait.parked {
      Some(HOLDING_WORK)
    } else if wait.in_command {
      Some(HOLDING_COMMAND)
    } else {
      None
    }
  }

  /// The runs waiting on their own background work alone.
  pub fn parked(&self) -> BTreeSet<String> {
    self.named(|wait| wait.parked)
  }

  /// The runs whose turn waits on shell commands alone.
  pub fn in_command(&self) -> BTreeSet<String> {
    self.named(|wait| wait.in_command)
  }

  fn named(&self, holds: impl Fn(&TurnWait) -> bool) -> BTreeSet<String> {
    self.0.values().filter(|wait| holds(wait)).map(|wait| wait.run.clone()).collect()
  }
}

/// The turn waits as they stand now.
pub async fn turn_waits() -> Result<TurnWaits, String> {
  match apart() {
    Some(agency) => waits_over(agency).await,
    None => Ok(TurnWaits::here()),
  }
}

/// `turn_waits` of the agency given.
pub async fn waits_over(agency: &AgencyClient) -> Result<TurnWaits, String> {
  agency
    .list_turn_waits()
    .await
    .map(|list| TurnWaits::of(list.items))
    .map_err(|why| format!("the turn waits were not read: {why}"))
}

/// `turn_waits` for a reading that only tells what is waited on: one that failed is said and tells no wait.
pub async fn waits_told() -> TurnWaits {
  turn_waits().await.unwrap_or_else(|why| {
    eprintln!("agency: {why}");

    TurnWaits::default()
  })
}

// A call agency refused or did not answer, as the pipeline's own route answers it.
fn unanswered(failure: ClientFailure) -> Refused {
  Refused::new(StatusCode::BAD_GATEWAY, failure.to_string()).with_code("upstream-failed")
}
