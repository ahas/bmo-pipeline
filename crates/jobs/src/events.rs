//! Events across the boundary (docs/api.md, 「Events」): the pipeline's own published over agency's route where
//! its routes are served apart, one at a time in the order they were published, and agency's read off its stream
//! by a pipeline standing apart, whose own bus carries none of them.

use std::pin::Pin;
use std::sync::OnceLock;
use std::time::Duration;

use agency_server::events::{MISSED, WireSubscription};
use agency_server::places::Ground;
use bmo_agency_client::{AgencyClient, Event, EventsMissed, PublishedEvent, StreamEventsQuery};
use futures_util::{Stream, StreamExt};
use serde_json::Value;
use sse_stream::{Sse, SseStream};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::time::Instant;

// Filled as the pipeline's routes are served apart, before anything of it publishes.
static OVER: OnceLock<EventsOver> = OnceLock::new();

/// The pipeline's events on their way to an agency reached by its routes with the control token.
pub struct EventsOver {
  queued: UnboundedSender<PublishedEvent>,
}

impl EventsOver {
  /// The sender toward the agency at `base`, asking a drained or unanswered post again after `again`.
  pub fn new(base: &str, token: &str, again: Duration) -> Result<Self, String> {
    let client = AgencyClient::new(base, token)?;
    let (queued, mut events) = unbounded_channel::<PublishedEvent>();

    tokio::spawn(async move {
      while let Some(event) = events.recv().await {
        let posted = crate::sessions::asked_after("event", again, || client.create_events(&event)).await;

        if let Err(why) = posted {
          eprintln!("agency: a job's {} event was not published: {why}", event.kind);
        }
      }
    });

    Ok(Self { queued })
  }

  pub fn publish(&self, kind: &str, data: Value) {
    let event = PublishedEvent {
      kind: kind.to_owned(),
      data,
    };

    // The sending task holds the other end as long as this sender stands.
    let _ = self.queued.send(event);
  }
}

/// Has the pipeline publish its events over the routes of the agency at `base`.
pub fn stand(base: &str, token: &str) {
  let again = Duration::from_secs(agency_server::drain::retry_after());
  let over = EventsOver::new(base, token, again).expect("a bound address reads");

  OVER.get_or_init(|| over);
}

pub fn over() -> Option<&'static EventsOver> {
  OVER.get()
}

/// One thing agency's stream tells its reader.
#[derive(Clone, Debug, PartialEq)]
pub enum Heard {
  Event(Event),
  /// Events after the number the reader resumed from are no longer kept.
  Missed(EventsMissed),
}

type Frames = Pin<Box<dyn Stream<Item = Result<Sse, sse_stream::Error>> + Send>>;

/// Agency's events of the kinds named, read off its stream as they are published, and after a cut or a drain from
/// the last number read on.
pub struct EventsRead {
  agency: AgencyClient,
  asked: StreamEventsQuery,
  again: Duration,
  frames: Option<Frames>,
  // When a stream cut or refused is next asked for: an instant, so a wait let go does not begin it again.
  opens_at: Option<Instant>,
  said: bool,
}

impl EventsRead {
  /// The events after the number `after`, or those published from the stream's opening on where none is given.
  pub fn new(agency: AgencyClient, kinds: &[&str], after: Option<i64>, again: Duration) -> Self {
    Self {
      agency,
      asked: StreamEventsQuery {
        after,
        kinds: Some(kinds.join(",")),
        ..StreamEventsQuery::default()
      },
      again,
      frames: None,
      opens_at: None,
      said: false,
    }
  }

  /// The stream asked for once, so what is published from here on is read; one refused or unanswered is asked for
  /// again by `next`.
  pub async fn open(&mut self) {
    match self.agency.open_events(&self.asked).await {
      Ok(answer) => {
        self.frames = Some(Box::pin(SseStream::from_bytes_stream(answer.bytes_stream())));
        self.said = false;
      }
      Err(why) => {
        if !self.said {
          eprintln!("agency: the event stream is asked for again: {why}");
          self.said = true;
        }

        self.cut();
      }
    }
  }

  /// The next event or notice, waiting for one and asking for the stream again as often as it ends. A wait let go
  /// loses nothing.
  pub async fn next(&mut self) -> Heard {
    loop {
      let Some(frames) = &mut self.frames else {
        if let Some(at) = self.opens_at {
          tokio::time::sleep_until(at).await;
        }

        self.open().await;
        continue;
      };

      match frames.next().await {
        Some(Ok(frame)) if frame.event.as_deref() != Some(agency_server::drain::STOPPING) => {
          if let Some(heard) = self.heard(frame) {
            return heard;
          }
        }
        _ => self.cut(),
      }
    }
  }

  fn cut(&mut self) {
    self.frames = None;
    self.opens_at = Some(Instant::now() + self.again);
  }

  // What a frame tells, none for one that carries no data, as a keep-alive does.
  fn heard(&mut self, frame: Sse) -> Option<Heard> {
    let data = frame.data?;

    if let Some(id) = frame.id.and_then(|id| id.parse().ok()) {
      self.asked.after = Some(id);
    }

    let read = if frame.event.as_deref() == Some(MISSED) {
      serde_json::from_str::<Value>(&data)
        .and_then(|mut notice| serde_json::from_value(notice["data"].take()))
        .map(Heard::Missed)
    } else {
      serde_json::from_str(&data).map(Heard::Event)
    };

    read.map_err(|why| eprintln!("agency: an event of the stream did not read: {why}")).ok()
  }
}

/// What a wait looks again on: the events of the process they are published in, this one's bus or the stream of
/// the agency the pipeline stands apart from.
pub enum Watch {
  Here(WireSubscription),
  Over(Box<EventsRead>),
}

impl Watch {
  /// A watch on the events of these kinds published from now on.
  pub async fn of(ground: &Ground, kinds: &[&str]) -> Self {
    match crate::agency::apart() {
      Some(agency) => {
        let again = Duration::from_secs(agency_server::drain::retry_after());

        Self::over(agency.clone(), kinds, again).await
      }
      None => {
        let kinds = kinds.iter().map(|kind| (*kind).to_owned()).collect();

        Self::Here(ground.events.subscribe_wire(Some(kinds)))
      }
    }
  }

  /// `of` the agency given.
  pub async fn over(agency: AgencyClient, kinds: &[&str], again: Duration) -> Self {
    let mut read = EventsRead::new(agency, kinds, None, again);

    read.open().await;
    Self::Over(Box::new(read))
  }

  /// Waits for one change; false once none can come.
  pub async fn changed(&mut self) -> bool {
    match self {
      Self::Here(events) => events.next().await.is_some(),
      Self::Over(read) => {
        read.next().await;
        true
      }
    }
  }
}
