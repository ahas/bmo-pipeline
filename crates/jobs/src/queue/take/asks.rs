use super::answers::{running_jobs, waiting_said};
use super::ask::{Ask, by_question, let_go, open, put, retold};
use super::held_text::choices;
use super::matching::stage_wait_set;
use super::outcome;
use crate::queue::stage_waits::StageWait;
use crate::watches::queue_idle::Open;
use agency_server::control::Front;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::orderer::{JobService, Orderer};
use agency_server::role_agents::RoleAgent;
use policy::fill_marks;
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use store::one;

/// The ask put in `agent`'s name over `item`: the job service's question the supervisor answers alone, and the
/// notice of it owed to the item's orderer. A question whose notice reached nobody is closed `unsent` and its ask
/// taken back, so no item stands asked about that nobody was told of.
///
/// The question alone goes out under `asker`, the supervisors' caller: the service takes a question the supervisor
/// answers from no other (its docs/api.md, 「The addressee」). What the ask is worded from — the item, its orderer,
/// its work order and notes — and the close of a question that was never told go under `service`, the deployment's
/// own caller, which the service answers alike on those.
#[allow(clippy::too_many_arguments)]
pub(super) async fn asked(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  asker: &JobService,
  agent: &RoleAgent,
  item: &Open,
  now: i64,
) -> Result<Option<Ask>, String> {
  let orderer = service.orderer_of(&item.as_item()).await?;
  let ground = Some(front.ground().as_ref());
  let said =
    order(db, ground, agent, item, orderer.ordered_by.as_deref().unwrap_or_default(), None).await?;
  let question = put_to_supervisor(asker, agent, item.id, &said).await?;
  let Some(ask) = put(db, item.id, &agent.name, &item.queue, question, now)
    .await
    .map_err(|why| why.detail)?
  else {
    service.close_unsent(question).await;
    println!(
      "queue: the seat {} leaves item #{} to the ask another look put first; its question {question} is closed unsent",
      agent.name, item.id
    );

    let standing = open(db).await.map_err(|why| why.detail)?;

    return Ok(standing.into_iter().find(|ask| ask.item == item.id));
  };

  if let Err(why) = tell(db, vars, service, &ask, Some(agent), Some(item)).await {
    service.close_unsent(question).await;
    let_go(db, ask.id, Some("the notice reached nobody"), now)
      .await
      .map_err(|why| why.detail)?;

    return Err(why);
  }

  println!("queue: the seat {} asks for item #{} (question {question})", agent.name, item.id);

  Ok(Some(ask))
}

// The question an ask puts to the supervisor alone, told by the seat that asks.
async fn put_to_supervisor(
  asker: &JobService,
  agent: &RoleAgent,
  item: i64,
  said: &str,
) -> Result<i64, String> {
  asker
    .ask(&json!({
      "askerName": agent.name,
      "itemId": item,
      "addressee": "supervisor",
      "supervisorOnly": true,
      "toldByAsker": true,
      "text": said,
      "choices": choices(),
    }))
    .await
}

// The notice an open ask stands told with in the orderer's room.
fn ask_notice(ask: &Ask, orderer: &Orderer, said: String, summary: String) -> Notice {
  let body = agency_server::outbox::tagged(json!({
    "room": orderer.room,
    "said": { "order": agency_server::outbox::one_line(said) },
    "agentName": orderer.ordered_by,
    "sort": "job",
    "kind": ask.notice_kind(orderer.room),
    "summary": summary,
    "run": Value::Null,
  }));

  Notice::instruction(body, Keep::Kept).keyed(ask.owed()).marked(ask.question.to_string())
}

/// The notice of an ask: one while it stands open, replaced and never added to.
pub(super) async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  agent: Option<&RoleAgent>,
  item: Option<&Open>,
) -> Result<(), String> {
  let (Some(agent), Some(item)) = (agent, item) else { return Ok(()) };
  let orderer = service.orderer_of(&item.as_item()).await?;
  let said = fill_marks(
    &QUEUE_IDLE.ask_order,
    &[
      ("agent", &agent.name),
      ("role", &agent.role),
      ("model", agent.model.as_deref().unwrap_or_default()),
      ("item", &item.id.to_string()),
      ("asked", &format!("#{}", ask.question)),
    ],
  );
  let notice = ask_notice(ask, &orderer, said, format!("The seat {} asks for Job#{}", agent.name, item.id));

  outbox::owe(db, vars, notice).await?;
  retold(db, ask.id, agency_server::now_ms()).await.map_err(|why| why.detail)?;

  Ok(())
}

/// The stage wait `agent` is asked to take: the job service's question the supervisor answers alone, and the
/// notice of it owed to the item's orderer (docs/job-review.md, 「Stages」). A question whose notice reached
/// nobody is closed `unsent` and its ask taken back, so no stage stands asked about that nobody was told of.
pub(super) async fn asked_stage(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  asker: &JobService,
  agent: &RoleAgent,
  wait: &StageWait,
  now: i64,
) -> Result<Option<Ask>, String> {
  let item = wait.item.to_string();
  let goes = match &wait.busy {
    Some(busy) => fill_marks(&QUEUE_IDLE.ask_stage_busy, &[("busy", busy)]),
    None => QUEUE_IDLE.ask_stage_held.clone(),
  };
  let said = fill_marks(
    &QUEUE_IDLE.ask_stage_question,
    &[
      ("agent", &agent.name),
      ("role", &agent.role),
      ("provider", agent.provider.as_deref().unwrap_or_default()),
      ("model", agent.model.as_deref().unwrap_or_default()),
      ("place", &wait.place),
      ("item", &item),
      ("key", &wait.key),
      ("asked", "being put now"),
      ("goes", &goes),
    ],
  );
  let question = put_to_supervisor(asker, agent, wait.item, &said).await?;
  let Some(ask) = put(db, wait.item, &agent.name, &wait.place, question, now)
    .await
    .map_err(|why| why.detail)?
  else {
    service.close_unsent(question).await;
    println!(
      "queue: the seat {} leaves the {} stage of Job#{} to the ask another look put first; its question {question} \
       is closed unsent",
      agent.name, wait.key, wait.item
    );

    return Ok(None);
  };

  if let Err(why) = tell_stage(db, vars, service, &ask, Some(agent), wait).await {
    service.close_unsent(question).await;
    let_go(db, ask.id, Some("the notice reached nobody"), now)
      .await
      .map_err(|why| why.detail)?;

    return Err(why);
  }

  stage_wait_set(db, wait.job, &wait.key, |current| current.question = Some(question)).await?;
  println!(
    "queue: the seat {} asks for the {} stage of Job#{} (question {question})",
    agent.name, wait.key, wait.item
  );

  Ok(Some(ask))
}

/// The notice of a stage ask: one while it stands open, replaced and never added to.
pub(super) async fn tell_stage(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  agent: Option<&RoleAgent>,
  wait: &StageWait,
) -> Result<(), String> {
  let Some(agent) = agent else { return Ok(()) };
  let item = service.item(wait.item).await?.unwrap_or_else(|| json!({ "id": wait.item }));
  let orderer = service.orderer_of(&item).await?;
  let said = fill_marks(
    &QUEUE_IDLE.ask_stage_order,
    &[
      ("agent", &agent.name),
      ("role", &agent.role),
      ("model", agent.model.as_deref().unwrap_or_default()),
      ("key", &wait.key),
      ("item", &wait.item.to_string()),
      ("asked", &format!("#{}", ask.question)),
    ],
  );
  let notice = ask_notice(
    ask,
    &orderer,
    said,
    format!("The seat {} asks for the {} stage of Job#{}", agent.name, wait.key, wait.item),
  );

  outbox::owe(db, vars, notice).await?;
  retold(db, ask.id, agency_server::now_ms()).await.map_err(|why| why.detail)?;

  Ok(())
}

/// The question an ask is put with to the supervisor: what the seat is, what the item is, what else of its
/// repository runs, what its engine serves at once, what the item already waits for, and the answer the seat was
/// last given if that still stands for its run (docs/agent-control.md, 「What an ask carries」).
async fn order(
  db: &DatabaseConnection,
  ground: Option<&agency_server::places::Ground>,
  agent: &RoleAgent,
  item: &Open,
  ordered_by: &str,
  question: Option<i64>,
) -> Result<String, String> {
  let repository = item.assignee.clone().unwrap_or_else(|| "none named".to_owned());
  let limit = match agency_server::watches::availability::road_limit(db, agent).await {
    Ok(Some((model, most, runs))) => format!("{model}: {runs} of {most} runs at once"),
    _ => "no limit of its own".to_owned(),
  };

  Ok(fill_marks(
    &QUEUE_IDLE.ask_question,
    &[
      ("agent", &agent.name),
      ("role", &agent.role),
      ("provider", agent.provider.as_deref().unwrap_or_default()),
      ("model", agent.model.as_deref().unwrap_or_default()),
      ("place", agent.place.as_deref().unwrap_or_default()),
      ("queue", &item.queue),
      ("item", &item.id.to_string()),
      ("title", &item.title),
      ("priority", &item.priority.to_string()),
      ("position", &item.position.to_string()),
      ("orderer", ordered_by),
      ("repository", &repository),
      ("running", &running_jobs(db, &repository, item.id).await?),
      ("limit", &limit),
      ("road", &seat_road(ground, agent).await),
      ("waiting", &waiting_said(item)),
      (
        "asked",
        &question.map_or_else(|| "being put now".to_owned(), |asked| format!("#{asked}")),
      ),
      (
        "answered",
        &carried_answer(db, &agent.name).await?.map_or(String::new(), |said| format!("\n{said}")),
      ),
    ],
  ))
}

/// The road the seat's run would go out on now, as its ask says it: the first of the seat's own roads, walked from the
/// one its agent runs on now, that answers, with its login, or the refusal of the first where none does (docs/agent-control.md, 「What an ask
/// carries」). Nothing where the ground is not at hand, as for an ask told again from an event.
async fn seat_road(ground: Option<&agency_server::places::Ground>, agent: &RoleAgent) -> String {
  let Some(ground) = ground else { return String::new() };
  let mut refused: Option<String> = None;

  let carrying = agency_server::supply::seat_logins(ground, agent).await;

  for entry in agent.walk() {
    match agency_server::road::for_job_on(ground, Some(&agent.role), &entry, &[], carrying).await {
      Ok(resolution) => {
        if let Some((road, _)) = resolution.going() {
          return fill_marks(&QUEUE_IDLE.ask_road_open, &[("road", &road.words())]);
        }

        refused.get_or_insert_with(|| resolution.sentence());
      }
      Err(why) => {
        refused.get_or_insert(why);
      }
    }
  }

  refused.map_or_else(String::new, |why| {
    let why = why.lines().map(str::trim).filter(|line| !line.is_empty()).collect::<Vec<_>>().join(" ");

    fill_marks(&QUEUE_IDLE.ask_road_closed, &[("why", &why)])
  })
}

/// The answer the orderer already gave this seat, which stands for its run of asks: the `wait` its last ask got,
/// where no job of the seat has gone out since that answer was given (docs/agent-control.md, 「A seat's run of asks
/// stands under the answer already given it」). None where the seat's last ask was taken back unanswered or was
/// answered `start`, where a job of the seat has gone out since, or where no ask of its own was answered yet.
async fn carried_answer(db: &DatabaseConnection, seat: &str) -> Result<Option<String>, String> {
  let Some(last) = one(
    db,
    r#"SELECT "item_id", "why", "answered_at", "outcome" FROM "queue_asks"
        WHERE "agent" = $1 AND "outcome" IS NOT NULL
        ORDER BY "id" DESC LIMIT 1"#,
    vec![seat.into()],
  )
  .await
  .map_err(|why| why.detail)?
  else {
    return Ok(None);
  };
  let got: String = last.try_get("", "outcome").unwrap_or_default();
  let answered: Option<i64> = last.try_get("", "answered_at").ok().flatten();

  if got != outcome::WAITING || answered.is_none() {
    return Ok(None);
  }

  // An answer the run has carried past its span stands no longer: the seat's next ask is a fresh question.
  if agency_server::now_ms() - answered.unwrap_or_default()
    > QUEUE_IDLE.run_answer_seconds.saturating_mul(1000)
  {
    return Ok(None);
  }

  // A job of the seat that went out after the answer — taken by hand or on a `start` — ends the run.
  if crate::job_rows::went_out_for(db, seat, answered.unwrap_or_default())
    .await
    .map_err(|why| why.detail)?
  {
    return Ok(None);
  }

  Ok(Some(fill_marks(
    &QUEUE_IDLE.ask_run_answer,
    &[
      ("item", &last.try_get::<i64>("", "item_id").unwrap_or_default().to_string()),
      ("why", &last.try_get::<String>("", "why").unwrap_or_default()),
    ],
  )))
}

/// Whether an ask's question has ended with no answer to come: the service holds it no longer, or it stands
/// withdrawn or unsent. A question in any other state still stands.
pub(super) async fn question_ended(service: &JobService, question: i64) -> Result<bool, String> {
  Ok(
    service
      .question(question)
      .await?
      .is_none_or(|held| matches!(held["state"].as_str(), Some("withdrawn" | "unsent"))),
  )
}

/// The ask the supervisor has let stand is put to the same supervisor again, in the one notice the room already
/// holds: the question's due time is the job service's clock, and the notice is replaced on the take's own span,
/// so a supervisor inside one long send is told once and not every minute. True where the question was an ask, so
/// the caller owes no notice of its own (docs/agent-control.md, 「A free seat asks for the top item of its
/// place」).
pub async fn retold_now(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  question: i64,
) -> Result<bool, String> {
  let Some(ask) = by_question(db, question).await.map_err(|why| why.detail)? else {
    return Ok(false);
  };

  if ask.state != "open" {
    return Ok(true);
  }

  if agency_server::now_ms() - ask.told_at < QUEUE_IDLE.ask_again_seconds.saturating_mul(1000) {
    return Ok(true);
  }

  // The take's own look ends an ask whose question has ended; here it is only not told again.
  if question_ended(service, question).await? {
    return Ok(true);
  }

  let seat = agency_server::role_agents::named(db, &ask.agent).await.map_err(|why| why.detail)?;
  let item = service
    .item(ask.item)
    .await?
    .as_ref()
    .and_then(|item| crate::watches::queue_idle::open_of(item, false));

  tell(db, vars, service, &ask, seat.as_ref(), item.as_ref()).await?;

  Ok(true)
}
