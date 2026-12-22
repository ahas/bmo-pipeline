use super::carry::Carried;
use super::identity::unnamed_roads;
use super::seats::kept_seat;
use agency_server::now_ms;
use agency_server::order_run::dispatch;
use agency_server::places::Ground;
use agency_server::repositories::Pin;
use agency_server::road;
use agency_server::road::Road;
use agency_server::run_ledger::Spent;
use serde_json::{Value, json};
use store::{one, run};

// One road a job's send went out on, as the job keeps and answers it.
pub(super) fn road_value(taken: &Road, reason: Option<&str>) -> Value {
  json!({
    "provider": taken.provider,
    "model": taken.model,
    "account": taken.account,
    "at": now_ms(),
    "reason": reason,
  })
}

// The line a job's report ends with where its sends went out on more than one road: each road it left, why,
// and the road it ended on.
fn moved_line(roads: &[(Road, Option<String>)]) -> Option<String> {
  if roads.len() < 2 {
    return None;
  }

  let words = &policy::roads::ROADS.job;
  let mut parts = vec![];

  for (at, (taken, _)) in roads.iter().enumerate() {
    match roads.get(at + 1).and_then(|(_, why)| why.as_deref()) {
      Some(why) => parts.push(policy::fill_marks(&words.road, &[("road", &taken.words()), ("why", why)])),
      None => parts.push(taken.words()),
    }
  }

  Some(policy::fill_marks(&words.moved, &[("roads", &parts.join(", then "))]))
}

// A job's report with the account of its roads at its end, where it moved.
pub(super) fn with_roads(report: Option<String>, roads: &[(Road, Option<String>)]) -> Option<String> {
  match (report, moved_line(roads)) {
    (Some(report), Some(moved)) => Some(format!("{report}\n\n{moved}")),
    (None, Some(moved)) => Some(moved),
    (report, None) => report,
  }
}

pub(super) fn summed(spent: Option<Spent>, more: Option<Spent>) -> Option<Spent> {
  match (spent, more) {
    (Some(spent), Some(more)) => Some(Spent {
      input_tokens: agency_server::run_ledger::added(spent.input_tokens, more.input_tokens),
      output_tokens: agency_server::run_ledger::added(spent.output_tokens, more.output_tokens),
      cache_read_tokens: agency_server::run_ledger::added(spent.cache_read_tokens, more.cache_read_tokens),
      cache_write_tokens: agency_server::run_ledger::added(
        spent.cache_write_tokens,
        more.cache_write_tokens,
      ),
      cost_micros: spent.cost_micros + more.cost_micros,
    }),
    (spent, more) => spent.or(more),
  }
}

// The roads a job went out on written onto its row, with the model of the last and what chose it, and the
// job told.
pub(super) async fn kept_roads(
  ground: &Ground,
  id: i64,
  roads: &[(Road, Option<String>)],
  values: &[Value],
  chosen_by: Option<road::ChosenBy>,
) {
  let model = roads.last().map(|(taken, _)| taken.model.clone());

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "roads" = $1, "model" = COALESCE($2, "model"), "chosen_by" = COALESCE($4, "chosen_by")
       WHERE "id" = $3"#,
    vec![
      Value::Array(values.to_vec()).to_string().into(),
      model.into(),
      id.into(),
      chosen_by.map(|chosen| chosen.word().to_owned()).into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: its roads were not written: {why}");
  }
}

/// A road a job's send moved to inside its provider — the next Claude account, the one before it passed over
/// for its own failure (docs/cache-fallback.md, 「The Claude Code provider's accounts」) — added to
/// the job's roads with why the one before was left.
pub async fn add_road(ground: &Ground, id: i64, taken: &Road, reason: &str) {
  let mut values = roads_kept(ground, id).await.map(|(_, values)| values).unwrap_or_default();

  values.push(road_value(taken, Some(reason)));

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "roads" = $1 WHERE "id" = $2"#,
    vec![Value::Array(values).to_string().into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the road its send moved to was not written: {why}");
  }
}

// The roads a job's row keeps, each with why the one before it was left, as the walk and the carrying wrote
// them; none where the row keeps none it can read.
pub(super) async fn roads_kept(
  ground: &Ground,
  id: i64,
) -> Option<(Vec<(Road, Option<String>)>, Vec<Value>)> {
  let row = one(&ground.db, r#"SELECT "roads" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()?;
  let text: String = row.try_get::<Option<String>>("", "roads").ok().flatten()?;
  let values: Vec<Value> = serde_json::from_str(&text).ok()?;
  let roads = values
    .iter()
    .map(|value| {
      let road = serde_json::from_value::<Road>(value.clone()).ok()?;
      let reason = value["reason"].as_str().map(str::to_owned);

      Some((road, reason))
    })
    .collect::<Option<Vec<_>>>()?;

  Some((roads, values))
}

pub(super) fn same_road(a: &agency_server::order::Entry, b: &agency_server::order::Entry) -> bool {
  (&a.provider, &a.model, &a.account) == (&b.provider, &b.model, &b.account)
}

// The list turned so `road` leads it, or, where `past`, so the road after it does and it comes last; a list that
// does not hold the road is left as it is.
pub(super) fn rotate_to(
  roads: &mut [agency_server::order::Entry],
  road: &agency_server::order::Entry,
  past: bool,
) {
  if let Some(at) = roads.iter().position(|listed| same_road(listed, road)) {
    roads.rotate_left(at + usize::from(past));
  }
}

/// The road a job's row keeps: the fallback road of its agent it moved onto, or, where `origin`, the road it set out
/// on, so a screen and a relaunch read the road it stands on.
pub(super) async fn standing_written(
  ground: &Ground,
  job: i64,
  road: &agency_server::order::Entry,
  origin: bool,
) {
  if origin {
    let _ = store::run(
      &ground.db,
      r#"UPDATE "jobs" SET "standing_road" = $1 WHERE "id" = $2"#,
      vec![
        serde_json::to_string(&Standing {
          road: road.clone(),
          origin,
        })
        .ok()
        .into(),
        job.into(),
      ],
    )
    .await;

    return;
  }

  let _ = store::run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_provider" = $1, "item_model" = $2, "standing_road" = $3 WHERE "id" = $4"#,
    vec![
      road.provider.clone().into(),
      road.model.clone().into(),
      serde_json::to_string(&Standing {
        road: road.clone(),
        origin,
      })
      .ok()
      .into(),
      job.into(),
    ],
  )
  .await;
}

/// The first of the job's roads on the model its item names, its login with it: the road a job that stands on none
/// goes out on first. The item's model alone is read off the first agent of the role by name, whose login need not
/// be the job's own, nor one its account may walk (docs/role-agents.md, 「An agent's roads」). None where the item
/// names no model or the job holds no road on it.
pub(super) async fn own_road_on(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
  item: Option<&Pin>,
  fallback: Option<&agency_server::order::Entry>,
) -> Result<Option<agency_server::order::Entry>, String> {
  let Some(item) = item else { return Ok(None) };
  let mut roads = roads_of_job(ground, job, role).await?;

  // A job standing on a fallback of its agent goes back to the road after it, the fallback itself the last it may
  // come back to.
  if let Some(fallback) = fallback
    && job.agent(ground).await.is_some()
  {
    rotate_to(&mut roads, fallback, true);
  }

  Ok(
    roads
      .into_iter()
      .find(|road| road.provider == item.provider && road.model == item.model),
  )
}

// The roads a job goes out on: its agent's, or, where its stage names none, those of the seats it may be let in on.
pub(super) async fn roads_of_job(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
) -> Result<Vec<agency_server::order::Entry>, String> {
  match job.agent(ground).await {
    Some(name) => Ok(
      agency_server::role_agents::named(&ground.db, &name)
        .await
        .map_err(|why| why.detail)?
        .map(|agent| agent.walk())
        .unwrap_or_default(),
    ),
    None => unnamed_roads(ground, job, role).await,
  }
}

/// The road an agent runs on moves with a job that went out on another road of its list than the one the cursor stands
/// on, once the cursor's road is spent: the road the job just left for a clear reason, a road that answers it is
/// closed for one, or a block for one that stands on it (docs/role-agents.md, 「An agent's roads」). A cursor whose road
/// still answers stays, so a job that left a road for a question nobody answers moves nothing.
pub(super) async fn cursor_follows(
  ground: &Ground,
  job: &Carried<'_>,
  going: &agency_server::order::Entry,
  left: Option<&agency_server::order::Entry>,
) {
  let name = match (job.agent(ground).await, job.branch) {
    (Some(name), _) => name,
    (None, Some(_)) => return,
    (None, None) => match kept_seat(ground, job.id).await {
      Ok(Some(seat)) => match seat.seat {
        Some(name) => name,
        None => return,
      },
      _ => return,
    },
  };
  let Ok(Some(agent)) = agency_server::role_agents::named(&ground.db, &name).await else {
    return;
  };
  let Some(cursor) = agent.road() else { return };

  if same_road(&cursor, going) || !agent.roads().iter().any(|listed| same_road(listed, going)) {
    return;
  }

  let spent = match left {
    Some(left) if same_road(left, &cursor) => true,
    _ => {
      let carrying = agency_server::supply::seat_logins(ground, &agent).await;
      let closed = match road::for_job_on(ground, Some(&agent.role), &cursor, &[], carrying).await {
        Ok(resolution) => resolution.going().is_none() && resolution.clear(),
        Err(_) => false,
      };

      closed || dispatch::clear_block(ground, &cursor).await.is_some()
    }
  };

  if !spent {
    return;
  }

  if let Ok(true) =
    agency_server::role_agents::road_moved(&ground.db, &name, agent.road_in_use.as_ref(), going).await
  {
    println!(
      "job {}: the road the agent {name} runs on moves from {}/{} to {}/{} with it",
      job.id, cursor.provider, cursor.model, going.provider, going.model
    );
  }
}

/// The job's row moved off the fallback road it stood on, so a relaunch asks its agent's list from the top again;
/// the model it was asked on is written back where it is known.
pub(super) async fn fallback_left(ground: &Ground, job: i64, asked_on: Option<&Pin>) {
  let _ = store::run(
    &ground.db,
    r#"UPDATE "jobs" SET "standing_road" = NULL,
         "item_provider" = COALESCE($1, "item_provider"), "item_model" = COALESCE($2, "item_model")
       WHERE "id" = $3"#,
    vec![
      asked_on.map(|pin| pin.provider.clone()).into(),
      asked_on.map(|pin| pin.model.clone()).into(),
      job.into(),
    ],
  )
  .await;
}

/// The road of its agent the job moved onto in an earlier send, its account with it, as its row keeps it; none
/// where the job stands on the road it was asked on (docs/role-agents.md, 「An agent's roads」).
pub(super) async fn standing_road(
  ground: &Ground,
  job: i64,
) -> Option<(agency_server::order::Entry, bool)> {
  let row = one(&ground.db, r#"SELECT "standing_road" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
    .await
    .ok()
    .flatten()?;
  let text = row.try_get::<Option<String>>("", "standing_road").ok().flatten()?;

  serde_json::from_str::<Standing>(&text)
    .ok()
    .map(|standing| (standing.road, standing.origin))
}

/// What a job's `standing_road` holds: a road of its agent, marked where it is the road the job set out on; a row
/// written without the mark names a fallback the job moved onto.
#[derive(serde::Serialize, serde::Deserialize)]
struct Standing {
  #[serde(flatten)]
  road: agency_server::order::Entry,
  #[serde(default, skip_serializing_if = "std::ops::Not::not")]
  origin: bool,
}
