use super::launch::holder_works_on;
use super::row::{body, limit, missing, number, page, publish, text};
use agency_server::control::{Call, Refused, Route, answer, bad};
use agency_server::places::Ground;
use agency_server::queue::holds::{is_free, release_ended};
use axum::http::{Method, StatusCode};
use axum::response::Response;
use sea_orm::QueryResult;
use serde_json::{Value, json};
use server_base::now_ms;
use store::{all, one, run};

/// One assignment as its routes answer it.
fn assignment_value(row: &QueryResult) -> Result<Value, sea_orm::DbErr> {
  Ok(json!({
    "id": row.try_get::<i64>("", "id")?,
    "itemId": row.try_get::<i64>("", "item_id")?,
    "holderName": row.try_get::<String>("", "holder_name")?,
    "workerName": row.try_get::<String>("", "worker_name")?,
    "roleName": row.try_get::<String>("", "role")?,
    "state": row.try_get::<String>("", "state")?,
    "createdAt": row.try_get::<i64>("", "created_at")?,
    "changedAt": row.try_get::<i64>("", "changed_at")?,
  }))
}

const ASSIGNMENT_COLUMNS: &str =
  r#""id", "item_id", "holder_name", "worker_name", "role", "state", "created_at", "changed_at""#;

pub(super) async fn assignment(db: &sea_orm::DatabaseConnection, id: i64) -> Result<Value, Refused> {
  let sql = format!(r#"SELECT {ASSIGNMENT_COLUMNS} FROM "assignments" WHERE "id" = $1"#);
  let row = one(db, &sql, vec![id.into()]).await?;

  match row {
    Some(row) => {
      let mut value = assignment_value(&row)?;

      name_repositories(db, std::slice::from_mut(&mut value)).await?;
      Ok(value)
    }
    None => Err(missing(format!("assignment {id}"))),
  }
}

/// Each assignment's or job's `repositoryName` beside its `workerName`: the repository its checkout is of, or
/// null for a checkout no repository holds any longer (docs/api.md, 「assignments and jobs」).
pub(super) async fn name_repositories(
  db: &sea_orm::DatabaseConnection,
  members: &mut [Value],
) -> Result<(), Refused> {
  let repositories = agency_server::queue::workers::repositories_by_checkout(db).await?;

  for member in members {
    let repository = member["workerName"].as_str().and_then(|checkout| repositories.get(checkout)).cloned();

    member["repositoryName"] = json!(repository);
  }

  Ok(())
}

/// The checkouts of the repository a list is narrowed to, as the list's query parameter, or none where it is
/// narrowed to none; a name the repository stood under before a rename narrows to it as well.
pub(super) async fn checkouts_named(
  db: &sea_orm::DatabaseConnection,
  repository: Option<&str>,
) -> Result<Option<String>, Refused> {
  let Some(repository) = repository else { return Ok(None) };
  let standing = agency_server::queue::workers::workers(db).await?;
  let repository = agency_server::queue::workers::standing_name(&standing, repository);
  let checkouts: Vec<String> = standing
    .into_iter()
    .filter(|checkout| checkout.repository() == repository)
    .map(|checkout| checkout.name)
    .collect();

  Ok(Some(serde_json::to_string(&checkouts).unwrap_or_else(|_| "[]".to_owned())))
}

/// The checkout a list is narrowed to, as the list's query parameter, by the name it stands under now where it
/// was given one it stood under before a rename; empty where it is narrowed to none.
pub(super) async fn standing_checkout(
  db: &sea_orm::DatabaseConnection,
  checkout: String,
) -> Result<String, Refused> {
  if checkout.is_empty() {
    return Ok(checkout);
  }

  let standing = agency_server::queue::workers::workers(db).await?;

  Ok(agency_server::queue::workers::standing_name(&standing, &checkout))
}

/// Releases an assignment still held or running, so the worker it held is free (docs/api.md, 「assignments
/// and jobs」).
pub(super) async fn release(db: &sea_orm::DatabaseConnection, assignment_id: i64) -> Result<(), Refused> {
  run(
    db,
    r#"UPDATE "assignments" SET "state" = 'released', "changed_at" = $1 WHERE "id" = $2 AND "state" IN ('held', 'running')"#,
    vec![now_ms().into(), assignment_id.into()],
  )
  .await?;

  Ok(())
}

/// The newest hold an ask already stands in: a `held` assignment for the same item and holder, as its
/// routes answer it (docs/api.md, 「assignments and jobs」).
async fn standing_hold(
  db: &sea_orm::DatabaseConnection,
  item_id: i64,
  holder: &str,
) -> Result<Option<Value>, Refused> {
  let row = one(
    db,
    r#"SELECT "id" FROM "assignments"
       WHERE "item_id" = $1 AND "holder_name" = $2 AND "state" = 'held'
       ORDER BY "id" DESC LIMIT 1"#,
    vec![item_id.into(), holder.into()],
  )
  .await?;

  match row {
    Some(row) => {
      let id: i64 = row.try_get("", "id")?;
      Ok(Some(assignment(db, id).await?))
    }
    None => Ok(None),
  }
}

// The most repository names a refusal lists before it points at `GET /repositories` instead.
const NAMES_LISTED: usize = 12;

/// The refusal of an assignee no repository holds a checkout by: the name it gave, and the repositories' names
/// where they are few enough to list.
async fn unknown_repository(db: &sea_orm::DatabaseConnection, assignee: &str) -> Result<Refused, Refused> {
  let names: Vec<String> = server_base::repositories::every(db)
    .await?
    .into_iter()
    .map(|repository| repository.name)
    .collect();
  let which = if names.len() <= NAMES_LISTED {
    format!("a repository is named exactly as GET /repositories lists it: {}", names.join(", "))
  } else {
    "a repository is named exactly as GET /repositories lists it".to_owned()
  };

  Ok(
    Refused::new(
      StatusCode::UNPROCESSABLE_ENTITY,
      format!("no repository holds a checkout named {assignee}; {which}"),
    )
    .with_code("unknown-repository"),
  )
}

/// The item as the job service answers it: none where there is no job service or it holds no such item, and 502
/// `upstream-failed` where it cannot be read.
pub(super) async fn held_item(ground: &Ground, item_id: i64) -> Result<Option<Value>, Refused> {
  let Some(service) = agency_server::queue::orderer::JobService::of(ground.vars()) else {
    return Ok(None);
  };

  service.item(item_id).await.map_err(|why| {
    Refused::new(StatusCode::BAD_GATEWAY, format!("item #{item_id} could not be read: {why}"))
      .with_code("upstream-failed")
  })
}

/// Where an assignment's item goes (docs/api.md, 「assignments and jobs」): the `assigneeName` the ask names,
/// else the one of the item it hands over, else the item's own as the job service answers it, and the repository
/// marked to take host work, added under the holder's account where none is, for an item naming no repository, so
/// an ask never takes a checkout of another repository than its item's.
async fn item_destination(
  ground: &Ground,
  asked: &Value,
  item_id: i64,
  account: Option<i64>,
) -> Result<String, Refused> {
  let named = |value: &Value| {
    value["assigneeName"]
      .as_str()
      .map(str::trim)
      .filter(|name| !name.is_empty())
      .map(str::to_owned)
  };

  if let Some(assignee) = named(asked).or_else(|| named(&asked["item"])) {
    return Ok(assignee);
  }

  let held = held_item(ground, item_id).await?;

  if let Some(assignee) = held.as_ref().and_then(named) {
    return Ok(assignee);
  }

  // An item naming no repository goes to an empty workbench of the repository marked for host work, which is
  // added under the holder's account where none is; work of no account adds none (docs/worker-slots.md, 「Host
  // work」).
  if let Some(host) = server_base::repositories::host(&ground.db).await? {
    return Ok(host.name);
  }

  let Some(account) = account else {
    return Err(no_host_of_no_account(item_id));
  };

  match server_base::repositories::host_or_added(&ground.db, &ground.roots.data, account).await? {
    Some(host) => Ok(host.name),
    None => Err(no_host(item_id)),
  }
}

// Why an item naming no repository goes nowhere for work of no account: no repository is marked to take host work,
// and the one added for it is filed under the account whose work needs it (docs/worker-slots.md, 「Host work」).
fn no_host_of_no_account(item_id: i64) -> Refused {
  Refused::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    format!(
      "item #{item_id} names no repository, no repository is marked to take host work, and work of no account \
       adds none"
    ),
  )
  .with_code("no-host-repository")
  .with_recourse(
    None,
    Some("name the item's repository, or hold it as a supervisor or a seat of an account".to_owned()),
  )
}

// Why an item naming no repository goes nowhere: the name host work is added under stands on a repository of
// somebody's own that is not marked, and the change that gives it a place (docs/worker-slots.md, 「Host work」).
fn no_host(item_id: i64) -> Refused {
  let name = &policy::workers::WORKERS.host_repository;

  Refused::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    format!(
      "item #{item_id} names no repository, no repository is marked to take host work, and {name} is a \
       repository of its own"
    ),
  )
  .with_code("no-host-repository")
  .with_recourse(
    None,
    Some(
      "name the item's repository, or mark one with bmo repository set <name> --set host=true".to_owned(),
    ),
  )
}

/// A worker held for an item for the harness that asked.
pub struct CreateAssignment;

impl Route for CreateAssignment {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/assignments";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let asked = body(&mut call).await?;
    let item_id = number(&asked, "itemId").ok_or_else(|| bad("itemId (a number) is required"))?;
    let holder = text(&asked, "holderName")?.trim().to_owned();
    if asked.get("item").is_none_or(Value::is_null) {
      return Err(bad("item is required"));
    }
    crate::control::room_bound::item(call.ground(), &holder, item_id).await?;

    let account = agency_server::supply::account_of(call.ground(), &holder).await?;
    let assignee = item_destination(call.ground(), &asked, item_id, account).await?;
    let assignee = assignee.as_str();
    let db = &call.ground().db;
    // The role the item's job runs as, `worker` where it names none; any role the store holds, and an unknown
    // one is refused (docs/repositories.md, 「A job」).
    let named = asked
      .get("roleName")
      .and_then(Value::as_str)
      .map(str::trim)
      .filter(|name| !name.is_empty());

    if let Some(role) = named
      && !agency_server::agent_roles::holds(db, role).await?
    {
      return Err(
        Refused::new(StatusCode::UNPROCESSABLE_ENTITY, format!("no role is named {role}"))
          .with_code("unknown-role"),
      );
    }

    let role = named.unwrap_or_else(|| agency_server::agent_roles::job_role()).to_owned();

    release_ended(db).await?;

    // A checkout no assignment or job holds now, of the repository or the checkout the item goes to.
    let mut picked = None;
    let checkouts = agency_server::queue::workers::workers(db).await?;
    let assignee = agency_server::queue::workers::standing_name(&checkouts, assignee);
    let assignee = assignee.as_str();

    if !checkouts.iter().any(|checkout| checkout.name == assignee) {
      return Err(unknown_repository(db, assignee).await?);
    }

    holder_works_on(call.ground(), &holder, assignee, &[]).await?;

    agency_server::queue::holds::release_others(db, item_id, &holder).await?;

    // An ask for the same item by the same holder answers the hold it already stands in, so a lost answer
    // read again is no busy worker; an ask naming another worker or role replaces that hold (docs/api.md,
    // 「assignments and jobs」).
    if let Some(standing) = standing_hold(db, item_id, &holder).await? {
      let worker = standing["workerName"].as_str().unwrap_or_default();
      let repository = standing["repositoryName"].as_str().unwrap_or(worker);
      let same_worker = agency_server::queue::workers::answers_to(worker, repository, assignee);
      let same_role = named.is_none_or(|role| standing["roleName"].as_str() == Some(role));

      if same_worker && same_role {
        return Ok(answer(StatusCode::OK, standing));
      }

      let standing_id = standing["id"].as_i64().unwrap_or_default();

      if let Err(why) = release(db, standing_id).await {
        eprintln!("assignment {standing_id} was not released before its replacement: {}", why.error);
      }
    }

    // A repository on this machine holds a support checkout of its own for every launch (docs/worker-slots.md,
    // 「A checkout for every launch」); a launch naming one checkout, and a repository on a node, take a free
    // checkout of those named.
    if let Some(repository) = server_base::repositories::named(db, assignee).await?
      && repository.name == assignee
      && repository.grows()
    {
      let holding = crate::control::support_growth::Holding {
        item_id,
        holder: &holder,
        role: &role,
        takes: crate::control::support_growth::Takes::NewJob {
          start_now: crate::start_room::start_now(&asked["item"]["labels"]),
        },
      };

      if let crate::control::support_growth::Growth::Grown(grown) =
        crate::control::support_growth::grow(call.ground(), &repository, holding).await?
      {
        return Ok(answer(StatusCode::CREATED, grown.assignment));
      }
    }

    let naming: Vec<&agency_server::queue::workers::Worker> = checkouts
      .iter()
      .filter(|checkout| checkout.answers_to(assignee) && checkout.takes_jobs())
      .collect();

    for checkout in &naming {
      if is_free(db, &checkout.name).await? {
        picked = Some((*checkout).clone());
        break;
      }
    }

    let Some(picked) = picked else {
      let names: Vec<&str> = naming.iter().map(|checkout| checkout.name.as_str()).collect();
      let error = format!(
        "every checkout {assignee} names is at work ({}), and none is made for it on this machine",
        names.join(", ")
      );

      eprintln!("{assignee}: item #{item_id} not held: checkout-held: {error}");

      return Err(Refused::new(StatusCode::UNPROCESSABLE_ENTITY, error).with_code("checkout-held"));
    };
    let member = hold(call.ground(), item_id, &holder, &picked.name, &role).await?;

    Ok(answer(StatusCode::CREATED, member))
  }
}

/// A checkout held for an item in a holder's name as the role given, answered as the assignment and published
/// as created.
pub(crate) async fn hold(
  ground: &Ground,
  item_id: i64,
  holder: &str,
  worker: &str,
  role: &str,
) -> Result<Value, Refused> {
  let id = write_hold(&ground.db, item_id, holder, worker, role).await?;

  held(ground, id).await
}

/// A hold written in whatever connection a caller holds, by its assignment's id, neither answered nor
/// published yet.
pub(crate) async fn write_hold<C: sea_orm::ConnectionTrait>(
  db: &C,
  item_id: i64,
  holder: &str,
  worker: &str,
  role: &str,
) -> Result<i64, Refused> {
  let now = now_ms();
  let row = one(
    db,
    r#"INSERT INTO "assignments" ("item_id", "holder_name", "worker_name", "role", "state", "created_at",
            "changed_at")
       VALUES ($1, $2, $3, $5, 'held', $4, $4) RETURNING "id""#,
    vec![item_id.into(), holder.into(), worker.into(), now.into(), role.into()],
  )
  .await?
  .ok_or_else(|| Refused::failed("the assignment was written but not answered"))?;

  Ok(row.try_get("", "id")?)
}

/// A hold written, answered as the assignment and published as created.
pub(crate) async fn held(ground: &Ground, id: i64) -> Result<Value, Refused> {
  let member = assignment(&ground.db, id).await?;

  publish(ground, "assignment.created", member.clone());

  Ok(member)
}

agency_server::moved!(CreateAssignment {
  id: "createAssignments",
  summary: "Assign a worker to an item for the harness holding it: the agency picks the worker from the item's content and the assignee it names, and holds it until its job starts and ends, or the harness releases it.",
  body: AssignWorker,
  answers: [200: Assignment, 201: Assignment],
  codes: [
    "bad-request",
    "forbidden",
    "unknown-repository",
    "no-host-repository",
    "checkout-held",
    "machine-room-held",
    "test-line-held",
    "agent-busy",
    "upstream-failed",
  ],
});

/// The assignments, by holder, worker or state.
pub struct ListAssignments;

impl Route for ListAssignments {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/assignments";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let db = &call.ground().db;
    release_ended(db).await?;

    let after = call.query("after").and_then(|after| after.parse::<i64>().ok()).unwrap_or(0);
    let limit = limit(&call);
    let holder = call.query("holderName").unwrap_or_default();
    let worker = standing_checkout(db, call.query("workerName").unwrap_or_default()).await?;
    let state = call.query("state").unwrap_or_default();
    let repository = call
      .query("repositoryName")
      .map(|name| name.trim().to_owned())
      .filter(|name| !name.is_empty());
    let checkouts = checkouts_named(db, repository.as_deref()).await?;
    let sql = format!(
      r#"SELECT {ASSIGNMENT_COLUMNS} FROM "assignments"
         WHERE "id" > $1 AND ($2 = '' OR "holder_name" = $2) AND ($3 = '' OR "worker_name" = $3)
           AND ($4 = '' OR "state" = $4)
           AND ($6::jsonb IS NULL OR "worker_name" IN (SELECT jsonb_array_elements_text($6::jsonb)))
         ORDER BY "id" LIMIT $5"#
    );
    let rows = all(
      db,
      &sql,
      vec![
        after.into(),
        holder.into(),
        worker.into(),
        state.into(),
        ((limit + 1) as i64).into(),
        checkouts.into(),
      ],
    )
    .await?;
    let mut items: Vec<Value> = rows.iter().map(assignment_value).collect::<Result<_, _>>()?;
    let more = items.len() > limit;
    items.truncate(limit);
    name_repositories(db, &mut items).await?;

    Ok(answer(StatusCode::OK, page(items, more)))
  }
}

agency_server::moved!(ListAssignments {
  id: "listAssignments",
  summary: "Worker assignments, by holder, worker or state.",
  params: [
    HOLDER_NAME_IN_QUERY,
    REPOSITORY_NAME_IN_QUERY,
    Param {
      name: "state",
      place: "query",
      required: false,
      kind: "string",
      description: "",
    },
    AFTER_IN_QUERY,
    LIMIT_IN_QUERY,
  ],
  answers: [200: AssignmentPage],
  codes: ["bad-request"],
});

/// One assignment.
pub struct ReadAssignment;

impl Route for ReadAssignment {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/assignments/{assignmentId}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("assignmentId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("assignmentId is a number"))?;
    release_ended(&call.ground().db).await?;

    Ok(answer(StatusCode::OK, assignment(&call.ground().db, id).await?))
  }
}

agency_server::moved!(ReadAssignment {
  id: "readAssignmentsByAssignmentId",
  summary: "One assignment.",
  params: [ASSIGNMENT_ID_IN_PATH],
  answers: [200: Assignment],
  codes: ["not-found"],
});

/// Release an assignment.
pub struct ChangeAssignment;

impl Route for ChangeAssignment {
  const METHOD: Method = Method::PATCH;
  const PATH: &'static str = "/assignments/{assignmentId}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("assignmentId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("assignmentId is a number"))?;
    let asked = body(&mut call).await?;
    let db = &call.ground().db;
    let now = now_ms();
    let current = assignment(db, id).await?;
    let state = current["state"].as_str().unwrap_or_default();

    if state != "held" && state != "running" {
      return Err(Refused::new(StatusCode::CONFLICT, format!("assignment {id} is {state}")));
    }

    match asked.get("state").and_then(Value::as_str) {
      Some("released") => {
        run(
          db,
          r#"UPDATE "assignments" SET "state" = 'released', "changed_at" = $1 WHERE "id" = $2"#,
          vec![now.into(), id.into()],
        )
        .await?;
      }
      Some(other) => return Err(bad(format!("an assignment is released, not {other}"))),
      None => {}
    }

    let member = assignment(db, id).await?;
    publish(call.ground(), "assignment.changed", member.clone());

    Ok(answer(StatusCode::OK, member))
  }
}

agency_server::moved!(ChangeAssignment {
  id: "changeAssignmentsByAssignmentId",
  summary: "Release an assignment.",
  params: [ASSIGNMENT_ID_IN_PATH],
  body: AssignmentChange,
  answers: [200: Assignment],
  codes: ["bad-request", "not-found", "conflict", "gone"],
});

// ---- jobs ----
