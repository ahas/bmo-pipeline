//! The checks run when a coder says the work is done (docs/api.md, 「Work checks」): listed, added, rewritten and
//! removed. A command runs on the platform's machine, so only a platform administrator writes one.

use std::sync::LazyLock;

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{WorkCheck, WorkCheckChange, WorkCheckCreate, WorkCheckList};
use policy::work_checks::WORK_CHECKS;
use regex::Regex;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::work_check_store;
use agency_server::control::{Call, Refused, Route, answer, bad};
use server_base::repositories;

static NAME: LazyLock<Regex> = LazyLock::new(|| {
  Regex::new(&WORK_CHECKS.name_pattern).expect("the policy's work check name pattern reads")
});

fn forbidden() -> Refused {
  Refused::new(
    StatusCode::FORBIDDEN,
    "Only a platform administrator writes the checks run when work is done.",
  )
  .with_code("forbidden")
}

fn missing(name: &str) -> Refused {
  Refused::new(StatusCode::NOT_FOUND, format!("no work check {name} stands")).with_code("no-work-check")
}

fn invalid(field: &str, why: String) -> Refused {
  bad(why).with_field(field)
}

// A platform administrator's call: a service's call with an `Owner-Key` naming a person the account service's
// relations answer `admin` on the platform. `Owner-Role` vouches for no standing.
fn administrator(call: &Call) -> impl std::future::Future<Output = Result<(), Refused>> + Send + 'static {
  let service = call.bearer().is_service();
  let acting = agency_server::access::Acting::of(call);
  let ground = call.shared_ground();

  async move {
    match acting.await? {
      agency_server::access::Acting::Person(user)
        if service && agency_server::relations::is_admin(&ground, user).await? =>
      {
        Ok(())
      }
      _ => Err(forbidden()),
    }
  }
}

async fn asked<T: DeserializeOwned>(call: &mut Call) -> Result<T, Refused> {
  serde_json::from_value(call.body().await?).map_err(|why| bad(format!("a work check: {why}")))
}

fn longest(field: &str, held: &str, most: usize) -> Result<(), Refused> {
  if held.trim().is_empty() {
    return Err(invalid(field, format!("a work check's {field} is empty")));
  }

  if held.chars().count() > most {
    return Err(invalid(field, format!("a work check's {field} is longer than {most} characters")));
  }

  Ok(())
}

// The content of a check as the policy bounds it, its repositories read as the names the store holds them by.
async fn checked(
  db: &sea_orm::DatabaseConnection,
  label: &str,
  command: &str,
  words: &str,
  repositories: &[String],
  timeout_seconds: i64,
) -> Result<Vec<String>, Refused> {
  longest("label", label, WORK_CHECKS.label_most)?;
  longest("command", command, WORK_CHECKS.command_most)?;
  longest("words", words, WORK_CHECKS.words_most)?;

  let most = i64::try_from(WORK_CHECKS.timeout_most).unwrap_or(i64::MAX);

  if timeout_seconds < 1 || timeout_seconds > most {
    return Err(invalid(
      "timeoutSeconds",
      format!("a work check's timeoutSeconds is {timeout_seconds}, and it is between 1 and {most}"),
    ));
  }

  let mut held = Vec::new();

  for name in repositories {
    let Some(repository) = repositories::named(db, name).await? else {
      return Err(invalid("repositories", format!("no repository {name} stands")));
    };

    if !held.contains(&repository.name) {
      held.push(repository.name);
    }
  }

  Ok(held)
}

fn path_name(call: &Call) -> Result<String, Refused> {
  call.param("name").map(str::to_owned).ok_or_else(|| bad("the path names a work check"))
}

fn shown(check: WorkCheck) -> Result<Response, Refused> {
  Ok(answer(StatusCode::OK, serde_json::to_value(check).map_err(Refused::failed)?))
}

/// The checks that stand.
pub struct ListWorkChecks;

impl Route for ListWorkChecks {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/work-checks";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let checks = work_check_store::every(&call.ground().db).await?;

    Ok(answer(
      StatusCode::OK,
      serde_json::to_value(WorkCheckList { checks }).map_err(Refused::failed)?,
    ))
  }
}

agency_server::moved!(ListWorkChecks {
  id: "listWorkChecks",
  tag: "pipelines",
  summary: "The checks run when a coder says the work is done, each with its command, the words handed back to the coder where it fails, the repositories it is for and whether it is on.",
  answers: [200: WorkCheckList],
  codes: ["job-pipeline-unanswered"],
});

/// A check added.
pub struct CreateWorkCheck;

impl Route for CreateWorkCheck {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/work-checks";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let administrator = administrator(&call);

    administrator.await?;

    let mut ask: WorkCheckCreate = asked(&mut call).await?;
    let db = &call.ground().db;

    if !NAME.is_match(&ask.name) || ask.name.chars().count() > WORK_CHECKS.name_most {
      return Err(invalid(
        "name",
        format!(
          "work check name {:?} does not match {} or is longer than {} characters",
          ask.name, WORK_CHECKS.name_pattern, WORK_CHECKS.name_most
        ),
      ));
    }

    ask.repositories =
      checked(db, &ask.label, &ask.command, &ask.words, &ask.repositories, ask.timeout_seconds).await?;

    if !work_check_store::create(db, &ask).await? {
      return Err(
        Refused::new(
          StatusCode::CONFLICT,
          format!("work check {} stands already; PUT /work-checks/{{name}} rewrites it", ask.name),
        )
        .with_code("work-check-exists"),
      );
    }

    let made = work_check_store::named(db, &ask.name)
      .await?
      .ok_or_else(|| Refused::failed(format!("work check {} was written and is not read", ask.name)))?;

    Ok(answer(StatusCode::CREATED, serde_json::to_value(made).map_err(Refused::failed)?))
  }
}

agency_server::moved!(CreateWorkCheck {
  id: "createWorkChecks",
  tag: "pipelines",
  summary: "Add a check. A platform administrator's alone, since its command runs on the platform's machine.",
  body: WorkCheckCreate,
  answers: [201: WorkCheck],
  codes: ["bad-request", "forbidden", "work-check-exists", "job-pipeline-unanswered"],
});

/// A check's new content, written over the whole of it.
pub struct ChangeWorkCheck;

impl Route for ChangeWorkCheck {
  const METHOD: Method = Method::PUT;
  const PATH: &'static str = "/work-checks/{name}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let administrator = administrator(&call);

    administrator.await?;

    let name = path_name(&call)?;
    let mut ask: WorkCheckChange = asked(&mut call).await?;
    let db = &call.ground().db;

    ask.repositories =
      checked(db, &ask.label, &ask.command, &ask.words, &ask.repositories, ask.timeout_seconds).await?;

    if !work_check_store::change(db, &name, &ask).await? {
      return Err(missing(&name));
    }

    shown(work_check_store::named(db, &name).await?.ok_or_else(|| missing(&name))?)
  }
}

agency_server::moved!(ChangeWorkCheck {
  id: "changeWorkChecksByName",
  tag: "pipelines",
  summary: "Write a check's content over, its name staying. A platform administrator's alone.",
  params: [WORK_CHECK_NAME_IN_PATH],
  body: WorkCheckChange,
  answers: [200: WorkCheck],
  codes: ["bad-request", "forbidden", "no-work-check", "job-pipeline-unanswered"],
});

/// A check removed: the policy never gives it back.
pub struct DeleteWorkCheck;

impl Route for DeleteWorkCheck {
  const METHOD: Method = Method::DELETE;
  const PATH: &'static str = "/work-checks/{name}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let administrator = administrator(&call);

    administrator.await?;

    let name = path_name(&call)?;

    if !work_check_store::remove(&call.ground().db, &name).await? {
      return Err(missing(&name));
    }

    Ok(answer(StatusCode::NO_CONTENT, Value::Null))
  }
}

agency_server::moved!(DeleteWorkCheck {
  id: "deleteWorkChecksByName",
  tag: "pipelines",
  summary: "Remove a check, a seeded one included: a removed seed is not given again. A platform administrator's alone.",
  params: [WORK_CHECK_NAME_IN_PATH],
  answers: [204],
  codes: ["forbidden", "no-work-check", "job-pipeline-unanswered"],
});
