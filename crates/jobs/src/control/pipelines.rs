//! The job pipelines' definitions (docs/api.md, 「Pipelines」): listed, defined, read by version, written as a next
//! version, removed, and one named as the default. A definition is checked before it is written, and a refusal names
//! the node or the edge and why; a job keeps the version it began on, so none of this reaches a job under way.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{
  OwnedPipelineDefault, OwnedPipelineDefaultChange, OwnedPipelineList, OwnedPipelineRecord, PipelineChange,
  PipelineCreate, PipelineDefaultChange, PipelineEdge, PipelineList, PipelineNode, PipelineRecord,
  PipelineSummary, PipelineVersion,
};
use policy::job_review::{Edge, Node, Pipeline};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{node_agents, pipeline_graph, pipeline_store};
use agency_server::control::{Bearer, Call, Refused, Route, answer, bad, query_number};
use agency_server::places::Ground;

// The longest name a pipeline is given.
const NAME_MOST: usize = 120;

fn invalid(why: impl std::fmt::Display) -> Refused {
  Refused::new(StatusCode::BAD_REQUEST, why.to_string()).with_code("pipeline-invalid")
}

fn missing_version(name: &str, version: i64) -> Refused {
  Refused::new(
    StatusCode::NOT_FOUND,
    format!("no pipeline {name} stands, or it has no version {version}"),
  )
  .with_code("no-pipeline")
}

fn missing(name: &str) -> Refused {
  Refused::new(StatusCode::NOT_FOUND, format!("no pipeline {name} stands")).with_code("no-pipeline")
}

fn conflict(code: &str, why: String) -> Refused {
  Refused::new(StatusCode::CONFLICT, why).with_code(code)
}

impl From<pipeline_store::Failure> for Refused {
  fn from(failure: pipeline_store::Failure) -> Self {
    match failure {
      pipeline_store::Failure::Invalid(why) => invalid(why),
      pipeline_store::Failure::Store(why) => Self::failed(why),
    }
  }
}

// What the call's body says, read as the type the route takes; a body that is not that type is refused.
async fn asked<T: DeserializeOwned>(call: &mut Call) -> Result<T, Refused> {
  serde_json::from_value(call.body().await?).map_err(|why| bad(format!("a pipeline's definition: {why}")))
}

// A pipeline's name as the routes take it: it names a path, so it is plain text with no slash.
fn named(name: &str) -> Result<&str, Refused> {
  if name.is_empty() || name.trim() != name || name.chars().count() > NAME_MOST {
    return Err(invalid(format!(
      "pipeline name {name:?} is empty, has spaces at its ends or is longer than {NAME_MOST} characters"
    )));
  }

  if name.contains('/') || name.chars().any(char::is_control) {
    return Err(invalid(format!("pipeline name {name:?} holds a slash or a control character")));
  }

  Ok(name)
}

// A name read as one a pipeline stands under; no pipeline stands under any other, so it is answered as missing.
fn standable(name: &str) -> Result<&str, Refused> {
  named(name).map_err(|_| missing(name))
}

// The path's name, read as a pipeline's.
fn path_name(call: &Call) -> Result<String, Refused> {
  let name = call.param("name").ok_or_else(|| bad("the path names a pipeline"))?;

  standable(name).map(str::to_owned)
}

// The path's owner.
fn path_owner(call: &Call) -> Result<String, Refused> {
  call
    .param("owner")
    .and_then(pipeline_store::owner_label)
    .map(str::to_owned)
    .ok_or_else(|| bad("the path names an owner by a label with no slash or control character"))
}

// The nodes and the edges of a call as the policy's types: the two share their field names, so the one is read
// through the other's JSON.
fn definition(nodes: &[PipelineNode], edges: &[PipelineEdge]) -> Result<(Vec<Node>, Vec<Edge>), Refused> {
  let converted = |value: Result<Value, serde_json::Error>| value.map_err(invalid);
  let node = serde_json::from_value(converted(serde_json::to_value(nodes))?)
    .map_err(|why| invalid(format!("a node of the pipeline cannot be read: {why}")))?;
  let edge = serde_json::from_value(converted(serde_json::to_value(edges))?)
    .map_err(|why| invalid(format!("an edge of the pipeline cannot be read: {why}")))?;

  Ok((node, edge))
}

fn through<T: serde::Serialize, U: DeserializeOwned>(held: &T) -> Result<U, Refused> {
  serde_json::from_value(serde_json::to_value(held).map_err(Refused::failed)?).map_err(Refused::failed)
}

// Who wrote a version: the unit or the run that called, or the deployment's own control token.
fn written_by(call: &Call) -> String {
  match call.bearer() {
    Bearer::Control => "control".to_owned(),
    Bearer::Caller { caller, .. } => caller.clone(),
    Bearer::Run { holder, .. } => holder.clone(),
  }
}

// The pipeline's record under its bare name: `default` marks the shared default on a shared one, and the owner's
// choice on an owner's.
async fn record(db: &sea_orm::DatabaseConnection, pipeline: &Pipeline) -> Result<PipelineRecord, Refused> {
  let default = match pipeline_store::owner_of(&pipeline.name) {
    Some(owner) => pipeline_store::owner_default(db, owner).await?,
    None => Some(pipeline_store::default_name(db).await?),
  };
  let versions = pipeline_store::written(db, &pipeline.name)
    .await?
    .into_iter()
    .map(|written| PipelineVersion {
      version: written.version,
      written_by: written.written_by,
      written_at: written.written_at,
    })
    .collect();

  Ok(PipelineRecord {
    default: default.as_ref() == Some(&pipeline.name),
    name: pipeline_store::bare(&pipeline.name).to_owned(),
    version: pipeline.version,
    node: through(&pipeline.node)?,
    edge: through(&pipeline.edge)?,
    versions,
  })
}

// The definition saved as the pipeline `name`'s next version, its declared agents registered with it.
async fn saved(
  ground: &Ground,
  by: &str,
  name: &str,
  nodes: &[PipelineNode],
  edges: &[PipelineEdge],
) -> Result<PipelineRecord, Refused> {
  let (node, edge) = definition(nodes, edges)?;
  let db = &ground.db;
  let version = pipeline_store::save(db, name, node, edge, by).await?;
  let pipeline = pipeline_store::version_of(db, name, Some(version)).await?.ok_or_else(|| {
    let name = pipeline_store::bare(name);

    Refused::failed(format!("pipeline {name} version {version} was written and is not read"))
  })?;

  node_agents::declare(ground, &pipeline).await.map_err(Refused::failed)?;
  record(db, &pipeline).await
}

fn summary(held: pipeline_store::Standing, default: impl Fn(&str) -> bool) -> PipelineSummary {
  PipelineSummary {
    default: default(&held.name),
    name: held.name,
    version: held.latest.version,
    written_by: held.latest.written_by,
    written_at: held.latest.written_at,
  }
}

/// The pipelines that stand, and the default one's name.
pub struct ListPipelines;

impl Route for ListPipelines {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/pipelines";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let db = &call.ground().db;
    let default = pipeline_store::default_name(db).await?;
    let pipelines = pipeline_store::standing(db)
      .await?
      .into_iter()
      .map(|held| summary(held, |name| name == default))
      .collect();
    let listed = PipelineList { default, pipelines };

    Ok(answer(StatusCode::OK, serde_json::to_value(listed).map_err(Refused::failed)?))
  }
}

agency_server::moved!(ListPipelines {
  id: "listPipelines",
  summary: "The job pipelines that stand, each with its latest version, and the name of the one a job runs where its item names none.",
  answers: [200: PipelineList],
  codes: ["job-pipeline-unanswered"],
});

/// A pipeline defined: its first version.
pub struct CreatePipeline;

impl Route for CreatePipeline {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/pipelines";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: PipelineCreate = asked(&mut call).await?;
    let name = named(&ask.name)?;

    if pipeline_store::current(&call.ground().db, name).await?.is_some() {
      return Err(conflict(
        "pipeline-exists",
        format!("pipeline {name} stands already; PUT /pipelines/{{name}} writes its next version"),
      ));
    }

    let record = saved(call.ground(), &written_by(&call), name, &ask.node, &ask.edge).await?;

    Ok(answer(StatusCode::CREATED, serde_json::to_value(record).map_err(Refused::failed)?))
  }
}

agency_server::moved!(CreatePipeline {
  id: "createPipelines",
  summary: "Define a job pipeline as a graph of nodes and edges: checked before it is written, and refused with the node or edge and the reason where it cannot be run.",
  body: PipelineCreate,
  answers: [201: PipelineRecord],
  codes: ["bad-request", "pipeline-invalid", "pipeline-exists", "job-pipeline-unanswered"],
});

/// One pipeline's definition, its latest version or the one asked for.
pub struct ReadPipeline;

impl Route for ReadPipeline {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/pipelines/{name}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let name = path_name(&call)?;
    let version = query_number(&call, "version")?;
    let db = &call.ground().db;
    let Some(pipeline) = pipeline_store::version_of(db, &name, version).await? else {
      return Err(match version {
        Some(version) => missing_version(&name, version),
        None => missing(&name),
      });
    };

    Ok(answer(
      StatusCode::OK,
      serde_json::to_value(record(db, &pipeline).await?).map_err(Refused::failed)?,
    ))
  }
}

agency_server::moved!(ReadPipeline {
  id: "readPipelinesByName",
  summary: "One pipeline's definition, its latest version or the one asked for, with every version it was written as.",
  params: [PIPELINE_NAME_IN_PATH, PIPELINE_VERSION_IN_QUERY],
  answers: [200: PipelineRecord],
  codes: ["bad-request", "no-pipeline", "job-pipeline-unanswered"],
});

/// A pipeline's next version.
pub struct ChangePipeline;

impl Route for ChangePipeline {
  const METHOD: Method = Method::PUT;
  const PATH: &'static str = "/pipelines/{name}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let name = path_name(&call)?;
    let ask: PipelineChange = asked(&mut call).await?;

    if pipeline_store::current(&call.ground().db, &name).await?.is_none() {
      return Err(missing(&name));
    }

    let record = saved(call.ground(), &written_by(&call), &name, &ask.node, &ask.edge).await?;

    Ok(answer(StatusCode::OK, serde_json::to_value(record).map_err(Refused::failed)?))
  }
}

agency_server::moved!(ChangePipeline {
  id: "changePipelinesByName",
  summary: "Write a pipeline's next version, checked as a new one is. A job already running keeps the version it began on.",
  params: [PIPELINE_NAME_IN_PATH],
  body: PipelineChange,
  answers: [200: PipelineRecord],
  codes: ["bad-request", "pipeline-invalid", "no-pipeline", "job-pipeline-unanswered"],
});

/// A pipeline removed: its versions stay.
pub struct DeletePipeline;

impl Route for DeletePipeline {
  const METHOD: Method = Method::DELETE;
  const PATH: &'static str = "/pipelines/{name}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let name = path_name(&call)?;
    let db = &call.ground().db;

    if pipeline_store::current(db, &name).await?.is_none() {
      return Err(missing(&name));
    }

    if pipeline_store::default_name(db).await? == name {
      return Err(conflict(
        "default-pipeline",
        format!(
          "pipeline {name} is the default one; PUT /pipeline-default names another before it is removed"
        ),
      ));
    }

    if pipeline_store::in_use(db, &name).await? {
      return Err(conflict(
        "pipeline-in-use",
        format!("a job that has not ended runs on pipeline {name}; it is removed once that job has ended"),
      ));
    }

    if !pipeline_store::remove(db, &name).await? {
      return Err(missing(&name));
    }

    pipeline_graph::remove(call.ground(), &name).await.map_err(Refused::failed)?;

    Ok(answer(StatusCode::NO_CONTENT, Value::Null))
  }
}

agency_server::moved!(DeletePipeline {
  id: "deletePipelinesByName",
  summary: "Remove a pipeline: its versions stay, and a job already running on one runs on it to its end. Refused for the default pipeline and for one an unfinished job runs on.",
  params: [PIPELINE_NAME_IN_PATH],
  answers: [204],
  codes: ["no-pipeline", "default-pipeline", "pipeline-in-use", "job-pipeline-unanswered"],
});

/// The pipeline a job runs where its item names none.
pub struct PutPipelineDefault;

impl Route for PutPipelineDefault {
  const METHOD: Method = Method::PUT;
  const PATH: &'static str = "/pipeline-default";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: PipelineDefaultChange = asked(&mut call).await?;
    let db = &call.ground().db;

    if pipeline_store::current(db, standable(&ask.name)?).await?.is_none() {
      return Err(missing(&ask.name));
    }

    pipeline_store::set_default(db, &ask.name).await?;

    Ok(answer(StatusCode::OK, serde_json::to_value(ask).map_err(Refused::failed)?))
  }
}

agency_server::moved!(PutPipelineDefault {
  id: "putPipelineDefault",
  tag: "pipelines",
  summary: "Name the pipeline a job runs where its item names none; a pipeline that stands.",
  body: PipelineDefaultChange,
  answers: [200: PipelineDefaultChange],
  codes: ["bad-request", "no-pipeline", "job-pipeline-unanswered"],
});

// The owner's choice as the list says it.
fn chosen_of(stored: String) -> OwnedPipelineDefault {
  OwnedPipelineDefault {
    shared: pipeline_store::owner_of(&stored).is_none(),
    name: pipeline_store::bare(&stored).to_owned(),
  }
}

async fn owned_list(db: &sea_orm::DatabaseConnection, owner: &str) -> Result<Response, Refused> {
  let chosen = pipeline_store::owner_default(db, owner).await?;
  let default = pipeline_store::default_name(db).await?;
  let own = pipeline_store::standing_of(db, owner).await?;
  let shared = pipeline_store::standing(db)
    .await?
    .into_iter()
    .filter(|held| own.iter().all(|mine| mine.name != held.name))
    .map(|held| summary(held, |name| name == default))
    .collect();
  let pipelines = own
    .into_iter()
    .map(|held| {
      summary(held, |name| chosen.as_deref() == Some(pipeline_store::owned_name(owner, name).as_str()))
    })
    .collect();
  let listed = OwnedPipelineList {
    default: chosen.map(chosen_of),
    pipelines,
    shared,
  };

  Ok(answer(StatusCode::OK, serde_json::to_value(listed).map_err(Refused::failed)?))
}

// The stored name of `owner`'s own pipeline `name`; a shared one is not reached.
async fn own_name(db: &sea_orm::DatabaseConnection, owner: &str, name: &str) -> Result<String, Refused> {
  let stored = pipeline_store::owned_name(owner, name);

  if pipeline_store::current(db, &stored).await?.is_none() {
    return Err(missing(name));
  }

  Ok(stored)
}

/// What one owner's jobs can run: its own pipelines, the shared ones beside them, and its default.
pub struct ListOwnedPipelines;

impl Route for ListOwnedPipelines {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/owned-pipelines/{owner}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    owned_list(&call.ground().db, &path_owner(&call)?).await
  }
}

agency_server::moved!(ListOwnedPipelines {
  id: "readOwnedPipelinesByOwner",
  tag: "pipelines",
  summary: "The pipelines of one owner and the shared ones beside them, a shared one left out where the owner holds its name, and the owner's default.",
  params: [OWNER_IN_PATH],
  answers: [200: OwnedPipelineList],
  codes: ["bad-request", "job-pipeline-unanswered"],
});

/// The pipeline an owner's jobs run where their items name none.
pub struct ChangeOwnedDefault;

impl Route for ChangeOwnedDefault {
  const METHOD: Method = Method::PATCH;
  const PATH: &'static str = "/owned-pipelines/{owner}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let owner = path_owner(&call)?;
    let ask: OwnedPipelineDefaultChange = asked(&mut call).await?;
    let db = &call.ground().db;
    let stored = match ask.default.as_deref() {
      None => None,
      Some(name) => {
        let own = pipeline_store::owned_name(&owner, standable(name)?);

        if pipeline_store::current(db, &own).await?.is_some() {
          Some(own)
        } else if pipeline_store::current(db, name).await?.is_some() {
          Some(name.to_owned())
        } else {
          return Err(missing(name));
        }
      }
    };

    pipeline_store::set_owner_default(db, &owner, stored.as_deref()).await?;
    owned_list(db, &owner).await
  }
}

agency_server::moved!(ChangeOwnedDefault {
  id: "changeOwnedPipelinesByOwner",
  tag: "pipelines",
  summary: "Name the pipeline the owner's jobs run where their items name none, the owner's own or a shared one; null takes the choice back.",
  params: [OWNER_IN_PATH],
  body: OwnedPipelineDefaultChange,
  answers: [200: OwnedPipelineList],
  codes: ["bad-request", "no-pipeline", "job-pipeline-unanswered"],
});

/// A pipeline of an owner's defined: its first version.
pub struct CreateOwnedPipeline;

impl Route for CreateOwnedPipeline {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/owned-pipelines/{owner}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let owner = path_owner(&call)?;
    let ask: PipelineCreate = asked(&mut call).await?;
    let name = named(&ask.name)?;
    let stored = pipeline_store::owned_name(&owner, name);
    let db = &call.ground().db;

    if pipeline_store::current(db, name).await?.is_some()
      || pipeline_store::current(db, &stored).await?.is_some()
    {
      return Err(conflict(
        "pipeline-exists",
        format!("pipeline {name} stands already, as a shared one or as the owner's own"),
      ));
    }

    let record = saved(call.ground(), &written_by(&call), &stored, &ask.node, &ask.edge).await?;

    Ok(answer(StatusCode::CREATED, serde_json::to_value(record).map_err(Refused::failed)?))
  }
}

agency_server::moved!(CreateOwnedPipeline {
  id: "createOwnedPipelinesByOwner",
  tag: "pipelines",
  summary: "Define a pipeline of the owner's own, checked as a shared one is; a name a shared pipeline or one of the owner's stands under is refused.",
  params: [OWNER_IN_PATH],
  body: PipelineCreate,
  answers: [201: PipelineRecord],
  codes: ["bad-request", "pipeline-invalid", "pipeline-exists", "job-pipeline-unanswered"],
});

/// Every pipeline of an owner's removed with its default, or none of them.
pub struct DeleteOwnedPipelines;

impl Route for DeleteOwnedPipelines {
  const METHOD: Method = Method::DELETE;
  const PATH: &'static str = "/owned-pipelines/{owner}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let owner = path_owner(&call)?;
    let db = &call.ground().db;

    for held in pipeline_store::standing_of(db, &owner).await? {
      if pipeline_store::in_use(db, &pipeline_store::owned_name(&owner, &held.name)).await? {
        return Err(conflict(
          "pipeline-in-use",
          format!(
            "a job that has not ended runs on pipeline {}; none is removed before that job has ended",
            held.name
          ),
        ));
      }
    }

    pipeline_store::remove_owned(db, &owner).await?;

    // Removed ones too, so a call made again withdraws the agents an earlier one failed to.
    for stored in pipeline_store::ever_of(db, &owner).await? {
      pipeline_graph::remove(call.ground(), &stored).await.map_err(Refused::failed)?;
    }

    Ok(answer(StatusCode::NO_CONTENT, Value::Null))
  }
}

agency_server::moved!(DeleteOwnedPipelines {
  id: "deleteOwnedPipelinesByOwner",
  tag: "pipelines",
  summary: "Remove every pipeline of the owner's and the owner's default, also where there is none. Refused whole while an unfinished job runs on one.",
  params: [OWNER_IN_PATH],
  answers: [204],
  codes: ["bad-request", "pipeline-in-use", "job-pipeline-unanswered"],
});

/// One pipeline as an owner reads it: its own, else the shared one of the name.
pub struct ReadOwnedPipeline;

impl Route for ReadOwnedPipeline {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/owned-pipelines/{owner}/{name}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let owner = path_owner(&call)?;
    let name = path_name(&call)?;
    let version = query_number(&call, "version")?;
    let db = &call.ground().db;
    let own = pipeline_store::owned_name(&owner, &name);
    // Whose the name is is settled before the version, so a version the owner's lacks never reads the shared one.
    let shared = pipeline_store::current(db, &own).await?.is_none();
    let stored = if shared { name.as_str() } else { own.as_str() };
    let Some(pipeline) = pipeline_store::version_of(db, stored, version).await? else {
      return Err(match version {
        Some(version) => missing_version(&name, version),
        None => missing(&name),
      });
    };
    let read = OwnedPipelineRecord {
      shared,
      record: record(db, &pipeline).await?,
    };

    Ok(answer(StatusCode::OK, serde_json::to_value(read).map_err(Refused::failed)?))
  }
}

agency_server::moved!(ReadOwnedPipeline {
  id: "readOwnedPipelinesByOwnerByName",
  tag: "pipelines",
  summary: "The owner's pipeline of a name, else the shared one, saying which: its latest version or the one asked for.",
  params: [OWNER_IN_PATH, PIPELINE_NAME_IN_PATH, PIPELINE_VERSION_IN_QUERY],
  answers: [200: OwnedPipelineRecord],
  codes: ["bad-request", "no-pipeline", "job-pipeline-unanswered"],
});

/// The next version of a pipeline of an owner's own.
pub struct ChangeOwnedPipeline;

impl Route for ChangeOwnedPipeline {
  const METHOD: Method = Method::PUT;
  const PATH: &'static str = "/owned-pipelines/{owner}/{name}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: PipelineChange = asked(&mut call).await?;
    let (owner, name) = (path_owner(&call)?, path_name(&call)?);
    let stored = own_name(&call.ground().db, &owner, &name).await?;
    let record = saved(call.ground(), &written_by(&call), &stored, &ask.node, &ask.edge).await?;

    Ok(answer(StatusCode::OK, serde_json::to_value(record).map_err(Refused::failed)?))
  }
}

agency_server::moved!(ChangeOwnedPipeline {
  id: "changeOwnedPipelinesByOwnerByName",
  tag: "pipelines",
  summary: "Write the next version of a pipeline of the owner's own; a shared one is not reached.",
  params: [OWNER_IN_PATH, PIPELINE_NAME_IN_PATH],
  body: PipelineChange,
  answers: [200: PipelineRecord],
  codes: ["bad-request", "pipeline-invalid", "no-pipeline", "job-pipeline-unanswered"],
});

/// A pipeline of an owner's own removed: its versions stay.
pub struct DeleteOwnedPipeline;

impl Route for DeleteOwnedPipeline {
  const METHOD: Method = Method::DELETE;
  const PATH: &'static str = "/owned-pipelines/{owner}/{name}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let (owner, name) = (path_owner(&call)?, path_name(&call)?);
    let db = &call.ground().db;
    let stored = own_name(db, &owner, &name).await?;

    if pipeline_store::owner_default(db, &owner).await?.as_deref() == Some(stored.as_str()) {
      return Err(conflict(
        "default-pipeline",
        format!("pipeline {name} is the owner's default; another is named before it is removed"),
      ));
    }

    if pipeline_store::in_use(db, &stored).await? {
      return Err(conflict(
        "pipeline-in-use",
        format!("a job that has not ended runs on pipeline {name}; it is removed once that job has ended"),
      ));
    }

    if !pipeline_store::remove(db, &stored).await? {
      return Err(missing(&name));
    }

    pipeline_graph::remove(call.ground(), &stored).await.map_err(Refused::failed)?;

    Ok(answer(StatusCode::NO_CONTENT, Value::Null))
  }
}

agency_server::moved!(DeleteOwnedPipeline {
  id: "deleteOwnedPipelinesByOwnerByName",
  tag: "pipelines",
  summary: "Remove a pipeline of the owner's own; a shared one is not reached. Refused for the owner's default and for one an unfinished job runs on.",
  params: [OWNER_IN_PATH, PIPELINE_NAME_IN_PATH],
  answers: [204],
  codes: [
    "bad-request",
    "no-pipeline",
    "default-pipeline",
    "pipeline-in-use",
    "job-pipeline-unanswered"
  ],
});
