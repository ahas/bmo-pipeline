//! The job pipelines' definitions (docs/api.md, 「Pipelines」): listed, defined, read by version, written as a next
//! version, removed, and one named as the default. A definition is checked before it is written, and a refusal names
//! the node or the edge and why; a job keeps the version it began on, so none of this reaches a job under way.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{
  PipelineChange, PipelineCreate, PipelineDefaultChange, PipelineEdge, PipelineList, PipelineNode,
  PipelineRecord, PipelineSummary, PipelineVersion,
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

// The path's name, read as a pipeline's.
fn path_name(call: &Call) -> Result<String, Refused> {
  call.param("name").map(str::to_owned).ok_or_else(|| bad("the path names a pipeline"))
}

// The nodes and the edges of a call as the policy's types: the two share their field names, so the one is read
// through the other's JSON.
fn definition(nodes: &[PipelineNode], edges: &[PipelineEdge]) -> Result<(Vec<Node>, Vec<Edge>), Refused> {
  let converted = |value: Result<Value, serde_json::Error>| value.map_err(|why| invalid(why));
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

async fn record(db: &sea_orm::DatabaseConnection, pipeline: &Pipeline) -> Result<PipelineRecord, Refused> {
  let default = pipeline_store::default_name(db).await?;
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
    default: default == pipeline.name,
    name: pipeline.name.clone(),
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
    Refused::failed(format!("pipeline {name} version {version} was written and is not read"))
  })?;

  node_agents::declare(ground, &pipeline).await.map_err(Refused::failed)?;
  record(db, &pipeline).await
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
      .map(|held| PipelineSummary {
        default: held.name == default,
        name: held.name,
        version: held.latest.version,
        written_by: held.latest.written_by,
        written_at: held.latest.written_at,
      })
      .collect();
    let listed = PipelineList { default, pipelines };

    Ok(answer(StatusCode::OK, serde_json::to_value(listed).map_err(Refused::failed)?))
  }
}

agency_server::moved!(ListPipelines);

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

agency_server::moved!(CreatePipeline);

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
        Some(version) => Refused::new(
          StatusCode::NOT_FOUND,
          format!("no pipeline {name} stands, or it has no version {version}"),
        )
        .with_code("no-pipeline"),
        None => missing(&name),
      });
    };

    Ok(answer(
      StatusCode::OK,
      serde_json::to_value(record(db, &pipeline).await?).map_err(Refused::failed)?,
    ))
  }
}

agency_server::moved!(ReadPipeline);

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

agency_server::moved!(ChangePipeline);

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

agency_server::moved!(DeletePipeline);

/// The pipeline a job runs where its item names none.
pub struct PutPipelineDefault;

impl Route for PutPipelineDefault {
  const METHOD: Method = Method::PUT;
  const PATH: &'static str = "/pipeline-default";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: PipelineDefaultChange = asked(&mut call).await?;
    let db = &call.ground().db;

    if pipeline_store::current(db, &ask.name).await?.is_none() {
      return Err(missing(&ask.name));
    }

    pipeline_store::set_default(db, &ask.name).await?;

    Ok(answer(StatusCode::OK, serde_json::to_value(ask).map_err(Refused::failed)?))
  }
}

agency_server::moved!(PutPipelineDefault);
