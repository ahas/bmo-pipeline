//! The agent a pipeline's node names (docs/job-review.md, 「Stages」): a reference, which agency resolves as it does
//! an item's `agent=` label, or a declaration the node holds itself. A declaration is registered with agency as
//! the pipeline's own (`declaredBy` `pipeline`, docs/api.md, 「declarations」), and the run of a node that declares
//! one goes out on the seat given of it for the launch's account, so the seat, the quota and the road are those of
//! any seat. In agency's own process each call is made there; a pipeline standing apart asks agency over its routes.

use crate::pipeline_store::bare;
use agency_server::control::declarations;
use agency_server::places::Ground;
use agency_server::role_agents;
use bmo_agency_client::{
  AgencyClient, ClientFailure, DeclarationAsk, DeclarationSeatAsk, ListDeclarationsQuery, RoleAgentChange,
};
use policy::job_review::{Node, NodeAgent, Pipeline};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// What the pipeline's declarations are marked `declaredBy`.
pub const SERVICE: &str = "pipeline";

// The most characters an agent's label takes.
const LABEL_MOST: usize = 64;

fn digest(text: &str, length: usize) -> String {
  format!("{:x}", Sha256::digest(text.as_bytes())).chars().take(length).collect()
}

/// What every declaration of the pipeline `pipeline` is named from, so that its rows are found among the pipeline's.
pub fn name_prefix(pipeline: &str) -> String {
  format!("p{}-", digest(pipeline, 8))
}

/// The name of the declaration of `node` in the pipeline `pipeline`: it stays while the node's definition changes,
/// so the same declaration is updated, and changes with the node's role, which a declaration's role cannot.
pub fn declaration_name(pipeline: &str, node: &Node) -> String {
  format!("{}{}", name_prefix(pipeline), digest(&format!("{}\n{}", node.key, node.agent), 6))
}

fn failed(what: &str, why: impl std::fmt::Display) -> String {
  format!("{what}: {why}")
}

fn not_found(failure: &ClientFailure) -> bool {
  matches!(failure, ClientFailure::Answered { status: 404, .. })
}

fn label(pipeline: &str, node: &Node) -> String {
  format!("{pipeline} / {}", node.name).chars().take(LABEL_MOST).collect()
}

// The fields a declaration of `agent` is made or changed by.
fn fields(label: &str, agent: &NodeAgent) -> Value {
  json!({
    "label": label,
    "prompt": agent.prompt,
    "provider": agent.provider,
    "model": agent.model,
    "effort": agent.effort,
  })
}

fn change_of(label: &str, agent: &NodeAgent) -> RoleAgentChange {
  RoleAgentChange {
    label: Some(Some(label.to_owned())),
    prompt: Some(Some(agent.prompt.clone())),
    provider: Some(Some(agent.provider.clone())),
    model: Some(Some(agent.model.clone())),
    effort: Some(agent.effort.clone()),
    ..RoleAgentChange::default()
  }
}

// The pipeline's declarations standing now, by name.
async fn standing(ground: &Ground) -> Result<Vec<String>, String> {
  match crate::agency::apart() {
    Some(agency) => {
      let query = ListDeclarationsQuery {
        declared_by: Some(SERVICE.to_owned()),
        ..ListDeclarationsQuery::default()
      };

      agency
        .list_declarations(&query)
        .await
        .map(|list| list.items.into_iter().map(|row| row.name).collect())
        .map_err(|why| failed("the pipeline's declarations were not read", why))
    }
    None => role_agents::service_declarations(&ground.db, SERVICE)
      .await
      .map(|rows| rows.into_iter().map(|row| row.name).collect())
      .map_err(|why| failed("the pipeline's declarations were not read", why)),
  }
}

// `node`'s declaration made under `name`, or changed where one stands under it.
async fn put(
  ground: &Ground,
  name: &str,
  label: &str,
  node: &Node,
  agent: &NodeAgent,
) -> Result<(), String> {
  let what = format!("the declaration {name} of node {} was not made", node.key);

  match crate::agency::apart() {
    Some(agency) => put_over(agency, name, label, node, agent).await.map_err(|why| failed(&what, why)),
    None => {
      let held = role_agents::named(&ground.db, name)
        .await
        .map_err(|why| failed(&what, why))?
        .filter(|row| row.declared && row.declared_by.as_deref() == Some(SERVICE));

      match held {
        Some(held) => {
          declarations::change_declaration(ground, held, &fields(label, agent))
            .await
            .map_err(|refused| failed(&what, refused.error))?;
        }
        None => {
          let mut body = fields(label, agent);

          body["name"] = json!(name);
          body["role"] = json!(node.agent);
          declarations::declare_service(ground, &json!(SERVICE), &body)
            .await
            .map_err(|refused| failed(&what, refused.error))?;
        }
      }

      Ok(())
    }
  }
}

async fn put_over(
  agency: &AgencyClient,
  name: &str,
  label: &str,
  node: &Node,
  agent: &NodeAgent,
) -> Result<(), ClientFailure> {
  match agency.change_declaration(name, &change_of(label, agent)).await {
    Ok(_) => Ok(()),
    Err(failure) if not_found(&failure) => {
      let ask = DeclarationAsk {
        unit: None,
        role: node.agent.clone(),
        declared_by: Some(SERVICE.to_owned()),
        name: Some(name.to_owned()),
        fields: change_of(label, agent),
      };

      agency.create_declaration(&ask).await.map(|_| ())
    }
    Err(failure) => Err(failure),
  }
}

// The declaration `name` removed with every seat given of it.
async fn clear(ground: &Ground, name: &str) -> Result<(), String> {
  let what = format!("the declaration {name} was not removed");

  match crate::agency::apart() {
    Some(agency) => match agency.remove_declaration(name).await {
      Err(failure) if !not_found(&failure) => Err(failed(&what, failure)),
      _ => Ok(()),
    },
    None => declarations::remove_service(ground, name)
      .await
      .map_err(|refused| failed(&what, refused.error)),
  }
}

// Every declaration of `names` removed that can be, and why the others were not.
async fn clear_all(ground: &Ground, names: &[String]) -> Result<(), String> {
  let mut refused = Vec::new();

  for name in names {
    if let Err(why) = clear(ground, name).await {
      refused.push(why);
    }
  }

  if refused.is_empty() { Ok(()) } else { Err(refused.join("; ")) }
}

/// Registers the declaration of each node of `pipeline` that declares an agent, and removes the pipeline's
/// declarations that no node declares now. A node whose definition changed keeps its declaration's name, so the
/// declaration and the seats given of it are changed; one whose role changed has a new name, and the old one is
/// removed with its seats.
pub async fn declare(ground: &Ground, pipeline: &Pipeline) -> Result<(), String> {
  let mut kept = Vec::new();

  for node in &pipeline.node {
    let Some(agent) = &node.declare else { continue };
    let name = declaration_name(&pipeline.name, node);

    put(ground, &name, &label(bare(&pipeline.name), node), node, agent).await?;
    kept.push(name);
  }

  let prefix = name_prefix(&pipeline.name);
  let stale: Vec<String> = standing(ground)
    .await?
    .into_iter()
    .filter(|name| name.starts_with(&prefix) && !kept.contains(name))
    .collect();

  clear_all(ground, &stale).await
}

/// Removes every declaration of the pipeline named `pipeline`, with the seats given of them.
pub async fn withdraw(ground: &Ground, pipeline: &str) -> Result<(), String> {
  let prefix = name_prefix(pipeline);
  let named: Vec<String> =
    standing(ground).await?.into_iter().filter(|name| name.starts_with(&prefix)).collect();

  clear_all(ground, &named).await
}

/// The key or label of the agent the node of the pipeline `pipeline` runs on for `account`: the reference the node
/// names, the seat given of the declaration it holds, or none for a node that takes its role's own.
pub async fn seat_of(
  ground: &Ground,
  pipeline: &str,
  node: &Node,
  account: Option<i64>,
) -> Result<Option<String>, String> {
  if node.declare.is_none() {
    return Ok(node.seat.clone());
  }

  let name = declaration_name(pipeline, node);
  let what = format!("the seat of the declaration {name} was not given");

  match crate::agency::apart() {
    Some(agency) => {
      let ask = DeclarationSeatAsk {
        owner_account: account,
      };

      agency
        .declaration_seat(&name, &ask)
        .await
        .map(|seat| Some(seat.name))
        .map_err(|why| failed(&what, why))
    }
    None => declarations::service_seat(ground, &name, account)
      .await
      .map(|(seat, _)| Some(seat.name))
      .map_err(|refused| failed(&what, refused.error)),
  }
}
