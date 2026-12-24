//! The units agency calls under its own key while the deployment's units go live one after another
//! (docs/api.md, 「Calls agency makes」): a unit still on its old release refuses the key 401 or 403, and the call is
//! made once more under the old token the deployment names for it. Each distinct path to a unit is run against a
//! stand-in that writes down the bearer of every request: the receiver's notices and handoffs, the job service's
//! reads, lease holds and filings, and the arbiter's master. The published clients of the node service, the brain and
//! the gate stand in `peers`.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Duration;

use agency_jobs::control::item_filings::filing_credential;
use agency_jobs::job_leases::hold_launch;
use agency_server::Service;
use agency_server::config::Config;
use agency_server::control::registry::card_master;
use agency_server::handoff::{Asking, Cause, Handed, ask, tell};
use agency_server::outbox::Receiver;
use agency_server::queue::orderer::JobService;
use agency_server::verbs::node_service;
use agency_server::watches::pull_requests::{Delivered, Holder, PullRequest, act};
use deepseek_top_up_tool::MailService;
use harness_machine::card_master::{Master, MasterAddress};
use serde_json::json;

use crate::support::bearers::{Callee, KEY, OLD, carrying, data_root_with_key};
use crate::support::binary;
use crate::support::scratch::Scratch;

// The settings of a deployment whose receiver and job service stand at `address`, naming the old token for each
// beside the key of the data root.
fn settings(address: &str, root: &Path, old: bool) -> BTreeMap<String, String> {
  let mut vars = BTreeMap::from([
    ("BMO_RECEIVER_URL".to_owned(), address.to_owned()),
    ("BMO_JOB_URL".to_owned(), address.to_owned()),
    ("BMO_DATA_DIR".to_owned(), root.to_string_lossy().into_owned()),
  ]);

  if old {
    vars.insert("BMO_RECEIVER_TOKEN".to_owned(), OLD.to_owned());
    vars.insert("BMO_JOB_TOKEN".to_owned(), OLD.to_owned());
  }

  vars
}

fn asking() -> Asking<'static> {
  Asking {
    reason: "the reason",
    room: Some(-5),
    cause: Cause::Other,
    clean: false,
    by: None,
  }
}

#[tokio::test]
async fn the_receiver_s_reads_and_kept_lines_are_asked_again_under_the_old_token_where_it_refuses_the_key()
{
  let root = data_root_with_key();

  for refusal in [401, 403] {
    let callee = Callee::old(refusal).await;
    let receiver = Receiver::of(&settings(&callee.address, root.path(), true)).unwrap();

    assert_eq!(receiver.private_room(3).await.unwrap(), Some(5));
    assert_eq!(callee.bearers(), carrying(&[KEY, OLD]));

    receiver.keep_line("agent-a", &json!({ "text": "a line" })).await.unwrap();
    assert_eq!(callee.bearers(), carrying(&[KEY, OLD, KEY, OLD]));

    let kept = callee.heard();

    assert_eq!(kept[3].body, kept[2].body, "the second try carries the body of the first");
  }

  let new = Callee::new().await;
  let receiver = Receiver::of(&settings(&new.address, root.path(), true)).unwrap();

  receiver.private_room(3).await.unwrap();
  assert_eq!(new.bearers(), carrying(&[KEY]), "a unit that takes the key is asked once");
}

#[tokio::test]
async fn a_handoff_told_or_asked_is_sent_again_under_the_old_token_instead_of_being_lost() {
  let root = data_root_with_key();
  let callee = Callee::old(401).await;
  let vars = settings(&callee.address, root.path(), true);

  tell(&vars, "agent-a", asking()).await;

  assert_eq!(callee.bearers(), carrying(&[KEY, OLD]), "the one-shot tell is made again once");
  assert_eq!(callee.heard()[1].body["ask"], json!(false));

  let handed = ask(&vars, "agent-a", asking(), Duration::from_millis(1)).await;

  assert_eq!(
    handed,
    Handed::Written {
      path: "/handoffs/agent.md".to_owned(),
      size: 3
    }
  );
  assert_eq!(callee.bearers(), carrying(&[KEY, OLD, KEY, OLD]));
}

#[tokio::test]
async fn a_receiver_refusing_both_keeps_its_refusal_and_one_naming_no_old_token_is_asked_once() {
  let root = data_root_with_key();
  let refusing = Callee::accepting(&[], 403).await;
  let handed = ask(
    &settings(&refusing.address, root.path(), true),
    "agent-a",
    asking(),
    Duration::from_millis(1),
  )
  .await;

  assert_eq!(handed, Handed::Failed("the receiver answered 403".to_owned()));
  assert_eq!(
    refusing.bearers(),
    carrying(&[KEY, OLD]),
    "the refusal stands after two tries, never three"
  );

  let old_only = Callee::old(401).await;
  let handed = ask(
    &settings(&old_only.address, root.path(), false),
    "agent-a",
    asking(),
    Duration::from_millis(1),
  )
  .await;

  assert_eq!(handed, Handed::Failed("the receiver answered 401".to_owned()));
  assert_eq!(old_only.bearers(), carrying(&[KEY]), "with no old token named there is one try");
}

#[tokio::test]
async fn with_no_key_the_deployment_s_token_is_the_one_credential_and_is_tried_once() {
  let bare = tempfile::tempdir().unwrap();
  let callee = Callee::new().await;
  let receiver = Receiver::of(&settings(&callee.address, bare.path(), true)).unwrap();

  assert!(
    receiver.private_room(3).await.is_err(),
    "the old token alone is refused by a unit that takes keys"
  );
  assert_eq!(callee.bearers(), carrying(&[OLD]));
}

#[tokio::test]
async fn the_job_service_is_asked_again_under_the_old_token_by_every_call_it_is_reached_with() {
  let root = data_root_with_key();
  let callee = Callee::old(401).await;
  let vars = settings(&callee.address, root.path(), true);
  let service = JobService::of(&vars).unwrap();

  // A read and a merge, the two paths the orderer's calls take.
  assert!(service.item(5).await.unwrap().is_some());
  service.merge_labels(&[5], &[("wait-reason", Some("review"))]).await.unwrap();
  assert_eq!(callee.bearers(), carrying(&[KEY, OLD, KEY, OLD]));

  // The lease hold of a launch.
  hold_launch(&vars, 1, 7, None, &agency_jobs::pipeline_graph::default()).await;
  assert_eq!(callee.bearers().len(), 6);
  assert_eq!(&callee.bearers()[4..], carrying(&[KEY, OLD]).as_slice());
  assert_eq!(callee.heard()[5].path, "/leases/7");
  assert_eq!(callee.heard()[4].body, callee.heard()[5].body);

  // The supervisors' caller asks under the key, with the supervisors' own token behind it and never the shared one.
  let mut chat = vars.clone();

  chat.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "supervisors-token".to_owned());

  let supervisor = JobService::of_supervisor(&chat).unwrap();

  assert!(supervisor.item(5).await.is_err());
  assert_eq!(&callee.bearers()[6..], carrying(&[KEY, "supervisors-token"]).as_slice());

  let new = Callee::new().await;

  chat.insert("BMO_JOB_URL".to_owned(), new.address.clone());

  assert!(JobService::of_supervisor(&chat).unwrap().item(5).await.unwrap().is_some());
  assert_eq!(new.bearers(), carrying(&[KEY]));
}

#[tokio::test]
async fn a_pull_request_filed_from_a_delivery_is_sent_again_under_the_old_token() {
  let root = data_root_with_key();
  let callee = Callee::old(403).await;
  let vars = settings(&callee.address, root.path(), true);
  let holder = Holder {
    repository: "base-ui".to_owned(),
    ..Holder::default()
  };
  let held = BTreeMap::from([("org/base-ui".to_owned(), holder)]);
  let request = PullRequest {
    url: "https://github.com/org/base-ui/pull/7".into(),
    repository: "org/base-ui".into(),
    number: 7,
    title: "Document the theme tokens".into(),
    head: Some("abc123".into()),
    author: "MEMBER".into(),
    head_repository: Some("org/base-ui".into()),
  };

  act(&vars, &held, &Delivered::Open(request)).await.unwrap();

  let heard = callee.heard();
  let filed: Vec<_> = heard.iter().filter(|call| call.method == "POST").collect();

  assert_eq!(filed.len(), 2, "the filing was sent twice: {heard:?}");
  assert_eq!(filed[0].bearer.as_deref(), Some(KEY));
  assert_eq!(filed[1].bearer.as_deref(), Some(OLD));
  assert_eq!(filed[0].body, filed[1].body);
  assert_eq!(
    heard.last().unwrap().bearer.as_deref(),
    Some(OLD),
    "the filing's answer is the old token's"
  );
}

#[tokio::test]
async fn the_arbiter_s_master_is_asked_again_under_the_old_token_by_every_call() {
  let old = Callee::old(401).await;
  let master = Master::new(
    MasterAddress {
      url: old.address.parse().unwrap(),
      token: Some(OLD.to_owned()),
      old_token: None,
    }
    .under_key(KEY),
  );

  assert!(master.demands().await.unwrap().is_empty());
  master.give_back(3).await.unwrap();
  assert_eq!(old.bearers(), carrying(&[KEY, OLD, KEY, OLD]));

  let new = Callee::new().await;
  let master = Master::new(
    MasterAddress {
      url: new.address.parse().unwrap(),
      token: Some(OLD.to_owned()),
      old_token: None,
    }
    .under_key(KEY),
  );

  master.demands().await.unwrap();
  assert_eq!(new.bearers(), carrying(&[KEY]));

  let refusing = Callee::accepting(&[], 403).await;
  let master = Master::new(
    MasterAddress {
      url: refusing.address.parse().unwrap(),
      token: Some(OLD.to_owned()),
      old_token: None,
    }
    .under_key(KEY),
  );

  assert!(master.demands().await.is_err());
  assert_eq!(refusing.bearers(), carrying(&[KEY, OLD]), "the refusal stands after two tries");

  // A master the deployment names no token for takes the key alone, and has none to fall back to.
  let bare = Callee::old(401).await;
  let master = Master::new(
    MasterAddress {
      url: bare.address.parse().unwrap(),
      token: None,
      old_token: None,
    }
    .under_key(KEY),
  );

  assert!(master.demands().await.is_err());
  assert_eq!(bare.bearers(), carrying(&[KEY]));
}

#[tokio::test]
async fn the_master_a_registration_s_health_reads_is_asked_under_the_key_with_its_token_behind_it() {
  let root = data_root_with_key();
  let callee = Callee::old(401).await;
  let settings = root.path().join("arbiter.env");

  std::fs::write(&settings, format!("CARD_MASTER_TOKEN={OLD}\n")).unwrap();

  let vars = BTreeMap::from([
    ("AGENCY_ARBITER_URL".to_owned(), callee.address.clone()),
    ("AGENCY_ARBITER_TOKEN_FILE".to_owned(), settings.to_string_lossy().into_owned()),
  ]);
  let master = card_master(root.path(), |name| vars.get(name).cloned()).unwrap();

  assert!(master.standing("arena").await.unwrap().is_none());
  assert_eq!(callee.bearers(), carrying(&[KEY, OLD]));
}

#[tokio::test]
async fn an_item_is_filed_under_the_key_with_the_shared_or_the_supervisors_token_behind_it() {
  let root = data_root_with_key();
  let callee = Callee::old(401).await;
  let mut vars = settings(&callee.address, root.path(), true);
  let filing = |credential: credential::Credential| {
    let address = callee.address.clone();

    async move {
      credential
        .send(
          reqwest::Client::new()
            .post(format!("{address}/items"))
            .json(&json!({ "title": "an item" })),
        )
        .await
        .unwrap()
        .status()
        .as_u16()
    }
  };

  assert_eq!(filing(filing_credential(&vars).unwrap()).await, 200);
  assert_eq!(callee.bearers(), carrying(&[KEY, OLD]));

  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "supervisors-token".to_owned());

  assert_eq!(
    filing(filing_credential(&vars).unwrap()).await,
    401,
    "this unit takes the shared token alone"
  );
  assert_eq!(&callee.bearers()[2..], carrying(&[KEY, "supervisors-token"]).as_slice());
}

// A verb of `bmo-agency` as a shell runs it against the server `callee` stands in for, the control token named and
// `run` as the session token of a run where one is given.
async fn verb(callee: &Callee, root: &Path, args: &[&str], run: Option<&str>) {
  let port = callee.address.rsplit(':').next().unwrap();
  let mut command = tokio::process::Command::new(binary::path("bmo-agency"));

  command
    .args(args)
    .env("BMO_DATA_DIR", root)
    .env("AGENCY_CONTROL_PORT", port)
    .env("AGENCY_CONTROL_TOKEN", OLD)
    .env("BMO_RUN_NAME", "a-job")
    .env_remove("BMO_AGENT_PLACE")
    .env_remove("BMO_MCP_TOKEN")
    .envs(run.map(|token| ("BMO_MCP_TOKEN", token)))
    .stdin(std::process::Stdio::null())
    .kill_on_drop(true);
  command.output().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_verb_asks_agency_s_server_under_the_key_with_the_control_token_behind_it() {
  let root = data_root_with_key();

  for args in [&["quiet"][..], &["job", "done", "--live-check", "the list shows"][..]] {
    let old = Callee::old(401).await;

    verb(&old, root.path(), args, None).await;
    assert_eq!(old.bearers(), carrying(&[KEY, OLD]), "{args:?}");

    let new = Callee::new().await;

    verb(&new, root.path(), args, None).await;
    assert_eq!(new.bearers(), carrying(&[KEY]), "{args:?}");
  }

  // A run's session token names its run, so it is sent as it is.
  let callee = Callee::old(401).await;

  verb(&callee, root.path(), &["job", "done", "--live-check", "the list shows"], Some(OLD)).await;
  assert_eq!(callee.bearers(), carrying(&[OLD]));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_mcp_server_s_calls_are_made_under_the_key_with_the_control_token_behind_it() {
  use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

  let root = data_root_with_key();
  let callee = Callee::old(401).await;
  let mut child = tokio::process::Command::new(binary::path("bmo-agency"))
    .args(["mcp", "--url", &callee.address, "--agent", "worker-a"])
    .env("BMO_DATA_DIR", root.path())
    .env("AGENCY_CONTROL_TOKEN", OLD)
    .env_remove("BMO_MCP_TOKEN")
    .stdin(std::process::Stdio::piped())
    .stdout(std::process::Stdio::piped())
    .kill_on_drop(true)
    .spawn()
    .unwrap();
  let mut input = child.stdin.take().unwrap();
  let mut answers = BufReader::new(child.stdout.take().unwrap()).lines();

  for message in [
    json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
      "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "test", "version": "0" } } }),
    json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
      "name": "supervisor_account_list", "arguments": { "supervisor": "worker-a" } } }),
  ] {
    input.write_all(format!("{message}\n").as_bytes()).await.unwrap();
  }

  let answered = tokio::time::timeout(Duration::from_secs(30), async {
    while let Some(line) = answers.next_line().await.unwrap() {
      let answer: serde_json::Value = serde_json::from_str(&line).unwrap();

      if answer["id"] == 2 {
        return answer;
      }
    }

    panic!("the server ended before it answered");
  })
  .await
  .expect("the tool call is answered");

  drop(input);
  child.wait().await.unwrap();
  assert_eq!(callee.bearers(), carrying(&[KEY, OLD]), "{answered}");
}

#[tokio::test]
async fn a_node_verb_s_node_service_read_from_the_settings_file_is_asked_under_the_key() {
  // The verb reads the process environment first, which a deployed machine fills with its own node service's
  // name; a blank value is the verb's word for none, so the test blanks it rather than trusting the runner.
  // SAFETY: the standard library locks the environment around a write.
  unsafe { std::env::set_var(agency_server::peers::node::ADDRESS.url, "") };

  let root = data_root_with_key();
  let callee = Callee::old(401).await;
  let scratch = Scratch::new().await;
  let variables = HashMap::<String, String>::new();
  let service =
    Service::new(scratch.db().clone(), Config::read(|name| variables.get(name).cloned()).unwrap());

  std::fs::write(
    root.path().join("env/agency.env"),
    format!("AGENCY_NODE_URL={}\nAGENCY_NODE_TOKEN={OLD}\n", callee.address),
  )
  .unwrap();

  // What the stand-in answers is no node list; the bearers are what is read here.
  let _ = node_service(root.path(), &service).node_rows().await;

  assert_eq!(callee.bearers(), carrying(&[KEY, OLD]));
}

#[tokio::test]
async fn the_top_up_reads_the_mail_under_the_key_with_the_mail_token_behind_it() {
  let root = data_root_with_key();

  for (callee, asked) in [(Callee::old(401).await, &[KEY, OLD][..]), (Callee::new().await, &[KEY][..])] {
    let mail = MailService::read(root.path(), |name| match name {
      "BMO_MAIL_ADDRESS" => Some(callee.address.clone()),
      "BMO_MAIL_TOKEN" => Some(OLD.to_owned()),
      "BMO_MAIL_OWNER" => Some("1".to_owned()),
      _ => None,
    })
    .unwrap();

    assert_eq!(mail.account_for("owner@example.com").await, None);
    assert_eq!(callee.bearers(), carrying(asked));
  }
}
