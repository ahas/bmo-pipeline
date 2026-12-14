//! Work under the accounts' boundaries (docs/api.md, 「Who a caller acts for」).

use serde_json::{Value, json};

use crate::support::access::{granted, rows, send};
use crate::support::scratch::Scratch;

// Work stands on a repository only where its holder's account owns it or the relations let it: work of no account
// stands on none, and a repository no one owns takes no work, its supervisor of no account's included
// (docs/api.md, 「A repository takes the work of its own side alone」).
#[tokio::test]
async fn work_stands_only_on_a_repository_of_its_holder_s_side() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (port, _stub) = granted(&scratch, home.path()).await;

  rows(&scratch, home.path()).await;

  let assign = |id: i64, holder: &str, assignee: &str| json!({ "itemId": id, "holderName": holder, "assigneeName": assignee, "item": { "title": "t", "labels": {} } });
  let ask = |body: Value| send(port, reqwest::Method::POST, "/assignments", None, None, body);

  for (id, holder, repository) in [
    (71, "sup-eight", "repo-seven"),
    (72, "sup-seven", "repo-platform"),
    (73, "sup-platform", "repo-seven"),
    (74, "worker-eight", "repo-seven"),
    (76, "sup-platform", "repo-platform"),
  ] {
    let (status, answer) = ask(assign(id, holder, repository)).await;

    assert_eq!(
      (status, &answer["code"]),
      (403, &json!("foreign-repository")),
      "{holder} on {repository}: {answer}"
    );
  }

  let (status, own) = ask(assign(75, "sup-seven", "repo-seven")).await;

  assert_eq!(status, 201, "{own}");

  // A launch lending another account's repository beside its own is refused, nothing written.
  let item =
    json!({ "title": "t", "labels": { "agent": "worker-seven", "repositories": "repo-seven,repo-eight" } });
  let (status, answer) = send(
    port,
    reqwest::Method::POST,
    "/jobs",
    None,
    None,
    json!({ "assignmentId": own["id"], "itemId": 75, "leaseId": 1, "holderName": "sup-seven", "item": item }),
  )
  .await;

  assert_eq!((status, &answer["code"]), (403, &json!("foreign-repository")), "{answer}");
  assert_eq!(scratch.count(r#"SELECT COUNT(*) FROM "jobs""#, vec![]).await, 0);

  // A supervisor carrying a turn files no item on another account's repository.
  agency_server::turn_marks::carrying(
    "sup-eight",
    "run-foreign",
    agency_server::turn_marks::Mark {
      chat_id: -8,
      privileged: true,
      answers: Vec::new(),
    },
  );

  let filing = |repository: &str| json!({ "agentName": "sup-eight", "title": "t", "goal": "b", "queueName": "todo", "repository": repository });
  let (status, answer) =
    send(port, reqwest::Method::POST, "/item-filings", None, None, filing("repo-seven")).await;

  assert_eq!((status, &answer["code"]), (403, &json!("foreign-repository")), "{answer}");

  let (status, answer) =
    send(port, reqwest::Method::POST, "/item-filings", None, None, filing("repo-eight")).await;

  assert_ne!(
    answer["code"], "foreign-repository",
    "its own repository passes the check: {status} {answer}"
  );

  agency_server::turn_marks::ended("sup-eight", "run-foreign");
}
