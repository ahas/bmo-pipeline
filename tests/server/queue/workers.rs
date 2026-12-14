//! The checkouts jobs work in, as the repositories hold them (docs/worker-slots.md): each repository's base
//! followed by the support checkouts its launches recorded and the checkouts it keeps on the nodes, none beside
//! them, a checkout read back to its repository, and a name a caller gives read as it stands now, an earlier one
//! by its rename (docs/api.md, 「assignments and jobs」).

use agency_jobs::control::loans::candidates;
use agency_server::queue::workers::{Worker, repository_of, standing_name_by, support_name, workers};
use agency_server::repositories::renamed;

use crate::support::scratch::Scratch;

#[tokio::test]
async fn a_repositorys_recorded_support_checkouts_follow_its_base_and_its_node_checkouts_follow_them() {
  let scratch = Scratch::new().await;

  scratch
    .run(
      r#"INSERT INTO "repositories" ("name", "label", "path", "created_at", "updated_at")
         VALUES ('infra', 'Infra', '/repos/infra', 0, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "support_checkouts" ("repository", "slot", "made_at") VALUES ('infra', 2, 0), ('infra', 3, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "repository_node_checkouts" ("repository", "node", "path", "created_at")
         VALUES ('infra', 'n1', '/remote/infra', 0)"#,
      vec![],
    )
    .await;

  let listed = workers(scratch.db()).await.unwrap();
  let names: Vec<&str> = listed.iter().map(|worker| worker.name.as_str()).collect();

  assert_eq!(names, ["infra", &support_name("infra", 2), &support_name("infra", 3), "infra@n1"]);
  assert_eq!(listed[1].cwd, "/repos/infra-w2");
  assert_eq!(listed[1].support_of.as_deref(), Some("infra"));
  assert_eq!(listed[3].node.as_deref(), Some("n1"));
  assert!(listed[3].is_node_checkout());

  for checkout in ["infra", "infra-w3", "infra@n1"] {
    let repository = repository_of(scratch.db(), checkout).await.unwrap().unwrap();

    assert_eq!(repository.name, "infra", "{checkout} is a checkout of infra");
  }
}

fn checkout(name: &str, support_of: Option<&str>, node: Option<&str>) -> Worker {
  Worker {
    name: name.to_owned(),
    label: name.to_owned(),
    cwd: format!("/work/{name}"),
    support_of: support_of.map(str::to_owned),
    support_slot: support_of.map(|_| 2),
    node: node.map(str::to_owned),
    umbrella: false,
  }
}

#[test]
fn a_borrow_takes_a_support_checkout_never_a_base_here_and_only_on_its_own_machine() {
  let known = [
    checkout("other", None, None),
    checkout("other-w2", Some("other"), None),
    checkout("other-n1", Some("other"), Some("n1")),
    checkout("elsewhere", None, None),
  ];
  let names = |node: Option<&str>| -> Vec<String> {
    candidates(&known, "other", node).iter().map(|checkout| checkout.name.clone()).collect()
  };

  assert_eq!(names(None), ["other-w2"]);
  assert_eq!(names(Some("n1")), ["other-n1"]);
  assert!(candidates(&known, "nobody", None).is_empty());
}

#[test]
fn a_name_given_is_taken_as_it_stands_now_and_an_earlier_one_as_its_rename() {
  let known = [checkout("core", None, None), checkout("core-w2", Some("core"), None)];
  let core_was_infra = |name: &str| renamed("infra", "core", name);
  let standing = |name: &str| standing_name_by(&known, name, core_was_infra);

  assert_eq!(standing("core"), "core");
  assert_eq!(standing("core-w2"), "core-w2");
  assert_eq!(standing("infra"), "core");
  assert_eq!(standing("infra-w2"), "core-w2");
  assert_eq!(
    standing("infra-w9"),
    "infra-w9",
    "a rename to no standing checkout leaves the name as given"
  );
  assert_eq!(standing("nobody"), "nobody");

  let infra_back = [checkout("infra", None, None), checkout("core", None, None)];

  assert_eq!(
    standing_name_by(&infra_back, "infra", core_was_infra),
    "infra",
    "a name that stands again is taken as itself"
  );
}
