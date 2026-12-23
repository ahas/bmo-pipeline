use super::standing::Open;
use agency_server::outbox::Receiver;
use agency_server::queue::orderer::Orderer;
use agency_server::role_agents::RoleAgent;
use sea_orm::DatabaseConnection;
use tool_call::account_service::AccountService;

/// Whom a seat or an item belongs to, which is whom a notice of it is told (docs/agent-control.md, 「Whom a notice
/// is for」).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Belongs {
  /// A seat or an item of no project: its owning account's, the platform owner's where it names none.
  Account(Option<i64>),
  /// A seat or an item of a project, by its place `project-<id>`, whoever owns it.
  Project(String),
}

impl Belongs {
  pub fn of_agent(agent: &RoleAgent) -> Self {
    Self::of(agent.counted_place(), agent.owner_account)
  }

  pub fn of_item(item: &Open) -> Self {
    Self::of(&item.queue, item.account)
  }

  fn of(place: &str, account: Option<i64>) -> Self {
    match place.starts_with("project-") {
      true => Self::Project(place.to_owned()),
      false => Self::Account(account),
    }
  }

  /// What the keys of its notices and rows name it by.
  pub fn key(&self) -> String {
    match self {
      Self::Account(Some(account)) => format!("account-{account}"),
      Self::Account(None) => "platform".to_owned(),
      Self::Project(place) => place.clone(),
    }
  }

  /// Whom it is told, none where there is nobody to tell. A project's record is read for `account`, else for the
  /// first of `seats` in the project that an account owns.
  pub async fn orderer(
    &self,
    db: &DatabaseConnection,
    receiver: &Receiver,
    accounts: &AccountService,
    account: Option<i64>,
    seats: &[RoleAgent],
  ) -> Result<Option<Orderer>, String> {
    match self {
      Self::Account(Some(owner)) => Orderer::of_account(db, receiver, *owner).await,
      Self::Account(None) => Ok(Some(Orderer::default())),
      Self::Project(place) => {
        let reader = account.or_else(|| {
          seats
            .iter()
            .filter(|seat| seat.counted_place() == place)
            .find_map(|seat| seat.owner_account)
        });

        match reader {
          Some(reader) => Orderer::of_project(accounts, receiver, place, reader).await,
          None => Ok(None),
        }
      }
    }
  }
}
