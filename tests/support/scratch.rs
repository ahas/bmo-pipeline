//! An empty store of a test's own as a database of its own: the store migrated once per test binary into a
//! template database, and each test handed a copy of it, which the server makes in a fraction of the time a
//! migration takes. A copy is dropped when its test is done, and the test fails if it cannot be. Before a
//! binary makes its first database, the templates and copies a binary that is gone left behind are dropped.
//!
//! Every binary on the server stands apart from every other by a claim: a key it holds as a session-level
//! advisory lock on a connection of its own for as long as it lives, taken only where no living binary holds
//! it. Its databases carry that key in their names, so no two binaries name a database alike, whatever their
//! process ids, and a binary's databases are left alone exactly while the server sees its claim held. A
//! process id cannot say that: two binaries in two process namespaces, or on two machines, against one server
//! can carry the same id, and one's sweep reads the other's id against a process table that is not the
//! other's.

use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};

use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement, Value};
use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::{Connection as _, Executor};

/// What a template's name begins with, followed by the binary's claim and a count.
const TEMPLATE: &str = "agency_rs_tmpl_";
/// What a copy's name begins with, followed by the binary's claim and a count.
pub const COPY: &str = "agency_rs_copy_";
/// What a claim is written as in a name: this mark and its key in eight hexadecimal digits. A name whose first
/// part is digits alone carries the process id of a binary from before claims, read by the process table.
const CLAIM_MARK: char = 'x';
/// The first key of every claim's advisory lock, the harness's own class of locks on the server; the second
/// is the claim.
pub const CLAIM_CLASS: i32 = 0x6172_7363;
/// How many keys a binary tries before it gives up finding one no living binary holds.
const CLAIM_ATTEMPTS: usize = 16;
/// How many names a binary tries for a new database before it gives up finding one that does not stand.
const CREATE_ATTEMPTS: usize = 8;
/// The server's SQLSTATE for a database whose name already stands.
const DUPLICATE_DATABASE: &str = "42P04";
/// How many times a drop ends the database's sessions and tries again before it gives up.
const DROP_ATTEMPTS: usize = 3;

static COPIES: AtomicU32 = AtomicU32::new(0);
static CLAIM: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
static SWEPT: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
static MADE: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();

/// The suite's PostgreSQL server: the one the run names, and the testbed's own test server where it names none.
/// Panics where neither is there.
pub fn test_address() -> String {
  if let Ok(named) = std::env::var("BMO_TEST_POSTGRES")
    && !named.is_empty()
  {
    return named;
  }

  let directory = std::env::home_dir()
    .expect("a home directory")
    .join(".local/state/bmo-test-postgres/socket");
  let socket = directory.join(".s.PGSQL.5432");

  assert!(
    socket.exists(),
    "no test PostgreSQL server: {} is missing. Running the tests through bmo-testbed stands the server up, \
     or BMO_TEST_POSTGRES names another one.",
    socket.display()
  );

  format!("postgres:///bmo_test?host={}", directory.display())
}

/// The test server's address with another database in place of its own.
pub fn address_of(database: &str) -> String {
  let address = test_address();
  let named = PgConnectOptions::from_str(&address)
    .unwrap()
    .get_database()
    .unwrap_or("bmo_test")
    .to_owned();
  let (base, query) = address
    .split_once('?')
    .map_or((address.as_str(), None), |(base, query)| (base, Some(query)));
  let base = base.strip_suffix(&named).unwrap_or(base);

  match query {
    Some(query) => format!("{base}{database}?{query}"),
    None => format!("{base}{database}"),
  }
}

/// A connection to the test server's own `postgres` database, where databases are made and dropped.
pub async fn server() -> Result<PgConnection, sqlx::Error> {
  PgConnection::connect_with(&PgConnectOptions::from_str(&address_of("postgres"))?).await
}

/// The databases a dead process of this harness left behind dropped, once per binary and before it makes
/// any of its own.
async fn swept() {
  SWEPT.get_or_init(sweep).await;
}

/// This binary's claim, taken the first time it is asked: a key no living binary of this harness holds on the
/// test server, held from then on by a connection of its own on a thread of its own until the process ends, when
/// the server lets it go with the connection. The thread outlives every test's runtime, which a connection made
/// on one of them would not.
pub fn claim() -> u32 {
  *CLAIM.get_or_init(|| {
    // Asked on this thread, so that a missing server fails the test with its own reason.
    test_address();

    let (taken, told) = std::sync::mpsc::channel();

    std::thread::spawn(move || {
      let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

      runtime.block_on(async move {
        let mut holder = match server().await {
          Ok(holder) => holder,
          Err(error) => {
            let _ = taken.send(Err(format!("the claim reaches no test server: {error}")));
            return;
          }
        };

        for _ in 0..CLAIM_ATTEMPTS {
          let key = fresh_key();
          let held = sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1, $2)")
            .bind(CLAIM_CLASS)
            .bind(key as i32)
            .fetch_one(&mut holder)
            .await;

          match held {
            Ok(true) => {
              let _ = taken.send(Ok(key));
              // The connection is the claim: it is held, idle, for as long as the process lives.
              std::future::pending::<()>().await;
            }
            Ok(false) => continue,
            Err(error) => {
              let _ = taken.send(Err(format!("the claim is not taken: {error}")));
              return;
            }
          }
        }

        let _ = taken.send(Err(format!("no free claim in {CLAIM_ATTEMPTS} keys")));
      });
    });

    told
      .recv()
      .expect("the claim's thread ended unanswered")
      .unwrap_or_else(|why| panic!("{why}"))
  })
}

/// A key drawn at random from the operating system's own seed, which the standard hasher takes afresh each time.
fn fresh_key() -> u32 {
  use std::hash::{BuildHasher, Hasher};

  let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();

  hasher.write_u32(std::process::id());

  hasher.finish() as u32
}

/// Drops every template and copy a binary of this harness that is gone left. A database is left alone while any
/// session is on it, while the claim its name carries is held on the server, and, for a name from before claims,
/// while its process runs on this machine; so a run of another checkout against the same server keeps its own,
/// and a name of another repository's harness is never read. A database the sweep cannot drop is named on the
/// error stream and left for the next run.
pub async fn sweep() {
  let mut admin = match server().await {
    Ok(admin) => admin,
    Err(error) => {
      eprintln!("the scratch sweep reaches no test server: {error}");
      return;
    }
  };
  let unattended: Vec<String> = match sqlx::query_scalar(
    "SELECT datname::text FROM pg_database d \
     WHERE NOT EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.datname = d.datname)",
  )
  .fetch_all(&mut admin)
  .await
  {
    Ok(names) => names,
    Err(error) => {
      eprintln!("the scratch sweep lists no databases: {error}");
      Vec::new()
    }
  };

  for name in unattended {
    let gone = match owner_of(&name) {
      None => false,
      Some(Owner::Claim(key)) => match claim_held(&mut admin, key).await {
        Ok(held) => !held,
        Err(error) => {
          eprintln!("the scratch sweep reads no claim of {name}: {error}");
          false
        }
      },
      Some(Owner::Process(id)) => !lives(id),
    };

    if !gone {
      continue;
    }

    if let Err(error) = drop_database(&mut admin, &name).await {
      eprintln!("the scratch sweep leaves {name}: {error}");
    }
  }

  let _ = admin.close().await;
}

/// Whose a template or a copy of this harness is, as its name says.
#[derive(Debug, PartialEq, Eq)]
pub enum Owner {
  /// The binary that holds this claim on the server.
  Claim(u32),
  /// A binary from before claims, by its process id on this machine.
  Process(u32),
}

/// Whose a template's or a copy's name says it is, if the name is one of this harness's: its prefix followed by
/// a claim and a count, or, from before claims, by a process id alone or with a count.
pub fn owner_of(name: &str) -> Option<Owner> {
  let rest = name.strip_prefix(TEMPLATE).or_else(|| name.strip_prefix(COPY))?;
  let (first, count) = rest.split_once('_').unwrap_or((rest, "0"));

  count.parse::<u32>().ok()?;

  match first.strip_prefix(CLAIM_MARK) {
    Some(key) if key.len() == 8 => u32::from_str_radix(key, 16).ok().map(Owner::Claim),
    Some(_) => None,
    None => first.parse().ok().map(Owner::Process),
  }
}

/// The name a database of this binary's takes: `prefix`, the claim and a count of this binary's.
pub fn name_of(prefix: &str, claim: u32, count: u32) -> String {
  format!("{prefix}{CLAIM_MARK}{claim:08x}_{count}")
}

/// Whether a living binary holds claim `key` on the server.
async fn claim_held(admin: &mut PgConnection, key: u32) -> Result<bool, sqlx::Error> {
  sqlx::query_scalar(
    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND classid::bigint = $1 \
     AND objid::bigint = $2 AND objsubid = 2 AND granted)",
  )
  .bind(i64::from(CLAIM_CLASS))
  .bind(i64::from(key))
  .fetch_one(admin)
  .await
}

/// Whether process `id`, other than this one, is running on this machine. Where the process table cannot
/// be read every process counts as alive, so nothing is dropped on a guess.
fn lives(id: u32) -> bool {
  let table = std::path::Path::new("/proc");

  id != std::process::id() && (!table.join("self").exists() || table.join(id.to_string()).exists())
}

// The template this binary's copies are made from, migrated the first time a test asks.
async fn template() -> String {
  MADE
    .get_or_init(|| async {
      let name = created(TEMPLATE, "template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'").await;
      let db = connect(&name).await;

      store::migration::up(&db).await.unwrap();
      db.close().await.unwrap();

      name
    })
    .await
    .clone()
}

/// A connection to a database of the test server.
pub async fn connect(database: &str) -> DatabaseConnection {
  let mut options = ConnectOptions::new(address_of(database));

  options.sqlx_logging(false).max_connections(4);

  Database::connect(options).await.unwrap()
}

/// A new database of this binary's, named under `prefix` and made from `template`; its name. A name that already
/// stands is never taken over: it can only be one a binary that held the same claim before left, and the next
/// count is tried in its place.
async fn created(prefix: &str, template: &str) -> String {
  let claim = claim();
  let mut admin = server().await.unwrap();

  for _ in 0..CREATE_ATTEMPTS {
    let database = name_of(prefix, claim, COPIES.fetch_add(1, Ordering::SeqCst));

    match admin
      .execute(format!("CREATE DATABASE \"{database}\" TEMPLATE {template}").as_str())
      .await
    {
      Ok(_) => {
        admin.close().await.unwrap();
        return database;
      }
      Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some(DUPLICATE_DATABASE) => continue,
      Err(error) => panic!("{database} is not made: {error}"),
    }
  }

  panic!("no free name for a database of claim {claim:08x} in {CREATE_ATTEMPTS} counts")
}

/// The claim taken and the databases binaries that are gone left dropped, before a binary's first database.
async fn ready() {
  claim();
  swept().await;
}

/// A new copy of this binary's migrated, empty store; its database's name.
async fn copy() -> String {
  ready().await;

  let template = template().await;

  created(COPY, &format!("\"{template}\"")).await
}

/// Drops `database`. It first takes no new connection, since what a test started may still be running on its
/// runtime's other threads, a pool among it opening a session again as each is ended. This role's own sessions
/// on it are then ended, since a drop that forces every session off needs the right to end other roles'
/// processes, an autovacuum worker's among them, which the suite's role need not hold; the plain drop then stops
/// an autovacuum worker itself and waits a few seconds for the ended sessions to leave. A session that stays past
/// that is ended again on the next attempt.
async fn drop_database(admin: &mut PgConnection, database: &str) -> Result<(), sqlx::Error> {
  let mut attempt = 1;

  // A database already gone refuses the change, and the drop below reads it as dropped.
  let _ = admin
    .execute(format!("ALTER DATABASE \"{database}\" WITH ALLOW_CONNECTIONS false").as_str())
    .await;

  loop {
    sqlx::query(
      "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
       WHERE datname = $1 AND pid <> pg_backend_pid() AND usename = current_user",
    )
    .bind(database)
    .execute(&mut *admin)
    .await?;

    match admin.execute(format!("DROP DATABASE IF EXISTS \"{database}\"").as_str()).await {
      Ok(_) => return Ok(()),
      Err(error) if attempt == DROP_ATTEMPTS => return Err(error),
      Err(_) => attempt += 1,
    }
  }
}

/// A copy dropped, its connections ended with it; what kept it standing where it could not be. It goes on a
/// runtime of its own on a thread of its own, since a guard dropped inside a test's runtime may not block on
/// it.
fn drop_copy(database: String) -> Result<(), String> {
  std::thread::spawn(move || {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();

    runtime.block_on(async move {
      let mut admin = server().await.map_err(|error| format!("{database}: {error}"))?;
      let dropped = drop_database(&mut admin, &database)
        .await
        .map_err(|error| format!("{database}: {error}"));
      let _ = admin.close().await;

      dropped
    })
  })
  .join()
  .unwrap_or_else(|_| Err("the drop's thread panicked".into()))
}

/// A migrated, empty store of the test's own, dropped when the guard goes.
pub struct Scratch {
  database: String,
  db: DatabaseConnection,
}

// A ground no tree is named for reads its prompts where the process stands, and Cargo starts a harness in its own
// package's folder, so each stands at the repository's root from its first store on.
fn at_root() {
  static STOOD: std::sync::Once = std::sync::Once::new();

  STOOD.call_once(|| std::env::set_current_dir(crate::ROOT).expect("the repository's root"));
}

impl Scratch {
  pub async fn new() -> Scratch {
    at_root();

    let database = copy().await;
    let db = connect(&database).await;

    Scratch { database, db }
  }

  /// The store's address, as a reader handed it opens it.
  pub fn address(&self) -> String {
    address_of(&self.database)
  }

  pub fn db(&self) -> &DatabaseConnection {
    &self.db
  }

  /// A statement run as written.
  pub async fn run(&self, sql: &str, values: Vec<Value>) {
    self
      .db
      .execute(Statement::from_sql_and_values(DbBackend::Postgres, sql, values))
      .await
      .unwrap();
  }

  /// A count a statement answers.
  pub async fn count(&self, sql: &str, values: Vec<Value>) -> i64 {
    let row = self
      .db
      .query_one(Statement::from_sql_and_values(DbBackend::Postgres, sql, values))
      .await
      .unwrap()
      .unwrap();

    row.try_get_by_index::<i64>(0).unwrap()
  }
}

impl Drop for Scratch {
  fn drop(&mut self) {
    if let Err(error) = drop_copy(std::mem::take(&mut self.database))
      && !std::thread::panicking()
    {
      panic!("the scratch database is dropped: {error}");
    }
  }
}
