//! A job's review (docs/job-review.md): every answered send of a job is a report. Where its stage is examined the
//! orderer examines it, one check at a time, before the job goes on to its next stage or ends; where it is not, the
//! stage runs on to the next on its send's word that it is done, or the verifier rules on the change itself; every
//! move written onto the item's review in the job service.

mod account;
mod checks;
mod close_notes;
mod diffs;
mod heads;
mod merge_hold;
mod moves;
mod opening;
mod paid;
mod plan;
mod questions;
mod record;
mod reported;
mod run_on;
mod said;
mod sends;
mod standing;
mod sweeps;
mod times;
mod verify;
mod words;

use policy::job_review::JOB_REVIEW;

pub(crate) use checks::{Heard, held_live_checks, keep_live_checks, kept_checks};
pub use checks::{checks_owed, unowed_checks};
pub use heads::{brought_to_main, checkout_names, held_checkouts};
pub(crate) use heads::{handed_close_key, head_labels, main_holds, read_head, work_heads_key};
pub(crate) use moves::closed_or_ended;
pub use opening::opened;
pub(crate) use plan::part_handed;
pub use plan::{first_stage_role, plans_now, stage_key};
pub(crate) use questions::put_blocked;
pub use questions::{answered_blocked, blocked_due, question_due, ruled};
pub(crate) use record::entry_at;
pub use reported::reported;
pub(crate) use run_on::open_files;
pub use run_on::{Handover, carried_on};
pub(crate) use said::{Said, heard_said, said_at};
pub use said::{forget_said, said_done_key, say_done};
pub(crate) use sends::carried_on_new;
pub use sends::{keep_resumption, resumed_send, session_left, session_picked_up};
pub use standing::{ReviewSend, TakenSeat, TakenSeats, pipeline_kept, value};
pub(crate) use standing::{Standing, stage_begun, stage_let_in, standing, written_nodes};
pub use sweeps::{owed_sends, pass_unheld_checks, self_review};
pub(crate) use verify::{
  Rejection, at_check, examined, examined_row, put_to_supervisor, rejection_of, sent_back, sent_back_row,
  told_with,
};
pub use words::{carried, head_of_job};
pub(crate) use words::{
  follows_investigation, handover_content, last_report, stage_words, surrounding, token_values,
};

/// The kinds of send a review runs: the work of a stage or a rework, a question, the close, and the final report.
const WORK: &str = "work";

/// What a review under way waits on before its next send goes out: the close send whose permission is yet to be
/// written or handed over, or the stage that works on the live system whose item is yet to go live.
const WAIT_CLOSE: &str = "close";

/// What a review waits on while the branches of its job's fork run.
pub const WAIT_BRANCHES: &str = "branches";

/// The writing that stamps where a review's present wait begins (docs/job-review.md, 「The checks」): the moment
/// the check came due, the send became owed, or the owner's question was put, with the clocks of the wait before it
/// let go, so a wait that follows another within a minute is not told as the old one. The minute pass keeps the
/// stamp for as long as the review waits, whether on its orderer, on a send it owes or on the owner.
const WAIT_BEGINS: &str = r#""review_since" = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint,
         "review_told_at" = NULL, "review_wait_raised_at" = NULL"#;

/// Who made a move the review was handed by `agent`: the owner, agency's own review, or the supervisor.
fn actor_of(agent: &str) -> &'static str {
  if agent == JOB_REVIEW.owner_name {
    "owner"
  } else if agent == JOB_REVIEW.actor {
    "agency"
  } else {
    "supervisor"
  }
}

// The rows a send's end is written on: a job whose own send ran, or one that waits on the branches of its fork.
const SEND_ENDED: &str =
  r#"("state" IN ('starting', 'running') OR ("state" = 'reviewing' AND "review_waits" = 'branches'))"#;

const QUESTION: &str = "question";
