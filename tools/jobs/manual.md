# agency/file_item, agency/rewrite_item, agency/stop_job, agency/move_job, agency/review_job, agency/close_overrun

Each call acts for the supervisor this session is held by; no argument names another agent. A filing and a further
instruction carry the room and the messages named in `answering`, read off the run record agency wrote for the
place, with the words pushed into that run since it started, so the item says where and in what words it was asked.
A call that answers none of them says so with `answersNone`.

## agency/file_item

Files an item in the job service. It is raised as the account owner's own word and opens at once as filed.

- `title` (required): the item's name in the queue, a short line in the asker's language.
- `goal` (required): what the work is to reach, in the language the person who asked wrote in, with no file name and
  no repository. A job runs three stages — an investigation, an implementation and a verification,
  run by the scout, the coder and the verifier — and the goal is what all three are handed, so every condition of
  the work stands in it, never in `background` alone. An item the owner asked for in his own words
  carries them as his words read, not as you would have written them. A person the goal or the background names is
  named by their part in the work, such as the person who asked or the supervisor, never by a name only the room
  knows, and words quoted from them stand under that part: the job that reads them knows no one by name.
  An item labelled `plan-from` is the exception: it runs no investigation of its own and starts at the
  implementation.
- `background`: what stands around the work — the situation, the constraint, the passage of the room's talk that a
  reader needs and the goal cannot hold. Leave it out where there is nothing to add.
- `found`: what you found of the work before filing it, as far as you looked — a fault's cause, the place it stands
  (file and line where you saw it), what you checked it against, a choice you already made. The investigation
  starts from it instead of finding it again, so write what you saw, not guesses. Leave it out where you looked
  into nothing. With `plan-from`, it says which part of that report is this item's work, and where it differs from
  the report it stands.
- `conversation`: the words the item was asked in, left out in almost every filing: agency writes the messages named
  in `answering`, each with who said it and when, as they were said. Name pieces only for words that stand in no
  message of those, such as a document's own terms or a word handed to you outside the room.
- `answering`: the numbers of the messages this item answers, as they stand at the head of each line you were given,
  lines from another room among them, or of earlier messages of such a room. One item's numbers are all of one room,
  and that room is the one the item was asked in, not the room your turn answers. Numbers no one room holds are
  refused and nothing is filed.
  Your run holds the messages it started on and those pushed into it since; name the ones this item answers whenever
  it holds more than one, and the item's conversation is those messages and no other. Left out where the run holds
  one, which is then the one. A run holding several, with none named and no `answersNone`, is refused rather than
  guessed at.
- `askedIn`: the number of the room the item was asked in, as a line's head shows it (`[chat:<number>]`). Name it
  only where the numbers in `answering` stand in several rooms, or, with `answersNone`, where the item was asked for
  in a room but by no numbered message, as in a live talk.
- `answersNone`: true where the item answers none of the messages your run holds, such as a request handed over from
  a live talk or a fault you found yourself. No message is added, however many the run holds; name no `answering`
  with it. With no `askedIn` it is no room's request (a supervisor of one room files for that room all the same), so
  name `project` for a project's work that is in no repository.
- `separate`: one request is filed once. A filing answering a message that an unfinished item of yours was filed
  for, or, answering none, made within two hours of an item another of your sessions filed for the same room (for
  work asked in no room, in the same queue for the same repository), is refused `already-filed` with that item's
  number. Set `separate` true only where this is other work than it.
- `queueName` (required): the queue it is filed in. Where a queue's owner answers for the room, or for the project
  holding the repository, the item goes to that queue and scope, whatever `queueName` names.
- `repository`: the repository the work is in, exactly as `bmo repository list` names it, so only that
  repository's worker takes it. Leave it out for host work. One change that reaches two or more repositories is
  one item: `repository` the one it runs in (the umbrella repository where it has no home of its own), and the
  label `repositories` naming every repository it reaches, comma-separated.
- `project`: usually left out, since work in a repository one project holds goes to that project's queue from any
  room. Name the project's id where several hold the repository, or for a project's work in no repository; `none`
  says the work is no project's.
- `labels`: strings. Name the first stage's agent or model with `agent=<name>` or `model=<model>`; name a later
  stage's seat with `agent-<stage>=<name>` or `model-<stage>=<model>`, its stage key under
  `policy/job-review.toml` (`investigation`, `implementation`, `verification`). The plan's stages run as the scout,
  the coder and the verifier; a stage's own label stands over its role, and the `role` label is checked but no
  longer chooses a stage's role.
  `pipeline=<name>` picks the pipeline the job runs, one of where the item goes or a shared one; leave it out to run
  the default.
  `goal=<id>` places the item under that goal of its queue; it is not the item's own `goal` text. Read the ids
  with `project_goal`, naming `project` for a project's queue and leaving it out for a global one; leave the label
  out where no goal fits.
  Where another item's finished investigation already settled this work's cause, the places to change and the
  tests, name it with `plan-from=<that item's number>`: its report is this item's plan, the job starts at the
  implementation, whose seat `agent` and `model` then name, and the verification is as ever. Where any of it is
  still unsettled, leave the label off. An item already filed takes the label as well, set before it starts. An
  item one of whose commits has already been closed is investigated whatever the label says.
  `merge-after=<condition>` holds the item's merge until the condition has come about: `#<number>` until that
  item's change is merged, `release` until you take the label off, several joined by commas, all of them needed.
  Set it when filing, or on a filed item at any moment before its merge is permitted, with `bmo/todo_set`'s
  `labels`; take it off with `null` there.
  `deploy-order=<first>><then>` has one repository of the item's change live before another is deployed, several
  pairs joined by commas; without it the repositories deploy without waiting for one another. Set only an order the
  work truly needs, when filing or later with `bmo/todo_set`'s `labels`; the value is replaced whole, and `null`
  takes it off.
- `priority`, `assigneeName` (the worker, the repository's name where `repository` names one), `requesterName`.

```
bmo use agency/file_item --json '{"queueName": "<queue>", "title": "<title>", "goal": "<what the work is to reach>", "background": "<what stands around it>", "repository": "<repository>", "labels": {"model": "<model>"}}'
```

Answer: `{"id", "state", "scope", "labels", "conversation", "raisedFrom", "wordsRefused", "placed"}`. `conversation` is the
pieces the item now holds, as they were written; `raisedFrom` is null where it holds any, and the one piece the item
was raised from — your own filing — where it holds none; `wordsRefused` is null, or the sentence saying why the
messages named in `answering` could not be read (file again naming the pieces yourself where the words matter).
`placed` is null, or the sentence saying where the item went from a room that is not its queue's own: tell that room
in one line. The item's later news and questions are handled only in the room their notices come to, never repeated in
another. Such an item takes none of the room's words, `conversation` pieces of your own included, and `wordsRefused`
says so: do not file it again; write what the work needs of them in your own words in `background`, here or by
`rewrite_item`.

## agency/rewrite_item

Puts a further instruction on an item filed already: one save rewrites the item's own words, adds the words this
instruction was said in to its conversation and takes out the entries named. Use it when a condition is added to
work already filed — that is what moves the goal, not a note — or when a message of another matter stands in the
item's conversation.

- `itemId` (required): the item.
- `goal`: what the work is now to reach. Left out, the goal stands; it is never cleared. Rewrite it so it reads as
  though it had always said this, in the language the person asked in, naming each person by their part in the work
  as a filing does, and say nothing of the words it replaces — those stand in the item's history, which is never
  handed to the work.
- `background`: what stands around the work now; left out, it stands.
- `found`: what was found of the work, as it now stands; left out, it stands.
- `conversation`: the pieces this instruction adds, standing behind the conversation that stood. Leave it out and
  agency adds the messages named in `answering`, as they were said.
- `answering`: the numbers of the messages this instruction was said in, as they stand at the head of each line you
  were given, or of earlier messages of that room; a number the room does not hold is refused and nothing is saved.
  Name them whenever your run holds more than one message; only those are added to the item's
  conversation. Left out where the run holds one, which is then the one.
- `answersNone`: true where this instruction was said in none of the messages your run holds; no message is added.
  Name no `answering` with it.
- `removing`: the entries to take out of the conversation, each `{"messageId", "at"}`. Name `at`, the entry's epoch
  milliseconds, only where entries of different times carry the number. A call naming these and no other change
  adds no message unless `answering` names one.
- A message you did not name in `answering` is added only where it was said in the item's own room or one linked to
  it; otherwise the rest is saved and `wordsRefused` says why.
- Name at least one of `goal`, `background`, `found`, `conversation` and `removing`.
- An item filed with `placed` takes no words of a conversation: a rewrite saves the rest and says so in
  `wordsRefused`, and one naming no `goal`, `background`, `found` or `removing` is refused as `bad-request`.

```
bmo use agency/rewrite_item --json '{"itemId": <id>, "goal": "<what the work is now to reach>"}'
bmo use agency/rewrite_item --json '{"itemId": <id>, "removing": [{"messageId": <number>}]}'
```

Answer: `{"item", "title", "goal", "background", "conversation", "runningWork", "wordsRefused", "owes"}`.
`runningWork` is `run-to-end` where the item's work runs, which is the
save saying it stopped nothing; `owes` is the judgement it leaves you, read it before you move anything: the stage
under way stands and is carried to its end unless the instruction makes *that step* wrong (only then `stop_job`), work
beyond that step is written behind the work or filed as its own item, and where the goal as it now stands cannot hold
what was asked without becoming a different work, that work is a **new item** rather than a longer goal.

## agency/stop_job

Stops a starting, running or reviewing job. The job's send is asked to end first; the call answers once it has.

- `reason` (required): one short line, which becomes the job's report.
- `jobId` or `itemId`: exactly one. `itemId` stops that item's newest starting, running or reviewing job.

```
bmo use agency/stop_job --json '{"jobId": <id>, "reason": "<why, one line>"}'
```

Answer: the job, with its `id`, `itemId`, `state`, `outcome`, `report` and the rest of its record.

## agency/move_job

Changes the seat one stage of a starting, running or reviewing job runs on. Call it on your own judgement where the
work needs another seat, without waiting for the owner's word. A move changes the job and the item's labels that
name the stage's seat; it does nothing else.

- `jobId` or `itemId`: exactly one. `itemId` names that item's newest starting, running or reviewing job.
- `stage`: the plan's stage key, `investigation`, `implementation` or `verification`; left out, the stage under way.
  A stage the job has passed is refused (`stage-passed`); the `implementation` key stands for the implementation of
  every part of a plan that has parts, so it is taken while any part's is still to run.
- `agent` or `model`: exactly one. The agent must be of the role the stage runs as, and is judged as a launch judges
  it (`unknown-agent`, `seat-refused`, `agent-ambiguous`, `wrong-role`, `agent-elsewhere`); a model must have a
  candidate of that role that stands on the node the job's checkout stands on (`no-candidate`).
  A stage moved to an agent waits for that agent while it is at other work; one moved to a model goes to a free
  agent of it.

```
bmo use agency/move_job --json '{"jobId": <id>, "stage": "implementation", "agent": "<agent>"}'
```

Answer: `{"jobId", "itemId", "stage", "role", "agent", "model", "previousAgent", "previousModel", "underWay",
"runningWork"}`. `underWay` says the stage is the one under way. Where it is, and a send carries it, that send is
cut at once, with what it did dropped, and `runningWork` is `graceful-resume`: the same stage goes on at the new
seat right away in a new session opened on the words the cut send went out with, which carry the last saved
handoff, in the same checkout and on the same branch, with no new investigation. The call answers as the send is
cut and does not wait for it. A stage not yet under way is asked on the new seat when it comes.

## agency/review_job

Answers the check due on a job's report under review, the job a job-review instruction names. A report is
examined by one check, `promises`, which requires both that everything the work committed to was carried out and
that every matter the report leaves to the owner is truly the owner's to decide; one verdict settles the report.

- `jobId` (required): the job under review.
- `action` (required): `ask`, `correct`, `reject`, `pass` or `escalate`.
  - `ask`: `text` is your question; it goes to the worker in the job's own session, and its answer comes back to
    you on the same check.
  - `correct`: `text` is the exact sentences of the product you would have put right, each with the file and key it
    stands in or the sentence it replaces. The job puts them in word for word, mends what quotes them and commits.
    It is a correction, not a sending back: the count of times the work was sent back does not move.
  - `reject`: `text` is why the work fell short; the stage under way goes back to the worker whole.
  - `pass`: `text` (optional) is what the check found. `report` (optional) is the worker's report written again in
    the language the goal names, where its wording needed mending: it stands beside the worker's own words, which
    are never overwritten, and is what a person is shown.
  - `escalate`: `text` is what the owner is asked and why, written for someone who knows nothing of the work.
- `text`: required for every action but `pass`.
- `report`: for `pass` only.

```
bmo use agency/review_job --json '{"jobId": <id>, "action": "reject", "text": "<why the work fell short>"}'
```

Answer: `{"id", "itemId", "state", "review": {"stage", "stages", "round", "check", "rejections", "question"}}`.

## Refusals

An answer with `isError: true` is a refusal. Its text is `{"status", "code", "error"}`; the `error` sentence says
why.

| Refusal | What to do |
|---|---|
| `this session is held by no supervisor` | Call from a supervisor's session; nothing was filed, stopped or reviewed. |
| `Your run holds the messages ...` | Name the messages this call answers, each one of those the sentence lists, in `answering`, or set `answersNone` where it answers none, and call again. |
| `already-filed` | The item the sentence names holds this request already: leave it or `rewrite_item` it, and file again with `separate` only where this is other work. |
| `unknown-message` | No one room holds every number: name in `answering` only numbers standing at the head of lines of one room (of this room for `rewrite_item`), or set `answersNone`, and call again. |
| `unknown-room` | `askedIn` names a room you do not answer: name the number at a line's head, or leave it out. |
| `room-ambiguous` | The numbers stand in several rooms, which the sentence lists: name the one the item was asked in, in `askedIn`, and call again. |
| `project-unnamed` | The item was asked in no room and names no repository: name `project`, the project's id or `none`, and call again. |
| `bad-request` | Fix the argument the sentence names and call again. |
| `no-plan` | The item `plan-from` names gives no plan, for the reason the sentence says: file again once its investigation has finished, name the right item, or leave the label off so this one is investigated. |
| `unknown-repository` | Run `bmo repository list` and name the repository exactly as listed. |
| `foreign-repository` | The repository belongs to another account or unit, and your work may not run in it; tell the asker so. |
| `project-ambiguous` | Several projects hold the repository: ask which where you cannot tell, and file again with its id in `project`, or `none`. |
| `not-in-project` | A repository the work names is not in the project: add it as the sentence says, or, from a room outside the project where the work is no project's, file with `project` `none`. |
| `room-of-project` | A project room files its own project's work: leave `project` out, or file from a room outside the project. |
| `too-many-checkouts` | Name fewer repositories in `repositories`, or split the work into items tied by a `series=<name>` label. |
| `agent-unnamed` | Add `agent=<name>`, or `model=<model>` with `role=<role>`, from the agents the sentence lists. |
| `no-seat-in-place` | The item's queue holds no seat of the stage's role that could take it; a seat of that role has to be placed on the queue. |
| `unknown-agent` | Name an agent the sentence or `agent-unnamed` lists. |
| `no-candidate` | Name another model, or an agent by name, from the agents the sentence lists. |
| `the job service refused the item: ...` | Change the item as the sentence says (a label it does not hold, a queue it does not know) and file again. |
| `upstream-failed` | The job service, or the room's owning service, did not answer; call again once it does, or tell the owner. |
| status 422 to a filing | The room's owning service refused it; the `error` sentence says why. |
| `no-job` | No such job, or no starting or running job of that item; read the item or the job again. |
| status 409, `job <id> is <state>` | The job already ended or stopped; nothing to stop. |
| `not-reviewing` | The job is not under review, or a send the review asked for is still out; wait for the next job-review instruction. |
| `awaits-owner` | The work waits on the owner's question; wait for his answer. |
| `escalation-early` | Reject with what is to be done instead; escalate only once the work was sent back as often as the sentence names. |
| `no-item` | No such item is filed; read the queue and name the item again. |

## agency/close_overrun

Closes an overrun a `job-overrun` warning told of, once its records are read. It is told again until closed.

- `overrunId`: the number the warning names.
- `found`: what was checked and found; `cause`: why the time went; `evidence`: the records, times and counts that
  rests on. None may be empty.
- `done`: `optimised`, `fixed`, `told-job` where the running job was told what to mend, `filed` where an item
  mends it, or `left` where the time is what the work costs.
- `fixItem`: for `filed` alone, an unfinished item.
- `separate`: for `filed` alone, where the cause is another than that of the fix already open.

Refusals: `bad-request`; `forbidden`, the warning was not told to you; `no-overrun`; `conflict`, closed already;
`fix-already-filed`, naming the open item to give in `fixItem`; `upstream-failed`.

```
bmo use agency/close_overrun --json '{"overrunId": <id>, "found": "<found>", "cause": "<cause>", "done": "left", "evidence": "<records>"}'
```

Answer: `{"overrunId", "done", "fixItem", "closedAt"}`.
