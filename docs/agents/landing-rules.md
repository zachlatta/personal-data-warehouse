# Landing rules: the files in `.intelligence/`

Intelligence starts runs that change this repository, lands them, and will later land several
together through a merge queue. It reads the rules from this repository, at the commit that lands
(`gates.yaml`) or on `main` (`landing.txt`, `queue.txt`), so a change cannot loosen the queue it
is in.

| file | what it says | a word the reader does not know |
| --- | --- | --- |
| `environment.yaml` | how a container run starts: Postgres, setup, one check | no new container run starts |
| `gates.yaml` | the checks a change must pass, and how its deploy is confirmed | every check fails |
| `landing.txt` | which paths need the review again when `main` changed one too; which files a build writes | no landing is decided |
| `queue.txt` | whether the merge queue is on (`mode`), and which paths go in a train alone (`solo`) | the queue is off |

So never add a setting here before the reader that is live knows it.

## The checks

`public` (credentials in the files and in the week's commits, and agent output), `go-lint` and
`test` (`uv run pytest`). These still run outside `gates.yaml`, and nobody may skip them because
the file does not name them: GitHub's "Python tests" on the exact commit, the client release dry
run and the subscription tests ([test-runner.md](test-runner.md)), the review, and the watch after
the deploy.

## Which commit is live: `/version`

The app answers `{"version": "<commit>"}` at `/version`, with no sign-in (the front page already
shows it). `/healthz` stays an empty 204: the uploaders probe it. `deploy_version_url` names
`/version`, and the runner asks until the answer is the landed commit or a later one. It speaks for
the app alone. The Dagster, scanner and printer services deploy from the same push and are checked
by hand.

The address and the rule that uses it can land in one push. Until the new app is up, `/version` is a
404 or the older commit, and the runner asks again. Reverting only `.intelligence/` is safe. Reverting
the address while `gates.yaml` names it makes every later deploy read as failed.

## A landing by a run outside a container

With everything committed on the newest `main`, and before the sign-off, run
`intelligence workflow checks` in the worktree, in place of the suite by hand. It runs
every check in `gates.yaml` and records the pass for this commit on this base. The record is that
checkout's alone: one made in another worktree or on another machine does not count. Then
`intelligence workflow land --run <id>`, in the same worktree, rebases on `main`, and:

| the commit that lands | the checks |
| --- | --- |
| has a recorded pass on this base, with the same commands | do not run again |
| is the signed one, `main` has not moved, no recorded pass | do not run: `land` refuses |
| was rebased, because `main` moved | all run, **on the machine `land` is called on**, the whole suite too |

- `--test` does nothing once the landing commit has a `gates.yaml`, its own or `main`'s.
- So do both on a machine that may run the whole suite. Where it may not run, call neither. If
  `land` must be called there, `PYTEST_ADDOPTS=--run-the-suite-elsewhere` in front of it makes a
  moved `main` safe: pytest does not know that option, so the first check fails at once, nothing
  heavy starts, and the run goes back to its sign-off. Never use an option that makes pytest pass
  with fewer tests.
- A check's time limit counts from its start, any wait for a turn on the machine included.

## Changing the rules

- `.intelligence/queue.txt` runs in `mode land` so non-conflicting changes batch into trains.
  Keep `solo` strictly limited to breaking schema migrations/destructive purges, true auth/login
  boundaries, secret-broker/encryption/credential vaults, and deploy/release/landing config.
  Additive tables/columns and `CREATE OR REPLACE VIEW` definitions batch normally and do not go
  in `solo`.
- `tests/test_landing_files.py` fails when a rule names a path that is gone, when a file with
  breaking/destructive schema DDL (`DROP TABLE/SCHEMA/COLUMN`, `TRUNCATE`, destructive `ALTER`)
  has no `solo` line, or when core auth/secret/deploy files lose `solo`.
- **Keep parallel trains conflict-free (anti-magnet rule):** do not append per-PR prose or
  incident notes to shared docs (`AGENTS.md`, `README.md`, or top-level `docs/agents/*.md`
  indexes). Add or update a focused topic file under `docs/agents/<area>/` instead, and put new
  warehouse SQL in a dedicated area module rather than growing `postgres.py`.
- In `landing.txt` a reason goes on its own line. Words after a `risk` path are read as table names,
  and a `#` there stops every landing.
- `built` files are left out of the signed patch and written again on the rebased commit. Add one
  only when a test proves that the committed file is what the command writes.
