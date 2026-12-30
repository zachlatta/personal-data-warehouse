# The alert that Intelligence stopped answering

Part of [mutations-and-app.md](../mutations-and-app.md). Start at [AGENTS.md](../../../AGENTS.md).

Intelligence cannot send its own alert while it is down, so the PDW app watches it from outside
(`app/internal/intelwatch`). When it has not answered for about five minutes, every registered
phone gets one time-sensitive push that says so, since when (New York time) and that bots and home
checks may be stopped. When it answers again, one more push says so.

**The setting:** `PDW_INTELLIGENCE_WATCH_URL` in the app's runtime environment, the full address of
Intelligence's readiness endpoint, such as `https://monitor.example.com/readyz`. The real address is
private and is never written in this repository. **To turn the watch off**, unset or empty the
setting and redeploy: nothing then starts, reads the table or sends.

**What it watches:** once a minute, one GET with a 10-second limit. The only good answer is HTTP 200
with the body `leading` (spaces and newlines around it are ignored). An error, a timeout, a
redirect, any other status or any other body is a failure.

**One alert per outage.** The state is one row of `ops.intelligence_watch_state`, changed under a
row lock, so a restart or a second copy of the app during a deploy repeats nothing. A copy claims an
alert before it sends it. A push that fails, or that no phone takes, gives the claim back and is
sent again at the next check. If the app dies between a push and its record, the alert is sent once
more after the claim ends (two minutes) and replaces the first one on the phone. An outage that ends
before anybody was told ends without a push. If PDW was off for over three minutes before an alert
was due, the five minutes start again.

**Proof that it runs,** in the app's logs under `component=intelligence_watch`: `intelligence watch
started`, `intelligence watch got a good answer` (the first one, then hourly), `intelligence stopped
answering`, `intelligence alert sent`, `intelligence answers again`.

**To send the test pair,** run this in the app's container. It needs no watch setting:

```bash
docker exec <app container> /pdw-mcp test-intelligence-watch
```

It sends two real pushes titled `TEST, nothing is down` to every registered phone, one down and one
recovery, a few seconds apart. They go through the same watcher and notifier, pointed at a throwaway
server inside the container, with a state row of their own. It exits with an error if no phone took
them in two minutes. The automated tests use a fake notifier and never send anything.

**What it does not cover:**

- PDW, its database, or the host they run on being down at the same time as Intelligence.
- The host's own internet connection, or Expo, Apple or Google being down: the push waits until it
  can be sent. "Sent" means that Expo accepted it, not that the phone showed it.
- An Intelligence that still answers its readiness check but is broken in some other way.
