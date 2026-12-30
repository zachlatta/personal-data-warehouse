# Database sessions whose client is gone

Part of [pipeline-health.md](../pipeline-health.md). Start at [AGENTS.md](../../../AGENTS.md).

## A deploy could block new data for a quarter of an hour

Replacing the Dagster container kills its processes and removes its address. Postgres looks at
a client only when it reads from it or writes to it, so by default:

- **a query that is running** goes on to its end, with its locks, for nobody;
- **results on their way** to the missing address are retried by TCP until it gives up
  (`tcp_retries2`, about 16 minutes), and the session waits in `ClientWrite` with its locks;
- **an open transaction** waits in `ClientRead` for two hours, the default keepalive.

Everything that needs one of those locks, such as rebuilding a view, waits, and new reads queue
behind it.

`connect_postgres` in `src/personal_data_warehouse/postgres_connections.py` is the only way
this repository's Python opens a connection
(`test_only_the_shared_function_opens_postgres_connections`). It asks the server, for that
session only, to check a running query's socket every 5 seconds
(`client_connection_check_interval`), to probe a silent client (`tcp_keepalives_*`) and to stop
sending when nothing is acknowledged (`tcp_user_timeout`). The last two take 45 seconds each, so a
vanished client's locks are gone in 45 to 50 seconds. If its query ends within that time and then
sends results, the second limit starts there: at worst about 95 seconds in all. A client that was
killed and could still close its socket is noticed at the next 5-second check.

All three are needed: `tests/test_postgres_connections.py` fails without any one of them.

**A live client is safe while it keeps reading, with pauses under half of `tcp_user_timeout`.**
A long query is safe however long it takes: the client's kernel answers the probes. While results
wait for a client with full buffers, Linux counts the time since the client stopped taking data. A
read does not always restart that count, so two pauses can be counted as one. Measured with a
client that read a few megabytes at a time from a large result:

| `tcp_user_timeout` | pauses never cut | pauses cut |
| --- | --- | --- |
| 30 s | 14 s | 20 s |
| 45 s (ours) | 15, 20 and 21 s | 24, 30 and 40 s |
| 60 s | 20 and 29 s | not tried |

A cut takes at least two such pauses, or one as long as the limit. libpq reads a whole result (or a
whole `FETCH` of a named cursor) as it arrives, so ordinary psycopg2 code does not pause. Code that
streams, such as `COPY ... TO STDOUT` into something slow, can: give that connection
`options="-c tcp_user_timeout=0"`.

## What stopping the container does to a run

`docker/start-dagster.sh` passes SIGTERM to the web server, the daemon, the code server and the
workers, never to the run processes. The code server then waits for its runs, but the script
exits as soon as the first of the others has stopped, and the container ends with it: runs are
killed, not stopped. Passing SIGTERM on would not release the locks, because Python handles the
signal only after the query it is waiting for returns. So the server has to notice.

The app's Go pools and Dagster's own storage connections do not use these settings.
