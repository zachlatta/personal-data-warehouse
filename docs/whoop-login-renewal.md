# Renewing the private WHOOP login

Part of [Health: WHOOP and OpenWhoop](agents/health-sources.md). An access token lives 24
hours. If WHOOP does not renew it, the `whoop_private` feed stops about a day after each
sign-in. The official `whoop` feed has its own OAuth login and is not affected.

## Does renewal work? Check a new login within 30 minutes

1. Close any WHOOP tab, then publish with `pdw whoop publish-session`. Note the time.
2. The next `whoop_private_sync` run (every 15 minutes) tries one renewal. The health
   collector (every 10 minutes) then writes the result. Read it no later than 30 minutes
   after the publish:

```sql
SELECT status, note, last_error, last_error_at, last_run_at, last_write_at, collected_at
FROM marts_ops.pipeline_health WHERE pipeline = 'whoop_private';
```

`collected_at` must be later than `last_run_at`, and `last_run_at` later than the publish.
If not, wait for the next collection.

| `status` | what the row says | meaning |
| --- | --- | --- |
| `ok` | `note` ends "This login was last renewed at ...; its access lasts until ...", with a renewal time after the publish | **the early renewal worked** |
| `attention` | `last_error` starts "the feed stops at ..." | **WHOOP refused it.** The feed runs until that time. WHOOP's answer follows |
| `ok` | `note` says the early try "got no usable answer" | not proven: a timeout, a 5xx or a rate limit. The normal renewal decides |
| `ok` or `attention` | `note` says "has not been renewed yet" | the first sync has not run; read again after it |
| `attention` | `last_error` starts "the feed has stopped" | WHOOP refused the login. A new sign-in is needed |

   The row also names the request that was tried: "Request form: web_script." See
   [the experiment](#the-experiment-now-running-web_script).

3. **Then the later checks. A renewal that worked once does not prove that renewal repeats.**
   The early renewal gives a new access token, so the next renewal comes only near the end
   of *that* one, about 24 hours after the early renewal. Write down the end shown in the
   row's `note` now, and again at each check: the next renewal replaces it.

   **(a) About 30 minutes after the first access token ends** (`access_expires_at` in the
   publish output).
   Run the query below with that time. Expected: `samples` above 0, and the row still `ok`
   with the renewal time **unchanged**. This proves that the renewed token works. Skip (a)
   if this end is less than an hour from the end you wrote down.

   **(b) About a day after the publish: 30 minutes after the end you wrote down.** Run both
   queries again, this one with that time. Expected: `samples` above 0, and a **newer**
   renewal time in the `note`. This proves that a login PDW renewed can be renewed again.

   **(c) About two days after the publish: 30 minutes after the end you wrote down at (b).**
   Same queries, same expected result. This proves that (b) was not a single success.

```sql
SELECT count(*) AS samples, max(synced_at) AS newest_write
FROM base_whoop_private.heart_rate_samples
WHERE synced_at > '<the end of access being checked>';
```

If (b) or (c) fails, `last_error` starts "the feed has stopped" and names the request form
that was refused. Until (b) passes, call renewal unproven. The early try is made once per
login: publishing the same login again does not repeat it. `ops.whoop_private_sync_state` (superuser only) holds the full
redacted answer in the row whose `collection` starts with `early_refresh:`. Its
`collection_signature` is the request form, and the row `last_renewal` has the same for the
last renewal that worked.

## The experiment now running: `web_script`

**This is a test, not a fix.** Until this change PDW sent its renewal with the headers of a
person opening a page. It now sends the headers that WHOOP's web login code sends. Nothing
shows that WHOOP looks at them. Data requests did not change.

| result of the next new login | what it means |
| --- | --- |
| the early renewal worked, and (b) and (c) too | renewal works with this request. It does not show which difference mattered: all were changed at once |
| the early renewal worked, but (b) or (c) was refused | WHOOP accepts the request. Look at the renewed token first, before the headers |
| the early renewal was refused | **these headers were not enough.** Do not try more header variants on guesses: use [the control](#if-whoop-refuses-it-what-the-login-tells-us) |
| no usable answer | nothing. The normal renewal, just before the access ends, decides |

A result without a request form is from before this change. Change `RENEWAL_REQUEST_FORM` in
`whoop_private_api.py` with every later change to the request, so results are not mixed.

What is sent, and where each value comes from. **Read**: in the AWS SDK 3.848.0 inside
WHOOP's public JavaScript (`developer-dashboard.whoop.com/static/js/main.b7772089.js`).
**Inferred**: from the browser rules, not captured from WHOOP's page. A local Chrome that ran that same SDK
code against a local server, with a made-up token, sent these header names, in this order.

| header | value | source |
| --- | --- | --- |
| `x-amz-user-agent` | `aws-sdk-js/3.848.0 ua/2.1 os/macOS#10.15.7 lang/js md/browser#Chrome_131.0.0.0 api/cognito-identity-provider#3.848.0 m/N,E` | read: format and version. Inferred: the system and browser, which the SDK takes from the user agent below |
| `sec-ch-ua-platform`, `sec-ch-ua`, `sec-ch-ua-mobile` | macOS, Chrome 131, `?0` | inferred: the values curl_cffi has for Chrome 131, as in the data requests |
| `amz-sdk-request` | `attempt=1; max=3` | read. PDW still tries only once |
| `amz-sdk-invocation-id` | a new random UUID for each try | read |
| `x-amz-target`, `content-type` | `AWSCognitoIdentityProviderService.InitiateAuth`, `application/x-amz-json-1.1` | read (unchanged) |
| `user-agent` | Chrome 131 on a Mac | PDW's choice (unchanged): it must match the TLS imitation. Not the browser of the sign-in |
| `accept` | `*/*` | inferred: the default of `fetch`, which the SDK does not change |
| `origin`, `referer` | `https://id.whoop.com`, `https://id.whoop.com/` | inferred: the sign-in page loads the library. The referer supposes the default referrer policy |
| `sec-fetch-site`, `-mode`, `-dest` | `same-site`, `cors`, `empty` | inferred: a script's request to another origin of the same site |
| `accept-encoding`, `accept-language` | `gzip, deflate, br, zstd`, `en-US,en;q=0.9` | inferred: Chrome in English (unchanged) |
| `priority`, HTTP/2 weight | `u=1, i`, 220 | inferred: local Chrome gives a script's request these, and a page visit `u=0, i` and 256 |

No cookie is sent: the renewal has its own HTTP session, so a cookie from a data answer
cannot go with it, and that session discards the cookies of renewal answers, so a second
renewal in the same run has none either. The JSON body has no spaces, as in the SDK (read).

Still different from the web page: a browser first asks permission with an `OPTIONS`
request, which PDW does not send; `content-length` comes last; the browser is not the one that signed
in; and the request comes from PDW's server, not from the person's computer.

## If WHOOP refuses it: what the login tells us

The sync records facts about the captured login with the refusal, and the row shows them
after "The login says:". They are read from the access token that was captured with it,
without another request. The refresh token itself can only be read by WHOOP, and its web
code stores the two together, so this is evidence about it, not proof.

| fact | value | meaning | next step |
| --- | --- | --- | --- |
| `client id match` | `yes` | the login was issued to the client PDW names | the client id is not the cause |
| | `no` | it was issued to another client | **the likely cause.** Find which WHOOP page issued it before changing the request |
| `renewed before capture` | `no` | the access token dates from the sign-in itself | no renewal by the browser is seen in the captured pair |
| | `yes` | it was issued more than a minute after the sign-in | WHOOP does renew web logins, so PDW's request is the suspect: compare it with the web page's again. Also check for a second user of the login |
| either | `unknown` | the token could not be read or lacks the claim | WHOOP changed its tokens or the capture is damaged; look at the capture first |

`yes` and `no` together, the normal case, leave two explanations: the token was replaced or
revoked without the browser storing a new one, or WHOOP decides on something other than the token.
**One control separates them, and needs no new sign-in and no new code.** It is a person's
choice, in the Chrome that holds the login:

1. Leave WHOOP closed until the last hour of the access (the time in `last_error`), then
   run `pdw whoop publish-session --dry-run` and keep `refresh_token_sha256` and
   `access_expires_at`.
2. Between 60 and 10 minutes before the end, open `https://id.whoop.com/sign-in/` by hand.
   WHOOP's own code tries to renew a login with less than an hour left when that page loads.
3. Wait a minute for Chrome to save its cookies, then run the dry run again.

| second dry run | meaning | next step |
| --- | --- | --- |
| a later `access_expires_at` | WHOOP renewed the same login for its own page: **the login was good and PDW's request is at fault** | close the tab and publish at once, no sign-in needed; then compare what is [still different](#the-experiment-now-running-web_script) |
| no login found, or only one cookie of two | WHOOP's page cleared the login: **it was refused there too**, or the page signed out | the token or the account is the problem, not PDW's request |
| nothing changed | the page did not try, or got no answer | proves nothing |

## How the row is judged

`whoop_private_renewal.py` reads the login the sync uses, matched by hash. The token never
leaves the database.

- A refused early renewal reads `attention` from the refusal until a renewal works or
  another login is published. Publishing the refused login again keeps it.
- `last_error` changes from "the feed stops at" to "the feed has stopped" when the sync
  records the login as rejected, or 90 minutes after the access ended with no renewal. The
  status stays `attention`: a person has to sign in, and the marts that also read the
  official feed are not broken.
- A later renewal that keeps the same refresh token overturns the stored refusal.
- After a login died, a new one reads `attention` until its first sync, 15 minutes at most.

## What WHOOP's own web login does

Read from WHOOP's public JavaScript, signed out: the `id.whoop.com` chunks and the
`developer-dashboard.whoop.com` bundle, which carry the same login library. The pages of
`app.whoop.com` and `id.whoop.com` answer a plain client with a bot challenge, which PDW
does not get around.

| | WHOOP's library | PDW |
| --- | --- | --- |
| endpoint | `https://api.prod.whoop.com/auth-service/v3/whoop`, `/` added by the AWS SDK | same |
| operation, flow | Cognito `InitiateAuth`, `REFRESH_TOKEN_AUTH` | same |
| client id | the web client | same |
| parameters | `REFRESH_TOKEN` only: no device key, secret hash or metadata | same |
| cookies, authorization | none sent | same |
| where the token is | the `whoop-auth-refresh-token` cookie on `.whoop.com`, written by script | same cookie |
| when | on page load, if the access cookie is gone or ends within the hour | once early, then five minutes before the end |
| refused | clears the login cookies | keeps syncing until the access ends |
| SDK headers | the AWS SDK's `x-amz-user-agent`, `amz-sdk-invocation-id` and `amz-sdk-request`; the browser's `Origin` | same since `web_script`; not sent before |
| what the request says it is | a script's `fetch`: another origin on the same site, so by the browser rules `Sec-Fetch-Mode: cors`, `Sec-Fetch-Site: same-site`, `Sec-Fetch-Dest: empty`; the browser's own user agent | same since `web_script`, as Chrome 131 on a Mac. **Before, a person opening a page:** `Sec-Fetch-Mode: navigate`, `Sec-Fetch-Site: none`, `Sec-Fetch-Dest: document`, `Sec-Fetch-User: ?1`, `Upgrade-Insecure-Requests: 1`, `Priority: u=0, i`, `accept: application/json` |

- **The headers PDW sent before `web_script` could not come from a page's script**, so a
  server could tell PDW's renewal from the web page's. Data requests still have them
  (`_default_http` in `whoop_private_api.py`); the renewal has `_renewal_headers`. A test
  reads both on a local server. WHOOP's side is read from its code and the browser rules,
  not captured.
- **The cause of the refusals is still unknown.** WHOOP answers with a 401 and a Cognito-style
  body, so the request seems to reach its login service, and nothing shows that the headers
  matter. They were the most visible difference not yet tested.
- **`app.whoop.com` never renews.** Its own script reads and clears the login cookies. Only
  the login library renews, and only on pages that load it.
- **Password sign-in carries a device fingerprint**, renewal does not. Do not build a
  password login or imitate the fingerprint.
- Two open-source clients ([totem](https://github.com/thebriangao/totem),
  [rp-whoop](https://github.com/r3cursive/rp-whoop)) send the same body with the token from
  the same cookie and report that it works. Their headers are not a browser's: both send
  `amz-sdk-request`, `amz-sdk-invocation-id`, `accept: */*` and the user agent of the AWS
  SDK for Swift on iOS, and neither sets any page-visit header. They also report that **WHOOP replaces the
  refresh token on every use and the old one is dead**. So never let two processes, or a
  browser tab and PDW, use one login. A renewal whose answer is lost can lose the login.
