"""A person's answer to Zach leaves noise, and nothing software sent goes with it."""

import json
from datetime import UTC, datetime, timedelta

import pytest

from personal_data_warehouse.timeline import adapter_by_name
from tests.test_timeline import (  # noqa: F401
    _NOW,
    _TYPED,
    _away_reply,
    _engine,
    provision_every_table,
    _gmail_tiers,
    _sent_by_zach,
    warehouse,
)
from tests.warehouse_setup import provision_every_table

_HIS_ID = "<his-question@mail.example.test>"
_EARLIER = _NOW - timedelta(days=4)
_NAMES_HIS_MAIL = {"In-Reply-To": _HIS_ID, "References": _HIS_ID}
_COPIED = {"to": ["teammate@example.com"], "cc": ["z@x.test"]}
_PROMOTIONS = {"labels": ["CATEGORY_PROMOTIONS"]}

_ANSWER = {
    "from": "Robin <support@example-kites.test>", "subject": "Re: Two kites for the fair",
    "body": "Yes, we can make two by Friday. Which colour do you want?",
}
_QUOTE = "\n\n======= 2034-01-02 z@x.test wrote: =======\nHow much are two kites?"
_FOXMAIL = {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "X-Mailer": "Foxmail 1.2"}}
_ZENDESK = {"X-Zendesk-From-Account-Id": "1a2b", "X-Mailer": "Zendesk Mailer", "Auto-Submitted": "auto-generated",
            "X-Auto-Response-Suppress": "All"}
_LINE = "\n\n" + "-" * 46 + "\n"
_RULE = "##- Please type your reply above this line -##" + _LINE
_CUSTOMER = _LINE + "Casey, Feb 2, 9:00 AM PST\n\nMy kite is broken."
_HIS_WORDS = "\n\nOn Mon, Jan 2, 2034 at 9:00 AM Zach Example <z@x.test> wrote:\n> Two kites, please."
_ZENDESK_ANSWER = {**_ANSWER, "headers": _ZENDESK, "body": _RULE + "Robin, Feb 3, 11:35 AM PST\n\nThe new kite ships today." + _CUSTOMER}
_ZAMMAD_ANSWER = {**_ANSWER, "body": "It flies again.",
                  "headers": {"X-Mailer": "Zammad Mail Service", "References": "<1.7@tickets.example-kites.test>"}}
_DESKS = {
    "zammad": _ZAMMAD_ANSWER,
    "zendesk": _ZENDESK_ANSWER,
    "zendesk-starred": {**_ZENDESK_ANSWER, "body": "*Robin* (Example Kites) Jan 9, 2034, 11:15 AM PST\n\nThe new kite ships today.\n\n*Casey* Jan 8, 2034, 8:00 AM PST\n\nMy kite is broken."},
    "salesforce": {**_ANSWER, "headers": {"X-SFDC-EmailCategory": "quickActionEmail", "X-SFDC-Interface": "internal"},
                   "body": _ANSWER["body"] + "\n\n--------------- Original Message ---------------\nFrom: Casey [casey@example.com]\nTwo kites?"},
    "intercom": {**_ANSWER, "headers": {"X-Intercom-Comment-Id": "7", "X-Mailgun-Tag": "user-admin_reply"}},
    "help-scout": {**_ANSWER, "body": "-- Please reply above this line --\n\nThe new kite ships today.\n\n"
                   "> On Mon, Jan 2, 2034, Casey &lt;casey@example.com&gt; wrote:\n> Two kites?", "rfc822_message_id": "<reply-1-2@helpscout.net>", "headers": {"X-HS-CID": "1"}},
    "freshdesk": {**_ANSWER, "rfc822_message_id": "<1.2@email.freshdesk.com>", "headers": {"In-Reply-To": "<casey@example.com>"}},
    "otrs": {**_ANSWER, "rfc822_message_id": "<1.2@otrs.example-kites.test>",
             "body": "The kite flies again.\n\n02.01.2034 09:00 - casey@example.com schrieb:\n> Two kites?"},
    "osticket": {**_ANSWER, "headers": {"X-Mailer": "osTicket Mailer", "In-Reply-To": "<casey@example.com>"}},
    "front": {**_ANSWER, "headers": {"X-Mailer": "Front (1.0; +http://frontapp.com)", "In-Reply-To": "<casey@example.com>"}},
    "reply-line": {**_ANSWER, "body": "-- Please reply above this line --\n\nThe new kite ships today.",
                   "headers": {"In-Reply-To": "<casey@example.com>"}},
}


def _tiers(warehouse, cases: dict[str, dict]) -> dict[str, str]:
    """Each case's tier. Zach's question is in the case's own thread (``his_thread``)
    or in one that no other mail belongs to."""
    question = {**_sent_by_zach("his-question", to="support@example-kites.test", at=_EARLIER), "rfc822_message_id": _HIS_ID}
    messages = [question]
    for name, case in cases.items():
        messages.append({**case, "id": name})
        if case.get("his_thread"):
            messages.append(_sent_by_zach(name, to="support@example-kites.test", at=_EARLIER))
    tiers = _gmail_tiers(warehouse, messages)
    # The upgrade has to bring every one of them to the same tier from stored noise.
    event_ids = [f"z@x.test|{name}" for name in cases]
    warehouse._command("UPDATE @timeline_events SET priority = 'noise' WHERE event_id = ANY(%s)", (event_ids,))
    adapter = adapter_by_name("gmail_email")
    warehouse._command(
        "UPDATE @timeline_sync_state SET adapter_signature = %s WHERE adapter = 'gmail_email'",
        (adapter.targeted_rewalk_from_signatures[0],),
    )
    _sync(warehouse)
    walked = dict(warehouse._query("SELECT split_part(event_id, '|', 2), priority::text FROM @timeline_events"))
    assert walked == tiers
    return {name: tiers[name] for name in cases}


def _sync(warehouse) -> None:
    engine = _engine(warehouse, adapters=[adapter_by_name("gmail_email")])
    try:
        engine.run()
    finally:
        engine.close()


def _all(cases: dict[str, dict], tier: str) -> dict[str, str]:
    return dict.fromkeys(cases, tier)


def test_a_staff_answer_from_any_help_desk_follows_his_involvement(warehouse):
    cases = {}
    for desk, answer in _DESKS.items():
        cases[f"{desk}-his-case"] = {**answer, "his_thread": True}
        cases[f"{desk}-his-case-copied"] = {**answer, "his_thread": True, **_COPIED}
        if desk != "intercom":  # its older mark needs his part in the case
            cases[f"{desk}-other-case"] = answer
    assert _tiers(warehouse, cases) == {
        name: "direct" if name.endswith("-his-case") else "cc" for name in cases
    }


def test_a_staff_answer_that_names_his_mail_is_direct_in_a_thread_of_its_own(warehouse):
    answer = {**_ZAMMAD_ANSWER, "headers": {**_ZAMMAD_ANSWER["headers"], **_NAMES_HIS_MAIL}}
    assert _tiers(warehouse, {
        "to-him": answer, "copied": {**answer, **_COPIED},
        "own-subject": {**answer, "subject": "Kite desk", "body": answer["body"] + _QUOTE},
        "zendesk-own-subject": {**_ZENDESK_ANSWER, "subject": "Your kites", "headers": {**_ZENDESK, **_NAMES_HIS_MAIL}},
    }) == {"to-him": "direct", "copied": "cc", "own-subject": "direct", "zendesk-own-subject": "direct"}


def test_what_a_help_desk_sends_by_itself_stays_noise_in_his_own_case(warehouse):
    zammad = {"X-Mailer": "Zammad Mail Service"}
    cases = {
        "ticket-confirmation": {**_ZAMMAD_ANSWER, "subject": "Thanks for your inquiry (Two kites) [KITE#7]",
                                "body": "Your request (KITE#7) has been received. The kite desk will look at it.",
                                "headers": {**zammad, **_NAMES_HIS_MAIL, "Auto-Submitted": "auto-replied", "Precedence": "bulk"}},
        "confirmation-by-its-words": {**_ZAMMAD_ANSWER, "headers": {**zammad, **_NAMES_HIS_MAIL},
                                      "body": "Your request (KITE#7) has been received. The kite desk will look at it."},
        "marked-automatic": {**_ZAMMAD_ANSWER, "headers": {**zammad, **_NAMES_HIS_MAIL, "Auto-Submitted": "auto-generated"}},
        # His own comment, read back to him.
        "echo": {**_ZENDESK_ANSWER, "body": _RULE + "Zach Example, Feb 3, 11:35 AM PST\n\nAny news?\n\n"
                 + "-" * 46 + "\nRobin, Feb 2, 9:00 AM PST\n\nSoon."},
        "no-comment-line": {**_ZENDESK_ANSWER, "body": "##- Please type your reply above this line -##\n\nWe are on it."},
        "survey": {**_ZENDESK_ANSWER, "subject": "[Request #7] How would you rate the support you received? Re: Two kites"},
        "survey-by-its-words": {**_ZENDESK_ANSWER, "body": "How would you rate the support you received?\n" + _ZENDESK_ANSWER["body"]},
        "solved": {**_ZENDESK_ANSWER, "subject": "Request solved: Re: Two kites"},
        "to-be-marked": {**_ZENDESK_ANSWER, "body": "We will mark your kite question as solved.\n" + _ZENDESK_ANSWER["body"]},
        "marked-solved": {**_ZENDESK_ANSWER, "body": "Your request (#7) has been marked solved.\n" + _ZENDESK_ANSWER["body"]},
        "closed": {**_ZENDESK_ANSWER, "subject": "[Example Kites] Closed due to inactivity Re: Two kites"},
        "help-bot": {**_ZENDESK_ANSWER, "body": _RULE + "Kite help bot, Feb 3, 11:35 AM PST\n\nThanks for using me."},
        "opened-by-the-desk": {**_ZENDESK_ANSWER, "subject": "A notice about your kites"},
        "case-robot": {**_ANSWER, "headers": {"X-SFDC-EmailCategory": "caseAutoResponseNotification"}},
        "intercom-robot": {**_ANSWER, "headers": {"X-Intercom-Comment-Id": "7", "X-Mailgun-Tag": "user-operator_reply"}},
        "assistant-notice": {**_DESKS["intercom"], "his_thread": False, "body": "The kite is in your basket."},
        "assistant": {**_ZAMMAD_ANSWER, "body": "Hi, I'm an AI assistant. Which kite do you mean?"},
    }
    assert _tiers(warehouse, {name: {"his_thread": True, **case} for name, case in cases.items()}) == _all(cases, "noise")


def test_a_person_answers_him_from_a_role_address(warehouse):
    marketing = {**_FOXMAIL, "from": "Robin <marketing@example-kites.test>"}
    in_thread = {**_ANSWER, "headers": {"X-Mailer": "Apple Mail (2.3)"}, "his_thread": True}
    small_server = {**_ANSWER, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": "<1@example-kites.test>",
                    "body": _ANSWER["body"] + _HIS_WORDS}
    assert _tiers(warehouse, {
        "named": _FOXMAIL, "copied": {**_FOXMAIL, **_COPIED}, "marketing": marketing,
        "typed": {**small_server, "rfc822_message_id": _TYPED},
        "references-only": {**_FOXMAIL, "headers": {"References": f"<other@example.test> {_HIS_ID}", "X-Mailer": "Foxmail 1.2"}},
        "in-thread": in_thread, "small-server": small_server,
        "proton": {**small_server, "headers": {**_NAMES_HIS_MAIL, "Feedback-ID": "1:user:proton"}},
        # Another language's "Re:", and a subject that belongs to the sender.
        "german": {**_FOXMAIL, "subject": "AW: Two kites"}, "new-subject": {**_FOXMAIL, "subject": "About your kites", "body": _ANSWER["body"] + _QUOTE},
    }) == {
        "named": "direct", "copied": "cc", "marketing": "direct", "typed": "direct", "references-only": "direct",
        "in-thread": "direct", "small-server": "direct", "proton": "direct", "german": "direct", "new-subject": "direct",
    }


def test_an_answer_that_gmail_filed_as_a_promotion_reaches_him_from_a_new_thread(warehouse):
    answer = {**_FOXMAIL, "from": "Robin <robin@example-kites.test>", "subject": "Our offer for two kites",
              "body": _ANSWER["body"] + _QUOTE, **_PROMOTIONS}
    assert _tiers(warehouse, {
        "answer": answer, "copied": {**answer, **_COPIED},
        "webmail": {**answer, "headers": {**_NAMES_HIS_MAIL, "User-Agent": "zzyMail/1.2"}},
    }) == {"answer": "direct", "copied": "cc", "webmail": "direct"}


def test_re_in_a_subject_proves_nothing(warehouse):
    """Neither does a header that names no mail of his, nor one whose value is empty."""
    client = {"X-Mailer": "Foxmail 1.2"}
    offer = {**_ANSWER, "from": "Example Kites <offers@example-kites.test>", **_PROMOTIONS}
    cases = {
        "promotion": offer,
        "promotion-from-a-mail-program": {**offer, "headers": client},
        "names-a-stranger": {**offer, "headers": {**client, "In-Reply-To": "<somebody-else@example.test>"}},
        "empty-header": {**offer, "headers": {**client, "In-Reply-To": "", "References": "<>"}},
        "no-brackets": {**offer, "headers": {**client, "In-Reply-To": "his-question@mail.example.test"}},
        "part-of-his-id": {**offer, "headers": {**client, "In-Reply-To": "<his-question@mail>"}},
        "role-address": {**_ANSWER, "headers": client},
    }
    assert _tiers(warehouse, cases) == _all(cases, "noise")


def test_a_robot_that_answers_his_mail_in_his_thread_stays_noise(warehouse):
    """A receipt robot replies to the mail he sent it, so the thread and the headers
    both say that it answers him."""
    robot = {**_ANSWER, "from": "Example Receipts <support@example-kites.test>", "his_thread": True}
    service = {**_NAMES_HIS_MAIL, "X-SES-Outgoing": "2034.01.02", "Feedback-ID": "1.us-east-1:AmazonSES"}
    cases = {
        "receipt": {**robot, "headers": service, "subject": "Re: The slip for your kite", "body": "Your slip is on file."},
        "receipt-by-its-words": {**robot, "headers": _NAMES_HIS_MAIL, "body": "We have got your kite receipt."},
        "automatic-answer": {**robot, "headers": {**_NAMES_HIS_MAIL, "Auto-Submitted": "auto-replied"}},
        "automatic-subject": {**robot, "headers": _NAMES_HIS_MAIL, "subject": "Automatic reply: Two kites"},
        "template-under-its-own-subject": {**robot, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": _TYPED,
                                           "subject": "Your kite has landed!", "body": "Your kite has landed. The bill follows."},
        "template-from-a-team-mailbox": {**robot, "headers": {**_NAMES_HIS_MAIL, "X-Mailer": "Front (1.0; +http://frontapp.com)"},
                                         "subject": "Your kite has landed!", "body": "Your kite has landed. The bill follows."},
        "typed-by-a-robot": {**robot, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": _TYPED,
                             "body": "This is an automated message to say that a person will read your note."},
        "thanks-for-writing": {**robot, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": _TYPED,
                               "body": "Thanks for reaching out! Someone from our team will get back to you soon."},
        "mass-mailing": {**robot, "headers": {**_NAMES_HIS_MAIL, "Precedence": "bulk", "X-Mailer": "Foxmail 1.2"}},
        "one-click": {**robot, "headers": {**_NAMES_HIS_MAIL, "X-Mailer": "Foxmail 1.2", "List-Id": "<k.example.test>",
                                           "List-Unsubscribe-Post": "List-Unsubscribe=One-Click"}},
        "unknown-program": {**robot, "headers": {**_NAMES_HIS_MAIL, "X-Mailer": "PHPMailer 6.1"}},
        "no-program-only-thread": robot,
        "no-reply": {**robot, "headers": {**_NAMES_HIS_MAIL, "X-Mailer": "Foxmail 1.2"}, "from": "no-reply@example-kites.test"},
        "agent": {**robot, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": _TYPED, "from": "example-bot@example.com"},
        "spam": {**_FOXMAIL, "labels": ["SPAM"]},
    }
    assert _tiers(warehouse, cases) == _all(cases, "noise")


def test_only_mail_he_wrote_himself_can_be_answered(warehouse):
    away = {**_away_reply("away", to="support@example-kites.test", at=_EARLIER), "rfc822_message_id": "<away@example.test>"}
    received = {"id": "received", "from": "Robin <robin@example.com>", "subject": "Kites", "rfc822_message_id": "<received@example.test>"}
    program = {"X-Mailer": "Foxmail 1.2"}
    tiers = _gmail_tiers(warehouse, [
        away, received,
        {**_ANSWER, "id": "to-his-away-message", "headers": {**program, "In-Reply-To": "<away@example.test>"}},
        {**_ANSWER, "id": "to-mail-he-got", "headers": {**program, "In-Reply-To": "<received@example.test>"}},
        # He wrote in the thread only after this arrived: it answers nothing of his.
        {**_ANSWER, "id": "before-him", "headers": program},
        _sent_by_zach("before-him", to="support@example-kites.test", at=_NOW + timedelta(hours=1)),
    ])
    assert {tiers[name] for name in ("to-his-away-message", "to-mail-he-got", "before-him")} == {"noise"}


def test_the_headers_of_an_attached_message_prove_nothing(warehouse):
    tiers = _tiers(warehouse, {"outer": {**_ANSWER, "headers": {}}})
    assert tiers == {"outer": "noise"}
    inner = [{"name": "In-Reply-To", "value": _HIS_ID}, {"name": "X-Mailer", "value": "Foxmail 1.2"}]
    warehouse._command(
        "UPDATE @gmail_messages SET payload_json = %s, synced_at = synced_at + interval '1 minute' WHERE message_id = 'outer'",
        (json.dumps({"payload": {"headers": [], "parts": [{"headers": inner}]}}),),
    )
    _sync(warehouse)
    assert warehouse._query("SELECT priority::text FROM @timeline_events WHERE event_id = 'z@x.test|outer'") == [("noise",)]


def test_an_answer_stored_before_his_own_mail_is_corrected_when_that_arrives(warehouse):
    now = datetime.now(tz=UTC)
    first = _gmail_tiers(warehouse, [{**_FOXMAIL, "id": "answer", "at": now - timedelta(hours=1)}])
    assert first == {"answer": "noise"}
    warehouse._command(
        "INSERT INTO @gmail_messages (account,message_id,thread_id,internal_date,from_address,subject,label_ids,"
        "rfc822_message_id,synced_at) VALUES ('z@x.test','his','other',%s,'Zach <z@x.test>','Kites','{SENT}',%s,%s)",
        (now - timedelta(hours=2), _HIS_ID, now),
    )
    _sync(warehouse)
    assert warehouse._query("SELECT priority::text FROM @timeline_events WHERE event_id = 'z@x.test|answer'") == [("direct",)]


def test_a_shared_inbox_notice_is_noise_unless_it_is_for_him(warehouse):
    notice = {"from": '"Robin (Jelly)" <notifications@letsjelly.com>', "subject": "(Example Club) Kite trouble",
              "labels": ["CATEGORY_UPDATES"]}
    quoted = "Robin replied in: Kite trouble\n\nIt is fixed.\n\nOn Mon, Jan 2, 2034 at 9:00 AM Zach Example <z@x.test> wrote:\n> Hi"
    assert _tiers(warehouse, {
        "message": {**notice, "body": "New message from Casey: Kite trouble\n\nMy kite is stuck."},
        "staff-answer": {**notice, "body": "Robin responded to Casey in: Kite trouble\n\nTry a ladder.", "his_thread": True},
        "quotes-him": {**notice, "body": quoted},
        "a-namesake": {**notice, "body": "New message from Zachary Sample: Kite trouble\n\nMy kite is stuck."},
        "joined": {**notice, "body": "New message from Jelly: Zach Example has joined the team!"},
        "assigned": {**notice, "body": "Robin assigned you to: Kite trouble"},
        "mentioned": {**notice, "body": "Robin @mentioned you in: Kite trouble\n\nWhat do you think?"},
        "named": {**notice, "body": "Casey replied in: Kite trouble\n\nHey Zach! Thank you for the ladder."},
        # The same words in another sender's mail.
        "not-the-service": {**notice, "from": "alerts@example.com", "body": "Robin assigned you to: Kite trouble"},
    }) == {"message": "noise", "staff-answer": "noise", "quotes-him": "noise", "a-namesake": "noise", "joined": "noise",
           "assigned": "cc", "mentioned": "cc", "named": "cc", "not-the-service": "noise"}


@pytest.mark.parametrize("payload", ["", "{}", "null", "not json", '{"payload": {"headers": [{"name": "In-Reply-To"'])
def test_a_damaged_payload_leaves_the_mail_where_it_was(warehouse, payload):
    provision_every_table(warehouse)
    warehouse._command(
        "INSERT INTO @gmail_messages (account,message_id,thread_id,internal_date,from_address,subject,payload_json,synced_at) "
        "VALUES ('z@x.test','m','m',%s,'support@example-kites.test','Re: Two kites',%s,%s)", (_NOW, payload, _NOW))
    _sync(warehouse)
    assert warehouse._query("SELECT priority::text FROM @timeline_events") == [("noise",)]


def test_an_answer_to_one_of_his_addresses_is_his_in_another_mailbox(warehouse):
    """He wrote from one account and the answer came to the other, in its own thread."""
    provision_every_table(warehouse)
    headers = json.dumps({"payload": {"headers": [
        {"name": "In-Reply-To", "value": _HIS_ID}, {"name": "X-Mailer", "value": "Foxmail 1.2"}]}})
    for account, message_id, sender, labels, payload, own_id, at in (
        ("z@x.test", "asked", "Zach <z@x.test>", ["SENT"], "{}", _HIS_ID, _EARLIER),
        ("z@other.test", "answered", "support@example-kites.test", ["CATEGORY_PERSONAL"], headers, "<answer@example.test>", _NOW),
    ):
        warehouse._command(
            "INSERT INTO @gmail_messages (account,message_id,thread_id,internal_date,from_address,subject,label_ids,"
            "to_addresses,payload_json,rfc822_message_id,synced_at,body_text) "
            "VALUES (%s,%s,%s,%s,%s,'Re: Two kites',%s,%s,%s,%s,%s,'Yes, by Friday.')",
            (account, message_id, message_id, at, sender, labels, [account], payload, own_id, _NOW))
    _sync(warehouse)
    assert warehouse._query("SELECT priority::text FROM @timeline_events WHERE event_id = 'z@other.test|answered'") == [("direct",)]


def test_the_index_behind_the_answer_rule_exists_before_the_first_sync(warehouse):
    """Without it every candidate reads the whole mailbox, so the timeline builds it
    itself and does not wait for the next mail sync."""
    warehouse.ensure_tables()
    warehouse._command("DROP INDEX @gmail_messages_sent_message_id_idx".replace("@", f'"{warehouse.physical_schema_name("base_gmail")}".'))
    warehouse._ensured_index_names.discard("gmail_messages_sent_message_id_idx")
    warehouse.ensure_timeline_tables()
    assert warehouse._index_exists("gmail_messages_sent_message_id_idx")


def test_a_desk_that_writes_first_is_no_answer(warehouse):
    """A program opens a case under a staff member's name and in the staff's mark: a
    renewal offer, a compliance notice, a welcome. It answers nothing. The same
    software and the same words below a customer's mail are an answer."""
    first = _RULE + "Robin, Feb 3, 11:35 AM PST\n\nYour school still lacks a second kite licence."
    own = "\n\n> On Sun, Jan 1, 2034, Robin &lt;support@example-kites.test&gt; wrote:\n> We filed your kite."
    helpscout = {**_DESKS["help-scout"], "subject": "Re: Your kite is registered"}
    salesforce = _DESKS["salesforce"]
    cases = {
        "zendesk": {**_ZENDESK_ANSWER, "body": first},
        "zendesk-again-after-he-answered": {**_ZENDESK_ANSWER, "body": first, "his_thread": True,
                                            "headers": {**_ZENDESK, "In-Reply-To": "<ABC@zendesk.com>"}},
        "zendesk-two-of-its-own": {**_ZENDESK_ANSWER, "body": first + _LINE + "Robin, Feb 1, 9:00 AM PST\n\nHello."},
        "help-scout-below-its-own-mail": {**helpscout, "body": "Your kite is registered!" + own},
        "salesforce-below-nothing": {**salesforce, "body": "Our kite club would suit you well."},
        "salesforce-names-its-own-mail": {**salesforce, "body": "The next step is a kite test.", "rfc822_message_id": "<2@sfdc.net>",
                                          "headers": {**salesforce["headers"], "In-Reply-To": "<1@sfdc.net>"}},
        "salesforce-below-a-robot": {**salesforce, "body": "The next step is a kite test.\n\n--------------- Original Message "
                                     "---------------\nFrom: Kite Console [console+noreply@example.com]\nNew form"},
        "merged": {**_ZENDESK_ANSWER, "body": _RULE + "Robin, Feb 3, 11:35 AM PST\n\nThis request was closed and merged into 8." + _CUSTOMER},
    }
    answers = {
        "zendesk-answer": {**_ZENDESK_ANSWER, "body": first + _CUSTOMER},
        "help-scout-answer": {**helpscout, "body": "Your kite is registered!" + own.replace("support@example-kites.test", "casey@example.com")},
        "salesforce-answer": {**salesforce, "body": "The next step is a kite test.",
                              "headers": {**salesforce["headers"], "In-Reply-To": "<casey@example.com>"}},
    }
    assert _tiers(warehouse, {**cases, **answers}) == {**_all(cases, "noise"), **_all(answers, "cc")}


def test_a_receipt_in_another_language_stays_noise(warehouse):
    """Sent as a reply that names his mail, through software whose staff mark it carries."""
    words = {
        "zammad": "Guten Tag,\n\nIhre Nachricht zum Drachen ist gestern eingegangen. Bis bald.",
        "otrs": "Bonjour,\n\nNous avons bien reçu votre demande. Un conseiller vous répondra.",
        "freshdesk": "Hola:\n\nHemos recibido su solicitud y la revisaremos pronto.",
        "help-scout": "Olá,\n\nRecebemos a sua mensagem e vamos responder em breve.",
    }
    cases = {desk: {**_DESKS[desk], "headers": {**_DESKS[desk].get("headers", {}), **_NAMES_HIS_MAIL}, "body": text + _HIS_WORDS}
             for desk, text in words.items()}
    small_server = {**_ANSWER, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": "<1@example-kites.test>"}
    for desk, text in words.items():
        cases[f"small-server-{desk}"] = {**small_server, "body": text + _HIS_WORDS}
    # Unknown words, no program and no quote: nothing shows a person.
    cases["small-server-unknown-words"] = {**small_server, "body": "Your kite is on its way through our system."}
    cases["german-subject"] = {**small_server, "subject": "Automatische Antwort: Two kites", "body": "Ich bin im Urlaub." + _HIS_WORDS}
    people = {
        "german": {**_FOXMAIL, "body": "Ja, zwei Drachen bis Freitag. Welche Farbe?"},
        "french": {**small_server, "body": "Oui, deux cerfs-volants pour vendredi." + _HIS_WORDS},
    }
    assert _tiers(warehouse, {**cases, **people}) == {**_all(cases, "noise"), **_all(people, "direct")}


def test_a_robots_words_in_a_persons_signature_do_not_count(warehouse):
    signatures = {
        "picture": "\n\nRobin\n[Logo Description automatically generated]",
        "answer-time": "\n\nBest regards,\nRobin\nWe reply to every message within 24 hours.",
        "rating": "\n\n-- \nRobin\nHow would you rate our service?",
    }
    people = {name: {**_FOXMAIL, "body": _ANSWER["body"] + text} for name, text in signatures.items()}
    robots = {
        "answer-time-in-the-text": {**_FOXMAIL, "body": "We reply to every message within 24 hours.\n\nBest regards,\nRobin"},
        "automatic-below-the-name": {**_FOXMAIL, "body": "Hello!\n\nBest regards,\nRobin\nThis is an automated message."},
        "only-quoted-mail": {**_FOXMAIL, "body": "\n" + _HIS_WORDS},
    }
    assert _tiers(warehouse, {**people, **robots}) == {**_all(people, "direct"), **_all(robots, "noise")}


def test_the_company_that_hosts_a_mailbox_is_no_sending_service(warehouse):
    """It tags what a person types in its webmail as a mass mailer tags a campaign."""
    supplier = {**_ANSWER, "labels": ["CATEGORY_PERSONAL"], "rfc822_message_id": "<1.2@example-kites.test>"}
    tags = {"hostinger": "k1:example-kites.test:hmail", "titan": "1a:example-kites.test:ssnet",
            "alias": "R:1a-2b:anonaddy", "proton": "1:user:proton"}
    people = {name: {**supplier, "headers": {**_NAMES_HIS_MAIL, "Feedback-ID": tag}} for name, tag in tags.items()}
    hosted = people["hostinger"]
    robots = {
        "campaign": {**supplier, "headers": {**_NAMES_HIS_MAIL, "Feedback-ID": "1:2:3:mailer"}, "body": _ANSWER["body"] + _HIS_WORDS},
        "names-nothing": {**hosted, "headers": {"Feedback-ID": tags["hostinger"]}},
        "marked-automatic": {**hosted, "headers": {**hosted["headers"], "Auto-Submitted": "auto-replied"}},
        "receipt": {**hosted, "body": "Your message has been received."},
    }
    assert _tiers(warehouse, {**people, "copied": {**hosted, **_COPIED}, **robots}) == {
        **_all(people, "direct"), "copied": "cc", **_all(robots, "noise")}


def test_more_software_in_which_staff_answer_him(warehouse):
    comment = {**_ANSWER, "headers": {"X-SFDC-EmailCategory": "apiSingleMail"}, "his_thread": True,
               "body": "A new comment has been added to your case\nRobin Feb 3 at 11:35 AM\nThe new kite ships today."}
    code_host = {**_ANSWER, "rfc822_message_id": "<discussions/1a/comments/2@github.com>",
                 "headers": {**_NAMES_HIS_MAIL, "Precedence": "list", "X-SG-EID": "1"}}
    own_thread = {**_ZENDESK_ANSWER, "his_thread": True, "body": _RULE + "Robin, Feb 3, 11:35 AM PST\n\nThe new kite ships today."}
    people = {
        "salesforce-comment": comment, "code-host": code_host,
        "hubspot-inbox": {**_ANSWER, "rfc822_message_id": "<1-2@bf.hubspot-inbox.com>", "headers": {**_NAMES_HIS_MAIL, "X-HS-CID": "1"}},
        "eudora": {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "X-Mailer": "QUALCOMM Windows Eudora Version 1.2"}},
        "zendesk-years-ago": {**_ZENDESK_ANSWER, "his_thread": True, "headers": {"X-Mailer": "Zendesk Mailer", "Auto-Submitted": "auto-generated"}},
        "zendesk-in-his-thread": {**own_thread, "headers": {**_ZENDESK, "X-Delivery-Context": "event-id-1"}},
    }
    robots = {
        "salesforce-notice": {**comment, "body": "The status page of your kite is ready."},
        "code-host-notice": {**code_host, "rfc822_message_id": "<notice/1@github.com>"},
        "campaign": {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "X-HS-CID": "1"}},
        "zendesk-rule": {**own_thread, "headers": {**_ZENDESK, "X-Delivery-Context": "rule-7-event-id-1"}},
    }
    assert _tiers(warehouse, {**people, **robots}) == {**_all(people, "direct"), **_all(robots, "noise")}


def test_every_mail_program_mailbox_host_and_desk_the_rule_knows(warehouse):
    """Beside a header that names his mail, the name alone shows a person: no quote here."""
    programs = [
        "iPhone Mail (15A1)", "iPad Mail (15A1)", "Microsoft Outlook 16.0", "Superhuman Desktop (2034)", "Airmail (1)",
        "Mailspring", "Polymail", "Zoho Mail", "Open-Xchange Mailer v1", "YaMail 6", "Mail.Ru Mailer 1.0",
        "MessagingEngine.com Webmail Interface", "Roundcube Webmail/1.2", "Internet Messaging Program (IMP) Horde 5",
        "SquirrelMail/1.4", "MailMate (1.13)", "eM_Client/8.2", "K-9 Mail for Android", "Evolution 3.36",
        "Mutt/1.10", "KMail/5.1", "SogoMail 1.0", "Mozilla/5.0 (X11) Thunderbird/60.0", "Mozilla Thunderbird",
        "Microsoft-MacOutlook/16.0", "Outlook for iOS and Android",
    ]
    people = {program: {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "User-Agent": program}} for program in programs}
    for host in ("fastmail", "protonmail", "duckcom", "purelymail"):
        people[host] = {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "Feedback-ID": f"1a:{host}"}}
    people |= {
        "cerb": {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "X-Mailer": "Cerb 1.2"}},
        "salesforce-author": {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "X-SFDC-EmailCategory": "emailAuthorEmail"}},
        "groove": {**_ANSWER, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": "<1@groovehq.com>"},
    }
    unknown = {"unknown": {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "User-Agent": "ExampleMailer 1.0"}}}
    # An older rule reads Intercom's current mark first, and counts only his mail in the same thread.
    intercom = {"intercom": {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, "X-Intercom-Comment-Id": "7",
                                                    "X-Intercom-Notification-Reason": "support_email"}}}
    intercom["intercom-his-thread"] = {**intercom["intercom"], "his_thread": True}
    assert _tiers(warehouse, {**people, **unknown, **intercom}) == {
        **_all(people, "direct"), **_all(unknown, "noise"), "intercom": "cc", "intercom-his-thread": "direct"}


def test_a_name_that_only_holds_a_known_one_is_no_mark_of_a_person(warehouse):
    """"BulkMailer" holds "KMail". Each case names his mail and quotes nothing, so the
    mark alone would carry it to him."""
    names = [
        "Foxmail", "Apple Mail", "iPhone Mail", "iPad Mail", "Outlook", "Thunderbird", "Superhuman", "Airmail", "Mailspring",
        "Polymail", "Zoho Mail", "Open-Xchange", "YaMail", "Mail.Ru", "MessagingEngine.com Webmail", "zzyMail", "Roundcube",
        "Horde", "SquirrelMail", "MailMate", "eM_Client", "K-9 Mail", "Evolution", "Mutt", "KMail", "SogoMail", "Eudora",
        "Zammad", "Desk.com", "osTicket", "Cerb ", "Front (",
    ]
    # "Cerb " and "Front (" end in a character that already ends the name.
    programs = ["BulkMailer 3", "QuickMail Pro", "ZuckMail [version 2]", "Mozilla/5.0 (compatible; ExampleBot/1.0)",
                *(f"Bulk{name} 2" for name in names), *(f"{name}er 2" for name in names if name[-1].isalnum())]
    cases = {program: {"X-Mailer": program} for program in programs}
    cases |= {f"tag-{host}": {"Feedback-ID": f"1a:{host}er"} for host in
              ("user:proton", "fastmail", "protonmail", "duckcom", "purelymail", "hmail", "ssnet", "anonaddy")}
    cases |= {f"tag-not-last-{host}": {"Feedback-ID": f"1a:{host}:campaign"} for host in ("fastmail", "hmail")}
    cases |= {"quick-action": {"X-SFDC-EmailCategory": "quickActionEmailBatch"}, "author": {"X-SFDC-EmailCategory": "emailAuthorship"}}
    mail = {name: {**_ANSWER, "headers": {**_NAMES_HIS_MAIL, **headers}} for name, headers in cases.items()}
    ids = ["nothelpscout.net", "helpscout.net.example.test", "notgroovehq.com", "nothubspot-inbox.com", "nototrs.example.test"]
    mail |= {at: {**_ANSWER, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": f"<1@{at}>"} for at in ids}
    # A page of comments counts only in Zendesk's own mail.
    mail["zendesk"] = {**_ZENDESK_ANSWER, "headers": {**_ZENDESK, **_NAMES_HIS_MAIL, "X-Mailer": "Zendesk Mailers"}}
    assert _tiers(warehouse, mail) == _all(mail, "noise")


def test_words_below_the_newest_comment_are_not_the_answers(warehouse):
    """An old receipt, Zach's own words and the title he gave his mail stand on the page
    of every later answer."""
    newest = _RULE + "Robin, Feb 3, 11:35 AM PST\n\nThe new kite ships today."
    receipt = "We have received your request. This is an automated message."
    named = {"headers": {**_ZENDESK, **_NAMES_HIS_MAIL}}
    small_server = {**_ANSWER, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": "<1@example-kites.test>"}
    people = {
        "old-receipt": {**_ZENDESK_ANSWER, **named, "body": newest + _LINE + f"Example Kites, Feb 1, 9:00 AM PST\n\n{receipt}"},
        "his-own-comment": {**_ZENDESK_ANSWER, **named, "body": newest + _LINE + "Zach Example, Feb 1, 9:00 AM PST\n\nI received your email."},
        "starred": {**_ZENDESK_ANSWER, **named, "body": f"*Robin* (Example Kites) Jan 9, 11:15 AM PST\n\nIt ships today.\n\n*Example Kites* Jan 8, 8:00 AM PST\n\n{receipt}"},
        "outlook-quote": {**small_server, "body": f"{_ANSWER['body']}\n\nFrom: Zach Example <z@x.test>\nSent: Monday\nSubject: Kites\n\n{receipt}"
                          + _HIS_WORDS},
        "german-quote": {**small_server, "body": f"{_ANSWER['body']}\n\nAm 02.01.2034 09:00, Zach <z@x.test> schrieb:\n{receipt}" + _HIS_WORDS},
        "his-title": {**_ZENDESK_ANSWER, **named, "body": newest + _CUSTOMER, "subject": "[Example Kites] Re: Feedback about your kite survey"},
        "his-title-from-a-program": {**_FOXMAIL, "subject": "Re: Request received: how was your kite?"},
    }
    robots = {
        "newest-is-a-receipt": {**_ZENDESK_ANSWER, **named, "body": _RULE + f"Example Kites, Feb 3, 9:00 AM PST\n\n{receipt}" + _CUSTOMER},
        "receipt-above-the-page": {**_ZENDESK_ANSWER, **named, "body": f"{receipt}\n\n{newest}" + _CUSTOMER},
        "its-own-title": {**_ZENDESK_ANSWER, **named, "body": newest + _CUSTOMER, "subject": "Request received: Re: Two kites"},
    }
    assert _tiers(warehouse, {**people, **robots}) == {**_all(people, "direct"), **_all(robots, "noise")}


def test_his_words_on_the_page_are_his_part_in_the_case(warehouse):
    """He opened the case in a web form: no mail of his is stored, but the answer prints
    what he wrote. A case that software opened in his name is not one he wrote in."""
    answer = _RULE + "Robin, Feb 3, 11:35 AM PST\n\nThe new kite ships today."
    sent = "\n\n--------------- Original Message ---------------\nFrom: Zach Example [z@x.test]\nSent: 1/2/2034 9:00 AM\nTo: {to}\nSubject: Two kites\n\nTwo kites?"
    his = {
        "zendesk": {**_ZENDESK_ANSWER, "body": answer + _LINE + "Zach Example, Feb 2, 9:00 AM PST\n\nMy kite is broken."},
        "zendesk-starred": {**_ZENDESK_ANSWER, "body": "*Robin* (Example Kites) Jan 9, 11:15 AM PST\n\nIt ships today.\n\n*Zach* Jan 8, 8:00 AM PST\n\nMy kite is broken."},
        "otrs": {**_DESKS["otrs"], "body": "The kite flies again.\n\n02.01.2034 09:00 - z@x.test schrieb:\n> Two kites?"},
        "help-scout": {**_DESKS["help-scout"], "body": "-- Please reply above this line --\n\nIt ships today.\n\n> On Mon, Jan 2, 2034, Zach Example wrote:\n> Two kites?"},
        "salesforce": {**_DESKS["salesforce"], "body": _ANSWER["body"] + sent.format(to="support@example-kites.test")},
    }
    others = {
        "opened-in-his-name": {**_DESKS["salesforce"], "body": _ANSWER["body"] + sent.format(to="")},
        "customer": {**_ZENDESK_ANSWER, "body": answer + _CUSTOMER},
        "namesake": {**_DESKS["otrs"], "body": "The kite flies again.\n\n02.01.2034 09:00 - zach@example.com schrieb:\n> Two kites?"},
        "copied": {**his["zendesk"], **_COPIED},
    }
    assert _tiers(warehouse, {**his, **others}) == {**_all(his, "direct"), **_all(others, "cc")}


def test_an_acknowledgement_that_looks_typed_stays_noise(warehouse):
    """From a role address, as a reply to his mail, with nothing that says "automatic".
    An id from Gmail does not show a person; a quote of his mail does more, and the words
    decide the rest."""
    words = {
        "ticket": "Your ticket number is 4431. Our team will be in touch shortly.",
        "in-touch": "Thanks for getting in touch! A member of our team will reply as soon as possible.",
        "status": "The status of your request 4431 changed from Open to In Progress.",
        "payment": "Receipt\n\nTotal paid: $40.00\nCard ending 1234",
        "away": "I am out of the office until Monday.",
        "away-soon": "Hello,\n\nI will be out of the office until Monday.",
        "someone": "Someone from our team will contact you.",
        "assigned": "Your case has been assigned to Robin.",
        "unread-mailbox": "This mailbox is not monitored.",
    }
    typed = {**_ANSWER, "headers": _NAMES_HIS_MAIL, "rfc822_message_id": _TYPED}
    cases = {}
    for name, text in words.items():
        cases[name] = {**typed, "body": text}
        cases[f"{name}-with-a-quote"] = {**typed, "body": text + _HIS_WORDS}
        cases[f"{name}-from-a-program"] = {**_FOXMAIL, "body": text}
    cases["unknown-words"] = {**typed, "body": "Kite 4431 is now with our workshop."}
    for language, text in {"dutch": "Beste klant,\n\nWij hebben uw bericht ontvangen en nemen contact met u op.",
                           "italian": "Abbiamo ricevuto la tua richiesta. Ti risponderemo presto."}.items():
        cases[language] = {**_ZAMMAD_ANSWER, "his_thread": True, "body": text}
    people = {
        "answer": "Your ticket is on its way, and the team will bring two kites.",
        "handover": "Please note that I will be out of the office in May. Casey minds your kites.",
        "team": "Someone from our team will bring two kites on Friday.",
    }
    people = {name: {**typed, "body": text + _HIS_WORDS} for name, text in people.items()}
    assert _tiers(warehouse, {**cases, **people}) == {**_all(cases, "noise"), **_all(people, "direct")}


def test_an_answer_within_seconds_of_his_mail_is_a_robots(warehouse):
    """Whatever its language, its program or its quote."""
    cases = {
        "desk": {**_ZAMMAD_ANSWER, "headers": {**_ZAMMAD_ANSWER["headers"], **_NAMES_HIS_MAIL}, "body": "Köszönjük a levelét."},
        "program": {**_FOXMAIL, "body": "Köszönjük a levelét." + _HIS_WORDS},
    }
    at_once = {f"{name}-at-once": {**case, "at": _EARLIER + timedelta(seconds=9)} for name, case in cases.items()}
    later = {f"{name}-later": {**case, "at": _EARLIER + timedelta(minutes=2)} for name, case in cases.items()}
    assert _tiers(warehouse, {**at_once, **later}) == {**_all(at_once, "noise"), **_all(later, "direct")}
