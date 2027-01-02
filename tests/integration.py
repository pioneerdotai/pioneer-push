"""Exercise the real binary against an isolated PostgreSQL database and local Expo."""

import json
import os
import secrets
import socket
import subprocess
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.getenv("PUSH_BINARY", ROOT / "target/debug/pioneer-push"))
PROJECT = str(uuid.uuid4())
ADMIN = os.getenv("TEST_PG_ADMIN", "postgresql://127.0.0.1/postgres")
DBNAME = "push_test_" + uuid.uuid4().hex
DB = ADMIN.rsplit("/", 1)[0] + "/" + DBNAME
messages, tickets, outcomes, batches = [], {}, {}, []
schema = json.loads((ROOT / "docs/openapi.json").read_text())
types = schema["components"]["schemas"]["EventType"]["enum"]


def uid():
    return str(uuid.uuid4())


def key():
    return secrets.token_urlsafe(32)


def sql(query, database=DB):
    return subprocess.check_output(
        ["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1", database, "-c", query], text=True
    ).strip()


def wait(fn, seconds=12):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = fn()
        if value:
            return value
        time.sleep(0.08)
    raise AssertionError(f"condition not met at {fn.__code__.co_firstlineno}")


class Expo(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        assert "Authorization" not in self.headers
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        code = 200
        if self.path == "/--/api/v2/push/send":
            assert 1 <= len(body) <= 100
            batches.append(len(body))
            replies = []
            for msg in body:
                assert msg["ttl"] >= 0
                data = msg["data"]
                event = data.get("eventId", data.get("attemptId"))
                messages.append(msg)
                if data["kind"] == "verify":
                    assert msg["contentAvailable"] and "body" not in msg
                result = outcomes.get(event, [])
                mode = result.pop(0) if result else "ok"
                if isinstance(mode, threading.Event):
                    assert mode.wait(timeout=6)
                    mode = "ok"
                if type(mode) is int:
                    code = mode
                if mode == "ok":
                    ticket = uid()
                    tickets[event] = ticket
                    replies.append({"status": "ok", "id": ticket})
                else:
                    replies.append({"status": "error", "details": {"error": mode}})
            payload = {"data": replies}
        else:
            assert self.path == "/--/api/v2/push/getReceipts"
            payload = {
                "data": {
                    t: outcomes.get(t, {"status": "ok"})
                    for t in body["ids"]
                    if outcomes.get(t, True)
                }
            }
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(payload).encode())


def call(method, path, token=None, body=None, expect=200, url=None):
    h = {"Content-Type": "application/json"}
    if token:
        h["Authorization"] = "Bearer " + token
    req = Request(
        (url or base) + path,
        None if body is None else json.dumps(body).encode(),
        h,
        method=method,
    )
    try:
        res = urlopen(req, timeout=8)
    except HTTPError as error:
        res = error
    with res:
        raw = res.read()
        assert res.status == expect, (method, path, res.status, raw[:180], expect)
        if not raw:
            return None
        if path == "/metrics":
            return raw.decode()
        data = json.loads(raw)
        if expect >= 400:
            assert set(data) == {"code", "requestId"}
            uuid.UUID(data["requestId"])
            if expect == 503 and path in ("/v1/devices/register", "/v1/devices/token"):
                assert int(res.headers["Retry-After"]) == 60
            if expect == 429:
                assert int(res.headers["Retry-After"]) > 0
        if path.startswith("/v1/"):
            validate_exchange(method, path, body, data, expect)
        return data


def validate_exchange(method, path, body, data, status):
    # With uv, also check real HTTP envelopes against the versioned contract.
    if not validator:
        return
    if path.startswith("/v1/subscriptions/"):
        path = "/v1/subscriptions/{subscriptionId}"
    op = schema["paths"][path][method.lower()]
    if status < 400 and body is not None:
        check(op["requestBody"]["content"]["application/json"]["schema"], body)
    result = op["responses"][str(status)]
    if "$ref" in result:
        result = schema["components"]["responses"][str(status)]
    check(result["content"]["application/json"]["schema"], data)


def check(s, data):
    jsonschema.Draft202012Validator(
        {"components": schema["components"], "allOf": [s]},
        format_checker=jsonschema.FormatChecker(),
    ).validate(data)


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start():
    global base
    address = f"127.0.0.1:{port()}"
    base = "http://" + address
    proc = subprocess.Popen(
        [BIN], env=dict(env, PUSH_BIND=address), stdout=log, stderr=log
    )
    servers.append(proc)

    def alive():
        assert proc.poll() is None, "startup failed"
        try:
            call("GET", "/health/live")
            return True
        except OSError:
            return False

    wait(alive)
    call("GET", "/health/ready")
    return base


def stop():
    for proc in servers:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=30)


def begin(token, address, rotate=False, platform="ios"):
    path = "/v1/devices/token" if rotate else "/v1/devices/register"
    method = "PUT" if rotate else "POST"
    body = {
        "projectId": PROJECT,
        "platform": platform,
        "attemptId": uid(),
        "expoPushToken": address,
    }
    response = call(method, path, token, body, 202)
    assert response.keys() == {"attemptId", "expiresAt"}
    assert call(method, path, token, body, 202) == response
    data = wait(
        lambda: next(
            (
                x["data"]
                for x in messages
                if x["data"].get("attemptId") == body["attemptId"]
            ),
            None,
        )
    )
    assert (
        len([m for m in messages if m["data"].get("attemptId") == body["attemptId"]])
        == 1
    )
    return {"attemptId": data["attemptId"], "nonce": data["nonce"]}


def register(token, address, rotate=False, platform="ios"):
    proof = begin(token, address, rotate, platform)
    path = "/v1/devices/verify"
    call("POST", path, key(), proof, 401)
    call("POST", path, token, dict(proof, nonce=key()), 401)
    result = call("POST", path, token, proof)
    assert result == call("POST", path, token, proof)
    return result


def subscribe(token):
    sub, sender = uid(), key()
    data = {"subscriptionId": sub, "sendToken": sender}
    one = call("POST", "/v1/subscriptions", token, data)
    assert (
        one["revision"] == 1 and call("POST", "/v1/subscriptions", token, data) == one
    )
    return sub, sender


def event(sub):
    return {
        "subscriptionId": sub,
        "eventId": uid(),
        "type": "task.completed",
        "expiresAt": int(time.time()) + 900,
    }


def status(job):
    return sql(f"select status from delivery where id='{job}'")


def done(job, target):
    wait(lambda: status(job) == target)


def receipt(job, mode="ok"):
    done(job, "waiting")
    ticket = sql(
        f"select ticket from expo_attempt where delivery_id='{job}' and status='waiting'"
    )
    if mode != "ok":
        outcomes[ticket] = (
            {"status": "error", "details": {"error": mode}} if mode else None
        )
    sql(f"update expo_attempt set receipt_due=0 where ticket='{ticket}'")
    return ticket


def check_upgrade():
    # Simulate the previous installation using generated records only.
    import hashlib

    legacy = (ROOT / "migrations/001_push.sql").read_text()
    checksum = hashlib.sha256(legacy.encode()).hexdigest()
    previous_types = [t for t in types if t != "message.mentioned"]
    sql(legacy)
    sql(f"""
        CREATE TABLE push_schema(version int PRIMARY KEY, checksum bytea NOT NULL);
        INSERT INTO push_schema VALUES(1,decode('{checksum}','hex'));
        INSERT INTO push_project(project_id) VALUES ('{PROJECT}');
        INSERT INTO push_device(id,digest,address,platform,kinds,updated_at) VALUES
        (gen_random_uuid(),decode('01','hex'),'all','ios','{json.dumps(previous_types)}',1),
        (gen_random_uuid(),decode('02','hex'),'custom','android','["task.failed"]',1);
        INSERT INTO delivery(id,event_id,kind,context,suppressed,status,expires_at,created_at,due_at)
        VALUES (gen_random_uuid(),gen_random_uuid(),'verify','legacy-sentinel',false,'accepted',1,0,0)
    """)
    for _ in range(2):
        subprocess.run([BIN, "migrate"], env=env, check=True, stdout=log, stderr=log)
    assert (
        sql(
            "select count(*) from information_schema.columns where table_name='delivery' and column_name='context'"
        )
        == "0"
    )
    assert sql("select count(*) from delivery") == "1"
    assert sql("select count(*) from push_schema") == "4"
    assert json.loads(sql("select kinds from push_device where address='all'")) == types
    assert json.loads(sql("select kinds from push_device where address='custom'")) == ["task.failed"]
    print("v1 upgrade and repeated migration OK", flush=True)


def check_relay():
    first, second = start(), start()
    owner = key()
    register(owner, "ExpoPushToken[relay]")
    sub, sender = subscribe(owner)
    path = "/v1/notifications"
    marker = "push-private-marker"

    def send(body, code=202, url=None):
        reply = call("POST", path, sender, body, code, url)
        assert marker not in json.dumps(reply)
        return reply

    def sent(body):
        return [m for m in messages if m["data"].get("eventId") == body["eventId"]]

    def check_storage():
        tables = sql(
            "SELECT tablename FROM pg_tables WHERE schemaname='public'"
        ).splitlines()
        assert "delivery" in tables and "expo_attempt" in tables
        for table in tables:
            assert marker not in sql(f'SELECT row_to_json(t) FROM "{table}" t')
        assert marker not in call("GET", "/metrics")

    payload = {
        "kind": "verify",
        "type": "inside",
        "eventId": "different",
        "thread": {"title": marker + "-payload", "items": [True, None, 42]},
    }
    options = {
        "title": marker + " 🔔" * 80,
        "subtitle": marker + "-subtitle",
        "body": marker + " — готово",
        "sound": "custom.wav",
        "badge": 0,
        "categoryId": "REVIEW",
        "channelId": "builds",
        "icon": "build",
        "richContent": {"image": "https://example.invalid/" + marker},
        "priority": "high",
        "collapseId": "c1",
        "tag": "a1",
        "threadId": "thread",
        "mutableContent": True,
        "contentAvailable": True,
        "interruptionLevel": "time-sensitive",
        "targetContentId": "screen",
        "relevanceScore": 0.6,
        "filterCriteria": "f",
    }
    alert = dict(event(sub), **options, data=payload, ttl=75)
    result = send(alert, url=first)
    assert send(alert, url=second) == result
    assert len(sent(alert)) == 1
    msg = sent(alert)[0]
    assert all(msg[k] == v for k, v in options.items())
    assert msg["to"] == "ExpoPushToken[relay]" and msg["ttl"] == 75
    assert msg["data"] == {
        "v": 1,
        "kind": "event",
        "type": alert["type"],
        "eventId": alert["eventId"],
        "subscriptionId": sub,
        "payload": payload,
    }
    if validator:
        check(schema["x-expo-data"]["event"], msg["data"])
    send({k: alert[k] for k in event(sub)}, 409)
    check_storage()
    receipt(result["deliveryId"])
    done(result["deliveryId"], "accepted")
    assert send(alert) == result and len(sent(alert)) == 1
    mention = dict(event(sub), type="message.mentioned", title=marker, body="Hello",
                   data={"threadId": "thread", "turnId": "turn"})
    accepted = send(mention)
    assert send(mention) == accepted and len(sent(mention)) == 1
    assert sent(mention)[0]["data"]["payload"] == mention["data"]
    check_storage()
    receipt(accepted["deliveryId"])
    done(accepted["deliveryId"], "accepted")
    # Hold one real HTTP request open until the other replica has seen its lease.
    parallel = dict(event(sub), title=marker + "-parallel", data=payload)
    release = threading.Event()
    outcomes[parallel["eventId"]] = [release]
    with ThreadPoolExecutor(max_workers=2) as pool:
        pending = pool.submit(send, parallel, 202, first)
        try:
            wait(lambda: sent(parallel))
            send(parallel, 503, second)
            check_storage()
        finally:
            release.set()
        assert pending.result() == send(parallel, 202, second)
    assert len(sent(parallel)) == 1
    silent = dict(event(sub), data=payload, priority="normal", ttl=0)
    send(silent)
    (single,) = sent(silent)
    assert set(single) == {"to", "data", "contentAvailable", "priority", "ttl"}
    assert (
        single["contentAvailable"]
        and single["data"]["payload"] == payload
        and single["ttl"] == 0
    )
    failed_receipt = dict(event(sub), data=payload)
    original = send(failed_receipt)
    receipt(original["deliveryId"], "MessageTooBig")
    done(original["deliveryId"], "failed")
    assert send(failed_receipt) == original and len(sent(failed_receipt)) == 1
    legacy = dict(event(sub), context=marker + "-context")
    send(legacy)
    assert sent(legacy)[0]["title"] == legacy["context"] and sent(legacy)[0]["body"]
    for bad in (
        {"richContent": {"image": 1}},
        {"data": []},
        {"priority": "other"},
        {"title": "a", "context": "b"},
        {"to": "another"},
    ):
        send(dict(event(sub), **bad), 400)

    retry = dict(event(sub), body=marker + "-retry", data=payload)
    outcomes[retry["eventId"]] = [503]
    send(retry, 503)
    check_storage()
    stop()
    sql("update delivery set due_at=0 where relay and status='queued'")
    start()
    time.sleep(1.7)
    assert len(sent(retry)) == 1
    send(retry)
    assert len(sent(retry)) == 2 and all(
        m["body"] == retry["body"] for m in sent(retry)
    )
    huge = dict(event(sub), title=marker + "-large")
    outcomes[huge["eventId"]] = ["MessageTooBig"]
    send(huge, 413)
    send(huge, 413)
    assert len(sent(huge)) == 1
    sql("update push_project set paused_reason='operator'")
    paused = dict(event(sub), body=marker + "-pause")
    send(paused, 503)
    assert not sent(paused)
    sql("update push_project set paused_reason=null")

    # Dismissals are sender-only control messages, independent of alert choices.
    kind = "notification.dismiss"
    settings = "/v1/devices/settings"
    choices = dict(enabled=True, expectedRevision=0, locale="en", enabledTypes=[])
    call("PUT", settings, owner, dict(choices, enabledTypes=[kind]), 400)
    call("PUT", settings, owner, choices)
    ids = [alert["eventId"], mention["eventId"]] + [uid() for _ in range(46)]
    dismiss = dict(event(sub), type=kind, data={"eventIds": ids})
    call("POST", path, owner, dismiss, 403)
    _, other_sender = subscribe(owner)
    call("POST", path, other_sender, dismiss, 403)
    send(dict(dismiss, expiresAt=int(time.time()) + 3615), 400)
    send(dict(dismiss, expiresAt=int(time.time()) - 1), 410)
    send(dict(event(sub), type=kind), 400)
    for extra in ("title", "context", "sound", "priority", "_contentAvailable", "ttl"):
        send({**dismiss, extra: options.get(extra, True)}, 400)
    for bad in (
        {},
        {"eventIds": []},
        {"eventIds": [1]},
        {"eventIds": ["not-a-uuid"]},
        {"eventIds": [dismiss["eventId"]]},
        {"eventIds": [ids[0], ids[0].upper()]},
        {"eventIds": ids + [uid()]},
        {"eventIds": ids, "subscriptionId": sub},
    ):
        send(dict(dismiss, data=bad), 400)
    assert not sent(dismiss)
    result = send(dismiss)
    assert result["result"] == "queued" and send(dismiss) == result
    send(dict(dismiss, type="task.completed"), 409)
    send(dict(dismiss, expiresAt=dismiss["expiresAt"] + 1), 409)
    (msg,) = sent(dismiss)
    assert set(msg) == {"to", "data", "_contentAvailable", "priority", "ttl"}
    assert msg["_contentAvailable"] is True and msg["priority"] == "normal"
    assert msg["to"] == "ExpoPushToken[relay]" and 0 < msg["ttl"] <= 900
    assert msg["data"] == {
        "kind": "event",
        "v": 1,
        "subscriptionId": sub,
        "eventId": dismiss["eventId"],
        "type": kind,
        "payload": {"eventIds": ids},
    }
    if validator:
        check(schema["x-expo-data"]["event"], msg["data"])
    assert ids[2] not in sql("SELECT row_to_json(t) FROM delivery t")
    call("PUT", settings, owner, dict(choices, enabled=False, expectedRevision=1))
    disabled = dict(dismiss, eventId=uid(), data={"eventIds": [ids[0]]})
    assert send(disabled)["result"] == "suppressed" and not sent(disabled)
    call("PUT", settings, owner, dict(choices, expectedRevision=2, enabledTypes=types))
    assert send(disabled)["result"] == "suppressed" and not sent(disabled)
    call(
        "PUT",
        "/v1/subscriptions/" + sub,
        owner,
        {"enabled": False, "expectedRevision": 1},
    )
    assert send(paused)["result"] == "suppressed" and not sent(paused)
    muted = dict(dismiss, eventId=uid())
    assert send(muted)["result"] == "suppressed" and not sent(muted)
    call("DELETE", "/v1/subscriptions/" + sub, owner, expect=204)
    send(dict(dismiss, eventId=uid()), 410)
    check_storage()
    print(
        "rich alerts, background data, transient relay, restart, errors and storage OK",
        flush=True,
    )


def run():
    global base
    one = start()
    two = start()
    a, b = key(), key()
    me, verify = "/v1/devices/me", "/v1/devices/verify"
    notify, subs = "/v1/notifications", "/v1/subscriptions/"
    settings = "/v1/devices/settings"
    call("GET", me, None, expect=401)
    call("POST", notify, a, {"extra": True}, 400)
    call("POST", notify, a, {"huge": "a" * 17000}, 413)
    call(
        "POST",
        "/v1/devices/register",
        a,
        {
            "projectId": uid(),
            "platform": "ios",
            "attemptId": uid(),
            "expoPushToken": "ExpoPushToken[test]",
        },
        403,
    )
    first = register(a, "ExpoPushToken[first]")
    assert first["settings"]["enabledTypes"] == types
    pending = begin(key(), "ExpoPushToken[none]")
    assert pending["nonce"]
    denied = key()
    call(
        "POST",
        "/v1/devices/register",
        denied,
        {
            "projectId": PROJECT,
            "attemptId": uid(),
            "platform": "android",
            "expoPushToken": "ExpoPushToken[none]",
        },
        429,
    )
    expired = begin(denied, "ExpoPushToken[expired]")
    sql(f"update device_attempt set expires_at=0 where id='{expired['attemptId']}'")
    call("POST", verify, denied, expired, 410)
    proof = begin(b, "ExpoPushToken[bad]")
    for _ in range(3):
        call("POST", verify, b, dict(proof, nonce=key()), 401)
    call("POST", verify, b, proof, 410)
    other = register(b, "ExponentPushToken[second]", platform="android")
    assert first["deviceId"] != other["deviceId"]
    sub, sender = subscribe(a)
    sub2, sender2 = subscribe(a)
    path = subs + sub
    assert call("GET", path, sender)["active"]
    call("GET", path, sender2, expect=403)
    call("DELETE", path, b, expect=403)
    call("POST", notify, a, event(sub), 403)
    call("POST", notify, sender2, event(sub), 403)
    call("GET", me, sender, expect=401)
    third = uid()
    call("POST", "/v1/subscriptions", a, {"subscriptionId": third, "sendToken": a}, 409)
    call(
        "POST",
        "/v1/subscriptions",
        b,
        {"subscriptionId": third, "sendToken": sender},
        409,
    )
    print(
        "registration, verification, roles and independent subscriptions OK", flush=True
    )

    change = {
        "expectedRevision": 0,
        "enabled": True,
        "locale": "ru",
        "enabledTypes": types,
    }
    updated = call("PUT", settings, a, change)
    assert updated["revision"] == 1 and call("PUT", settings, a, change) == updated
    call("PUT", settings, a, dict(change, locale="de"), 409)
    call("PUT", settings, a, dict(change, enabledTypes=types * 2), 400)
    e = event(sub)
    with ThreadPoolExecutor(10) as pool:
        replies = list(
            pool.map(
                lambda n: call("POST", notify, sender, e, 202, one if n % 2 else two),
                range(20),
            )
        )
    assert all(r == replies[0] for r in replies)
    job = replies[0]["deliveryId"]
    done(job, "waiting")
    sent = [m for m in messages if m["data"].get("eventId") == e["eventId"]]
    assert len(sent) == 1 and sent[0]["body"] == "Задача выполнена"
    assert sent[0]["title"] == "Pioneer"
    assert set(sent[0]["data"]) == {"v", "kind", "type", "subscriptionId", "eventId"}
    for field in ("to", "accessToken", "unknown"):
        rejected = event(sub)
        rejected[field] = "invalid-extra-field-sentinel"
        call("POST", notify, sender, rejected, 400)
        assert (
            sql(f"select count(*) from delivery where event_id='{rejected['eventId']}'")
            == "0"
        )
    call("POST", notify, sender, dict(e, type="task.failed"), 409)
    call("POST", notify, sender, dict(e, expiresAt=e["expiresAt"] + 1), 409)
    call("POST", notify, sender, dict(e, expiresAt=1), 410)
    call("POST", notify, sender, dict(event(sub), expiresAt=1), 410)
    call("POST", notify, sender, dict(event(sub), type="any"), 400)
    call("POST", notify, sender, dict(event(sub), context=None), 400)
    call("POST", notify, sender, dict(event(sub), to="another"), 400)
    t = receipt(job, None)
    wait(
        lambda: (
            sql(
                f"select receipt_due>extract(epoch from now())+100 from expo_attempt where ticket='{t}'"
            )
            == "t"
        )
    )
    outcomes.pop(t)
    receipt(job)
    done(job, "accepted")
    paused = {"enabled": False, "expectedRevision": 1}
    call("PUT", path, a, paused)
    call("PUT", path, a, paused)
    suppressed = event(sub)
    assert call("POST", notify, sender, suppressed, 202)["result"] == "suppressed"
    call("PUT", path, a, {"enabled": True, "expectedRevision": 2})
    assert call("POST", notify, sender, suppressed, 202)["result"] == "suppressed"
    call("PUT", settings, a, dict(change, expectedRevision=1, enabledTypes=[]))
    assert call("POST", notify, sender, event(sub), 202)["result"] == "suppressed"
    call("PUT", settings, a, dict(change, expectedRevision=2))
    test = {"subscriptionId": sub, "eventId": uid()}
    reply = call("POST", "/v1/tests", a, test, 202)
    done(reply["deliveryId"], "waiting")
    assert reply == call("POST", "/v1/tests", a, test, 202)
    print("concurrent deduplication, settings, templates and receipts OK", flush=True)
    # A whole-envelope rejection must split on retry. An item-level
    # error in another batch must not affect the neighbouring ticket.
    stop()
    # A restart runs the same sweep as the periodic timer. Terminal rows
    # and their attempts expire, while outstanding tickets survive.
    waiting = reply["deliveryId"]
    sql(f"update delivery set expires_at=1 where id in ('{job}', '{waiting}')")
    base = start()
    wait(lambda: not status(job))
    assert sql(f"select count(*) from expo_attempt where delivery_id='{job}'") == "0"
    assert status(waiting) == "waiting"
    receipt(waiting)
    done(waiting, "accepted")
    stop()
    base = start()
    wait(lambda: not status(waiting))
    assert call("POST", notify, sender, suppressed, 202)["result"] == "suppressed"
    print("expiration, cascade and pending receipt protection OK", flush=True)
    sql("update push_project set paused_reason='testing'")
    poisoned, healthy = event(sub), event(sub2)
    outcomes[poisoned["eventId"]] = [400, 400]
    before = len(batches)
    bad = call("POST", notify, sender, poisoned, 202)["deliveryId"]
    good = call("POST", notify, sender2, healthy, 202)["deliveryId"]
    sql("update push_project set paused_reason=null")
    done(bad, "failed")
    done(good, "waiting")
    assert batches[before:] == [2, 1, 1], batches[before:]
    sql("update push_project set paused_reason='testing'")
    poisoned, healthy = event(sub), event(sub2)
    outcomes[poisoned["eventId"]] = ["MessageTooBig"]
    bad = call("POST", notify, sender, poisoned, 202)["deliveryId"]
    good = call("POST", notify, sender2, healthy, 202)["deliveryId"]
    sql("update push_project set paused_reason=null")
    done(bad, "failed")
    done(good, "waiting")
    assert batches[-1] == 2
    sql(f"update expo_attempt set sent_at=sent_at-86401 where delivery_id='{good}'")
    receipt(good, None)
    done(good, "unknown")
    assert sql(f"select attempts from delivery where id='{good}'") == "1"
    print("isolated batch failures and missing receipt timeout OK", flush=True)

    old = call("POST", notify, sender, event(sub), 202)["deliveryId"]
    done(old, "waiting")
    sql("delete from rate_window where scope='challenge'")
    stale = key()
    proof = begin(stale, "ExpoPushToken[first]")
    new = register(a, "ExpoPushToken[new]", True)
    call("POST", verify, stale, proof, 410)
    assert (
        new["generation"] == 2
        and new["deviceId"] == first["deviceId"]
        and len(new["subscriptions"]) == 2
    )
    receipt(old, "DeviceNotRegistered")
    done(old, "failed")
    assert call("GET", me, a)["state"] == "active"

    for mode in (429, 503, "MessageTooBig", "InvalidCredentials"):
        body = event(sub)
        outcomes[body["eventId"]] = [mode]
        job = call("POST", notify, sender, body, 202)["deliveryId"]
        wait(
            lambda job=job: (
                sql(
                    f"select count(*) from expo_attempt where delivery_id='{job}' and status='failed'"
                )
                == "1"
            )
        )
        if mode == "MessageTooBig":
            done(job, "failed")
            continue
        if mode == "InvalidCredentials":
            assert "pioneer_push_paused 1" in call("GET", "/metrics")
            pending = {
                "projectId": PROJECT,
                "platform": "ios",
                "attemptId": uid(),
                "expoPushToken": "ExpoPushToken[paused]",
            }
            call("POST", "/v1/devices/register", key(), pending, 503)
            call("PUT", "/v1/devices/token", a, pending, 503)
            assert not sql("select 1 from device_attempt where address='ExpoPushToken[paused]'")
            stop()
            subprocess.run([BIN, "resume"], env=env, check=True)
            base = start()
        done(job, "waiting")
        assert sql(f"select attempts from delivery where id='{job}'") == "2"
    print(
        "rotation, stale receipts, retry, permanent errors and pause/resume OK",
        flush=True,
    )
    sql("update push_project set paused_reason='testing'")
    job = call("POST", notify, sender, event(sub), 202)["deliveryId"]
    saved = call("POST", notify, sender2, event(sub2), 202)["deliveryId"]
    call("DELETE", path, sender, expect=204)
    call("DELETE", path, sender, expect=204)
    done(job, "cancelled")
    call("POST", notify, sender, event(sub), 410)
    stop()
    sql(
        f"update delivery set status='sending',due_at=0,attempts=1,claim=gen_random_uuid() where id='{saved}'"
    )
    sql("update push_project set paused_reason=null")
    base = start()
    done(saved, "waiting")
    receipt(saved, "DeviceNotRegistered")
    done(saved, "failed")
    assert call("GET", me, a)["state"] == "suspended"
    call("POST", notify, sender2, event(sub2), 410)
    sql("delete from rate_window where scope='challenge'")
    register(a, "ExpoPushToken[new]", True)
    assert call("GET", me, a)["state"] == "active"
    sql("delete from rate_window where scope='challenge'")
    installed = register(key(), "ExpoPushToken[new]")
    assert installed["subscriptions"] == []
    call("GET", me, a, expect=410)
    call("GET", subs + sub2, sender2, expect=410)
    x, k = subscribe(b)
    for _ in range(3):
        call("POST", "/v1/tests", b, {"subscriptionId": x, "eventId": uid()}, 202)
    call("POST", "/v1/tests", b, {"subscriptionId": x, "eventId": uid()}, 429)
    x, k = subscribe(b)
    for i in range(30):
        call("POST", notify, k, event(x), 202)
    call("POST", notify, k, event(x), 429)
    call("DELETE", subs + x, b, expect=204)
    metrics = call("GET", "/metrics")
    assert (
        "pioneer_push_worker_errors_total 0" in metrics
        and "pioneer_push_throttled_total 2" in metrics
    )
    assert all(v not in metrics for v in [sender, a, b, "ExpoPushToken"])
    print(
        "restart, expired lease, revocation, suspension, reinstall, throttling and metrics OK",
        flush=True,
    )


if __name__ == "__main__":
    try:
        import jsonschema

        validator = jsonschema.Draft202012Validator(
            {}, format_checker=jsonschema.FormatChecker()
        )
    except ImportError:
        validator = None
    env = dict(
        os.environ, DATABASE_URL=DB, EXPO_PROJECT_ID=PROJECT, PUSH_CHALLENGE_KEY=key()
    )
    for name in [
        "EXPO_ACCESS_TOKEN",
        "EXPO_ACCESS_TOKEN_FILE",
        "PUSH_CHALLENGE_KEY_FILE",
        "DATABASE_URL_FILE",
        "PUSH_TRUSTED_PROXY",
    ]:
        env.pop(name, None)
    servers = []
    with (
        ThreadingHTTPServer(("127.0.0.1", 0), Expo) as mock,
        tempfile.TemporaryFile("w+") as log,
    ):
        env["PUSH_MOCK_PORT"] = str(mock.server_port)
        threading.Thread(target=mock.serve_forever, daemon=True).start()
        try:
            for scenario in (run, check_relay, check_upgrade):
                sql("create database " + DBNAME, ADMIN)
                try:
                    scenario()
                finally:
                    stop()
                    sql("drop database " + DBNAME, ADMIN)
            log.seek(0)
            output = log.read()
            assert "push-private-marker" not in output
            assert "invalid-extra-field-sentinel" not in output
            assert "invalid-extra-field-sentinel" not in json.dumps(messages)
            assert (
                "ExpoPushToken[" not in output
                and env["PUSH_CHALLENGE_KEY"] not in output
            )
            print(
                f"Passed · {len(messages)} mock messages · {len(batches)} batches · schemas {validator is not None}"
            )
        except BaseException:
            log.seek(0)
            print(log.read()[-1500:])
            raise
        finally:
            mock.shutdown()
