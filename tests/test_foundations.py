import json
import sys
from types import SimpleNamespace

import pytest
import yaml
from support.cli import CLI

from pg_logical_repl.cli import main
from pg_logical_repl.config import canonical, load
from pg_logical_repl.ddl import classify
from pg_logical_repl.errors import ConfigurationError, ConnectorError, OwnershipError, PreconditionError
from pg_logical_repl.process import execute
from pg_logical_repl.roles import matches
from pg_logical_repl.security import Redactor, private_file
from pg_logical_repl.service import Service
from pg_logical_repl.state import Store, write_private


def config(tmp_path, **changes):
    endpoint = dict(
        host="127.0.0.1", database="test", user="postgres", password_env="LC_TEST_PASSWORD", sslmode="disable"
    )
    value = dict(
        schema_version="pg_logical_connector/config-v2",
        migration_id="example",
        state_dir="state",
        source=dict(admin=endpoint),
        target=dict(admin=endpoint),
    )
    value.update(changes)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(value))
    return path


async def test_status_uses_one_snapshot_for_state_and_pending_servers(tmp_path, monkeypatch):
    service = Service(load(config(tmp_path)))
    snapshots = iter([{"state": "NEW"}, {"state": "ABORTED", "control_pending": []}])
    monkeypatch.setattr(service.store, "read", lambda: next(snapshots))
    first = await service.status()
    assert first["state"] == "NEW" and "control_pending" not in first
    second = await service.status()
    assert second["state"] == "ABORTED" and second["control_pending"] == []


async def test_cli_waits_for_control_updates_before_starting_ddl(tmp_path, monkeypatch):
    service = Service(load(config(tmp_path)))
    snapshots = iter(
        [
            {"state": "REPLICATING", "control_pending": ["target", "source"]},
            {"state": "REPLICATING", "control_pending": []},
        ]
    )
    monkeypatch.setattr(service.store, "read", lambda: next(snapshots))
    ready = await CLI(service).wait_state(SimpleNamespace(returncode=None), "REPLICATING")
    assert ready["control_pending"] == []


def test_existing_cluster_passwords_are_explicit_and_keep_other_checks(tmp_path):
    assert load(config(tmp_path, policies={"preserve_role_passwords": ["pooler"]})).get(
        "policies", "preserve_role_passwords"
    ) == ["pooler"]
    source = dict(rolname="pooler", rolpassword="source-verifier", rolsuper=False)
    target = dict(source, rolpassword="target-verifier")
    assert not matches(source, target, ())
    assert not matches(source, target, {"app"})
    assert matches(source, target, {"pooler"})
    assert not matches(source, dict(target, rolsuper=True), {"pooler"})
    assert not matches(source, dict(target, rolpassword=None), {"pooler"})
    for invalid in (["pooler", "pooler"], ["*"], [False], [[]], ["pg_monitor"], [""], "all"):
        with pytest.raises(ConfigurationError):
            load(config(tmp_path, policies={"preserve_role_passwords": invalid}))


def test_reject_duplicate_and_inline_secrets(tmp_path):
    p = config(tmp_path)
    p.write_text(p.read_text() + "migration_id: second\n")
    with pytest.raises(ConfigurationError, match="Duplicate"):
        load(p)
    p = config(tmp_path)
    p.write_text(p.read_text().replace("password_env: LC_TEST_PASSWORD", "password: secret"))
    with pytest.raises(ConfigurationError, match="Unknown"):
        load(p)


@pytest.mark.parametrize(
    "changes",
    [
        {"limits": {"query_timeout_seconds": True}},
        {"daemon": {"poll_interval_seconds": -1}},
        {"source": {"admin": {"host": 42, "database": "test", "user": "postgres"}}},
        {"subscription": {"streaming": "invalid"}},
        {"validation": {"online": "yes"}},
        {"validation": {"chunk_rows": 0}},
        {"validation": {"max_parallel": 0}},
        {"waivers": [{"object": "anything"}]},
    ],
)
def test_configuration_types(tmp_path, changes):
    with pytest.raises(ConfigurationError):
        load(config(tmp_path, **changes))


def test_yaml_on_is_string_and_canonical_unicode(tmp_path):
    p = config(tmp_path)
    p.write_text(p.read_text() + "subscription:\n  streaming: on\n")
    assert load(p).get("subscription", "streaming") == "on"
    assert canonical({"\ue000": 1, "😀": 2}).decode() == '{"😀":2,"\ue000":1}'
    assert canonical({"n": 1.0}) == b'{"n":1}'


def test_secret_files_and_redaction(tmp_path, monkeypatch):
    secret = "odd'\\:$VALUE\nsecond-line"
    r = Redactor()
    r.add(secret)
    assert secret not in r.text({"message": secret})
    assert r.clean({"password": secret, "ownership_token": "private"}) == {
        "password": "[REDACTED]",
        "ownership_token": "[REDACTED]",
    }
    p = tmp_path / "password"
    write_private(p, secret)
    assert private_file(p) == secret
    p.chmod(0o644)
    with pytest.raises(ConfigurationError):
        private_file(p)
    p.chmod(0o600)
    link = tmp_path / "link"
    link.symlink_to(p)
    with pytest.raises(ConfigurationError):
        private_file(link)


def test_events_and_exclusion(tmp_path):
    directory = tmp_path / "private"
    s = Store(directory, "example", Redactor())
    s.initialize()
    for i in range(5):
        s.event("step", value=i)
    assert [x["sequence"] for x in s.events(after=2)] == [3, 4, 5]
    assert [x["sequence"] for x in s.events(after=0, limit=2)] == [1, 2]
    with pytest.raises(ConnectorError, match="cursor"):
        s.events(after=sys.maxsize)
    second = Store(directory, "example", Redactor())
    with s.lock(), pytest.raises(OwnershipError):
        with second.lock():
            pass
    with (directory / "events.jsonl").open("ab") as f:
        f.write(b'{"incomplete"')
    with pytest.raises(ConnectorError, match="incomplete"):
        s.event("next")


def test_report_keeps_latest_events_and_supports_complete_pagination(tmp_path, capsys):
    path = config(tmp_path)
    store = Store(tmp_path / "state", "example", Redactor())

    def report():
        assert main(["--config", str(path), "--machine", "report"]) == 0
        return json.loads(capsys.readouterr().out)["result"]

    assert report()["events_truncated"] is False
    with (store.directory / "events.jsonl").open("w") as log:
        for i in range(1, 10001):
            print(json.dumps(dict(sequence=i, event="daemon_tick")), file=log)
    assert report()["events_truncated"] is False
    store.event("blocked", reason="TEST")
    result = report()
    assert result["events_truncated"] is True
    assert result["events"][0]["sequence"] == 2
    assert result["events"][-1]["event"] == "blocked"
    assert len(result["events"]) == 10000
    assert store.events(after=10000, limit=1) == result["events"][-1:]


def test_report_rejects_discontinuous_log(tmp_path):
    store = Store(tmp_path / "state", "example", Redactor())
    (store.directory / "events.jsonl").write_text('{"sequence":1}\n{"sequence":3}\n')
    with pytest.raises(ConnectorError, match="corrupt"):
        store.recent_events()


@pytest.mark.parametrize(
    "statement",
    [
        "ALTER TABLE public.t ADD COLUMN x integer",
        "ALTER TABLE public.t ADD COLUMN x text",
        "ALTER TABLE public.t ADD COLUMN x text NOT NULL DEFAULT 'UNIQUE'",
        "ALTER TABLE public.t REPLICA IDENTITY FULL",
        "ALTER TABLE public.t REPLICA IDENTITY USING INDEX pk",
        "DROP SCHEMA extra",
        "ALTER TABLE public.t DROP COLUMN x",
        "ALTER TABLE public.t RENAME COLUMN a TO b",
    ],
)
def test_qualified_ddl(statement):
    assert classify(statement)["classification"] == "in_stream"


@pytest.mark.parametrize(
    "statement",
    [
        "ALTER TABLE public.t ADD COLUMN x integer; DELETE FROM public.t",
        "ALTER TABLE public.t ADD COLUMN x int DEFAULT dangerous()",
        "ALTER TABLE public.t REPLICA IDENTITY NOTHING",
        "ALTER TABLE public.t ADD COLUMN x int PRIMARY KEY",
        "ALTER TABLE public.t ADD COLUMN x int UNIQUE",
        "ALTER TABLE public.t ADD x int CONSTRAINT check_x CHECK (x >= 0)",
        "ALTER TABLE public.t ADD x int REFERENCES public.parent",
        "CREATE TABLE public.t(id int PRIMARY KEY) TABLESPACE pg_default",
        "CREATE INDEX explicit_space ON public.t(id) TABLESPACE pg_default",
        "CREATE TABLE public.t() INHERITS (public.parent)",
        "ALTER TABLE public.t SET SCHEMA lc",
        "ALTER SCHEMA lc RENAME TO private",
        "DROP SCHEMA lc",
        "COMMENT ON DATABASE postgres IS NULL",
        "GRANT CONNECT ON DATABASE postgres TO reader",
        "ALTER DATABASE postgres OWNER TO reader",
        "ALTER ROLE reader RENAME TO writer",
        "CREATE FUNCTION public.helper() RETURNS int AS 'int4abs' LANGUAGE internal",
        "ALTER TABLE public.t DROP COLUMN x CASCADE",
        "CREATE ROLE evil SUPERUSER",
        "ALTER TABLE t ADD COLUMN x integer",
        "ALTER TABLE lc.ddl_log DROP COLUMN statement",
        "DO $$ BEGIN EXECUTE 'ALTER TABLE public.t ADD COLUMN x text'; END $$",
    ],
)
def test_unqualified_ddl_rejected(statement):
    with pytest.raises(PreconditionError):
        classify(statement)


def test_machine_parse_failure(capsys):
    assert main(["--machine", "unknown-command"]) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["tool"] == "pg-logical-repl"
    assert result["contract_version"] == "pg_logical_connector/result-v2"
    assert result["error"]["code"] == "CONFIGURATION_ERROR"


async def test_client_metadata_never_silently_truncated(tmp_path):
    command = [sys.executable, "-c", "print('x'*1100000)"]
    with pytest.raises(ConnectorError, match="truncated metadata"):
        await execute(command, redactor=Redactor())
    path = tmp_path / "large-output"
    await execute(command, stdout_path=path, redactor=Redactor())
    assert path.stat().st_size == 1100001
    assert path.stat().st_mode & 0o777 == 0o600
