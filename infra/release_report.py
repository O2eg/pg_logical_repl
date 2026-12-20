"""Record local test evidence and check a freshly installed wheel without secrets."""

import argparse
import hashlib
import json
import os
import subprocess
import tomllib
import zipfile
from datetime import UTC, datetime
from pathlib import Path

if __package__:
    from .matrix_results import MAJORS, release_suites
else:
    from matrix_results import MAJORS, release_suites


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts-dir", type=Path, default=Path("docs"), help="Directory with JUnit files")
    parser.add_argument("--junit-prefix", required=True)
    parser.add_argument("--regression-glob", action="append", default=[])
    parser.add_argument("--active-stand-major", type=int)
    parser.add_argument("--validation-benchmark", type=Path)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    version = tomllib.loads((root / "pyproject.toml").read_text())["project"]["version"]
    wheel = root / f"dist/pg_logical_repl-{version}-py3-none-any.whl"
    smoke = root / ".runtime/wheel-smoke-release/bin"
    env = {k: v for k, v in os.environ.items() if k not in {"PYTHONPATH", "LC_CONFIG"}}
    output = subprocess.check_output(
        [str(smoke / "pg-logical-repl"), "--machine", "--capabilities"],
        text=True,
        cwd="/tmp",
        env=env,
    )
    capabilities = json.loads(output)
    if capabilities["status"] != "succeeded" or capabilities["tool_version"] != version:
        parser.error("Could not verify the installed wheel version")
    if capabilities["result"]["validation"]["payload_rows_returned"] is not False:
        parser.error("The installed wheel must keep validation payloads on the server")
    majors = capabilities["result"]["same_major_versions"]
    if tuple(majors) != MAJORS:
        parser.error("The installed wheel and source advertise different PostgreSQL versions")
    if args.active_stand_major is not None and args.active_stand_major not in majors:
        parser.error("--active-stand-major must be supported by the installed wheel")
    if args.validation_benchmark and not (root / args.validation_benchmark).is_file():
        parser.error("--validation-benchmark must name an existing file")
    artifacts = root / args.artifacts_dir
    try:
        suites, regressions = release_suites(artifacts, args.junit_prefix, majors, args.regression_glob)
    except ValueError as exc:
        parser.error(str(exc))
    subprocess.run(
        [
            str(smoke / "python"),
            "-c",
            "from importlib.resources import files; "
            "r=files('pg_logical_repl').joinpath('sql'); "
            "raise SystemExit(not all(r.joinpath(n+'.sql').read_text() "
            "for n in ['base','ddl_support','freeze','capture','replay']))",
        ],
        check=True,
        cwd="/tmp",
        env=env,
    )
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        if any(".pg_stand" in n or n.endswith((".key", ".pgpass")) for n in names):
            parser.error("Wheel contains private credential files")
        site = next((root / ".runtime/wheel-smoke-release/lib").glob("python*/site-packages"))
        for name in names:
            if name.startswith("pg_logical_repl/") and not name.endswith("/"):
                if not (site / name).read_bytes() == archive.read(name) == (root / "src" / name).read_bytes():
                    parser.error(f"Wheel, installed package and source differ for {name}")
        package_bytes = b"\n".join(archive.read(n) for n in names if not n.endswith("/"))
    creds = json.loads((root / ".pg_stand/credentials/database/passwords.json").read_text())
    passwords = set()

    def collect(value):
        if isinstance(value, dict):
            for k, v in value.items():
                if k == "password" and isinstance(v, str) and v:
                    passwords.add(v.encode())
                collect(v)
        elif isinstance(value, list):
            for v in value:
                collect(v)

    collect(creds)
    if not passwords:
        parser.error("No stand passwords found for the secret scan")
    paths = [root / "README.md", root / "pyproject.toml"]
    paths += [
        p
        for base in ["src", "tests", "infra", "docs"]
        for p in (root / base).rglob("*")
        if p.suffix in {".py", ".sql", ".md", ".json", ".xml"} and p.is_file()
    ]
    paths.extend(root / s["junit"] for s in (*suites.values(), *regressions.values()))
    paths = sorted(set(paths))
    exposed = [os.path.relpath(p, root) for p in paths if any(s in p.read_bytes() for s in passwords)]
    if exposed:
        parser.error("Stand password found in " + ", ".join(exposed))
    if any(s in package_bytes for s in passwords):
        parser.error("Stand password found in wheel")
    code = hashlib.sha256()
    for p in sorted(
        [root / "pyproject.toml"] + [p for p in (root / "src").rglob("*") if p.suffix in {".py", ".sql"}]
    ):
        name, data = str(p.relative_to(root)).encode(), p.read_bytes()
        code.update(len(name).to_bytes(8, "big") + name + len(data).to_bytes(8, "big") + data)
    report = dict(
        recorded_at=datetime.now(UTC).isoformat(),
        version=version,
        maturity=capabilities["result"]["maturity"],
        full_spec_v2_complete=False,
        cloud_used=False,
        local_code_sha256=code.hexdigest(),
        suites=suites,
        additional_regressions=regressions,
        total_test_executions=sum(s["tests"] for s in suites.values())
        + sum(s["tests"] for s in regressions.values()),
        wheel=dict(
            path=str(wheel.relative_to(root)),
            sha256=hashlib.sha256(wheel.read_bytes()).hexdigest(),
            clean_install=True,
            capabilities=True,
            sql_resources=True,
        ),
        privacy=dict(
            known_stand_password_matches=0, scanned_files=len(paths), private_credential_files_in_wheel=False
        ),
        active_stand_major=args.active_stand_major,
        validation_benchmark=str(args.validation_benchmark) if args.validation_benchmark else None,
        caveats=[
            f"Same-major PostgreSQL suites cover {', '.join(map(str, majors))}. "
            "Cross-major upgrades require separate evidence.",
            "Expanded DDL/queue is qualified for the documented profile; DO, compound/global/extension DDL and full SPEC object coverage remain incomplete",
            "Resync supports ordinary logged tables only; offline cleanup refuses unknown additional slots",
            "Integrity baseline requires a fresh migration; no adoption of state without a baseline",
            "Small local datasets; no production qualification",
            "Persistent apply error test accelerates observation time in state, not PostgreSQL errors",
        ],
    )
    dest = root / args.output
    dest.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(
        json.dumps(
            dict(
                report=str(dest),
                total_test_executions=report["total_test_executions"],
                secret_matches=0,
                wheel_smoke="passed",
            )
        )
    )


if __name__ == "__main__":
    main()
