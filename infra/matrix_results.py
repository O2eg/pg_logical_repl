"""Version selection and JUnit evidence shared by the standalone test tools."""

import os
import xml.etree.ElementTree as ET
from pathlib import Path
from runpy import run_path

ROOT = Path(__file__).resolve().parents[1]
# The build host may have no package installed, or a previous release.
MAJORS = run_path(str(ROOT / "src/pg_logical_repl/capabilities.py"))["SAME_MAJOR_VERSIONS"]


def read_suite(path):
    try:
        root = ET.parse(path).getroot()
        suites = [root] if root.tag == "testsuite" else root.findall("testsuite")
        if not suites:
            raise ValueError("no test suites")
        counts = {
            key: sum(int(s.attrib[key]) for s in suites) for key in ("tests", "failures", "errors", "skipped")
        }
        cases = [case for suite in suites for case in suite.findall("testcase")]
        if counts["tests"] != len(cases):
            raise ValueError("inconsistent testcase count")
        return dict(
            **counts,
            integration_tests=sum("integration" in case.get("classname", "").split(".") for case in cases),
            seconds=sum(float(s.attrib["time"]) for s in suites),
            timestamp=suites[0].get("timestamp"),
            junit=os.path.relpath(path, ROOT),
        )
    except (OSError, ET.ParseError, KeyError, ValueError) as exc:
        raise ValueError(f"Invalid JUnit report {path}: {exc}") from exc


def passed(suite, *, integration=True):
    return (
        suite["tests"] > 0
        and (not integration or suite["integration_tests"] > 0)
        and not any(suite[k] for k in ("failures", "errors", "skipped"))
    )


def release_suites(directory, prefix, majors, patterns):
    suites, regressions = {}, {}
    seen = set()
    for major in majors:
        path = directory / f"{prefix}_pg{major}.xml"
        suite = read_suite(path)
        if not passed(suite):
            raise ValueError(f"PostgreSQL {major} requires passing integration tests without skips: {suite}")
        if path.resolve() in seen:
            raise ValueError(f"Duplicate matrix report: {path}")
        seen.add(path.resolve())
        suites[str(major)] = suite
    for path in sorted({p for pattern in patterns for p in directory.glob(pattern)}):
        if path.resolve() in seen:
            continue
        if path.stem in regressions:
            raise ValueError(f"Ambiguous regression report name: {path.stem}")
        suite = read_suite(path)
        if not passed(suite, integration=False):
            raise ValueError(f"Regression suite must pass without skips: {suite}")
        seen.add(path.resolve())
        regressions[path.stem] = suite
    return suites, regressions
