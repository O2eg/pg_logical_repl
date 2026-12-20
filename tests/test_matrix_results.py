"""Release evidence must cover the advertised matrix exactly once."""

import pytest
from matrix_results import MAJORS, passed, read_suite, release_suites

from pg_logical_repl.capabilities import SAME_MAJOR_VERSIONS


def junit(path, classname="tests.integration.test_lifecycle", skipped=0):
    path.write_text(
        f'<testsuites><testsuite tests="1" failures="0" errors="0" skipped="{skipped}" time="0.5">'
        f'<testcase classname="{classname}" name="test_one"/></testsuite></testsuites>'
    )


def test_matrix_and_regressions_do_not_double_count(tmp_path):
    assert MAJORS == SAME_MAJOR_VERSIONS
    for major in MAJORS:
        junit(tmp_path / f"test_pg{major}.xml")
    junit(tmp_path / "extra.xml", "tests.test_config")
    (tmp_path / "alias.xml").symlink_to(tmp_path / "extra.xml")
    suites, regressions = release_suites(tmp_path, "test", MAJORS, ["*.xml", "test_pg*.xml"])
    assert list(suites) == [str(major) for major in MAJORS]
    assert all(suite["integration_tests"] == 1 for suite in suites.values())
    assert len(regressions) == 1
    assert sum(s["tests"] for s in (*suites.values(), *regressions.values())) == len(MAJORS) + 1


@pytest.mark.parametrize(
    "classname,skipped",
    [("tests.test_config", 0), ("tests.test_integration_stub", 0), ("integration.test_ddl", 1)],
)
def test_matrix_rejects_missing_integration_or_skips(tmp_path, classname, skipped):
    path = tmp_path / "test_pg19.xml"
    junit(path, classname, skipped)
    assert not passed(read_suite(path))
    with pytest.raises(ValueError, match="integration tests"):
        release_suites(tmp_path, "test", [19], [])


def test_all_junit_suites_are_checked(tmp_path):
    path = tmp_path / "test_pg19.xml"
    junit(path)
    path.write_text(
        path.read_text().replace(
            "</testsuites>",
            '<testsuite tests="1" failures="1" errors="0" skipped="0" time="1">'
            '<testcase classname="integration.test_ddl" name="test_two"><failure/></testcase>'
            "</testsuite></testsuites>",
        )
    )
    result = read_suite(path)
    assert result["tests"] == 2 and result["failures"] == 1 and not passed(result)
    path.write_text("<truncated")
    with pytest.raises(ValueError, match="Invalid JUnit"):
        read_suite(path)
