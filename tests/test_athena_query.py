import pytest

from src.cloud import athena_query
from src.cloud.s3_publish import AwsCli


def test_split_statements_skips_comment_only_chunks():
    sql = "-- header\nCREATE DATABASE x;\n\nSELECT 1 AS a\nFROM t;\n-- trailing comment\n"
    assert athena_query.split_statements(sql) == ["-- header\nCREATE DATABASE x", "SELECT 1 AS a\nFROM t"]


def test_split_keeps_semicolon_inside_line():
    assert athena_query.split_statements("SELECT ';' AS s;\n") == ["SELECT ';' AS s"]


class FakeAthena(AwsCli):
    def __init__(self, states, pages, reason=None):
        super().__init__(region="us-east-2")
        object.__setattr__(self, "states", list(states))
        object.__setattr__(self, "pages", list(pages))
        object.__setattr__(self, "reason", reason)

    def run_json(self, arguments):
        if arguments[1] == "start-query-execution":
            return {"QueryExecutionId": "q1"}
        if arguments[1] == "get-query-execution":
            status = {"State": self.states.pop(0), "StateChangeReason": self.reason}
            return {"QueryExecution": {"Status": status, "Statistics": {"DataScannedInBytes": 42}}}
        return self.pages.pop(0)


def page(rows, token=None):
    result = {"ResultSet": {"Rows": [{"Data": [{"VarCharValue": v} if v is not None else {} for v in row]}
                                     for row in rows]}}
    if token:
        result["NextToken"] = token
    return result


def test_run_query_polls_and_paginates():
    cli = FakeAthena(["RUNNING", "SUCCEEDED"], [page([["n"], ["1"]], token="t"), page([[None]])])
    result = athena_query.run_query(cli, "SELECT 1", "wg", "db", poll_seconds=0)
    assert result == {"query_id": "q1", "bytes_scanned": 42, "rows": [["n"], ["1"], [None]]}


def test_run_query_raises_on_failure():
    cli = FakeAthena(["FAILED"], [], reason="Access denied")
    with pytest.raises(RuntimeError, match="FAILED: Access denied"):
        athena_query.run_query(cli, "SELECT 1", "wg", "db", poll_seconds=0)


def test_to_markdown_renders_nulls():
    assert athena_query.to_markdown([["a", "b"], ["1", None]]) == "| a | b |\n|---|---|\n| 1 | NULL |"
