from typing import Any, cast

import pytest
from iip_processor import cli_reconcile
from iip_processor import loop as lp
from iip_processor import reconcile as rc

EVENT = "mp3-" + "a" * 32
PAYLOAD = {"event_id": EVENT, "TP2": 1.5, "COMP": 1}


def _copy(id_: int, token: int, **payload: object) -> rc.Copy:
    return rc.Copy(id_, token, {**PAYLOAD, **payload})


def _group(*copies: rc.Copy) -> rc.Group:
    [group] = rc.plan({EVENT: copies})
    return group


def _op(token: int, id_: int) -> rc.DeleteOp:
    return rc.DeleteOp({"event_id": EVENT, "token": token, "_id": id_}, 1)


def _matches(op: rc.DeleteOp, copy: rc.Copy) -> bool:
    f = op.filter
    return (f["event_id"], f["token"], f["_id"]) == (EVENT, copy.token, copy.id)


def test_identical_group_deletes_the_higher_token_copy_by_id() -> None:
    group = _group(_copy(1, 1), _copy(2, 2))
    assert (group.kind, group.canonical.token, group.tokens) == (rc.IDENTICAL, 1, [1, 2])
    assert rc.repair_ops(group) == [_op(2, 2)]


def test_canonical_is_the_lowest_token_regardless_of_order() -> None:
    group = _group(_copy(7, 2), _copy(9, 1), _copy(3, 3))
    assert group.canonical == _copy(9, 1)
    assert rc.repair_ops(group) == [_op(2, 7), _op(3, 3)]


def test_same_token_tie_keeps_the_lowest_id_and_deletes_the_other_by_id() -> None:
    group = _group(_copy(5, 1), _copy(4, 1))
    assert group.canonical.id == 4
    assert rc.repair_ops(group) == [_op(1, 5)]


def test_every_extra_copy_gets_its_own_id_bounded_op_in_token_then_id_order() -> None:
    group = _group(_copy(1, 1), _copy(3, 2), _copy(2, 2), _copy(4, 1))
    assert rc.repair_ops(group) == [_op(1, 4), _op(2, 2), _op(2, 3)]
    assert all(set(op.filter) == {"event_id", "token", "_id"} for op in rc.repair_ops(group))


def test_no_op_ever_matches_the_canonical_copy() -> None:
    for copies in (
        [_copy(1, 1), _copy(2, 2)],
        [_copy(5, 1), _copy(4, 1), _copy(6, 3)],
        [_copy(8, 2), _copy(9, 2), _copy(7, 2)],
    ):
        group = _group(*copies)
        ops = rc.repair_ops(group)
        assert not any(_matches(op, group.canonical) for op in ops)
        survivors = [c for c in copies if not any(_matches(op, c) for op in ops)]
        assert survivors == [group.canonical]


def test_conflict_group_gets_no_ops() -> None:
    group = _group(_copy(1, 1), _copy(2, 2, TP2=9.0))
    assert group.kind == rc.CONFLICT
    assert rc.repair_ops(group) == []


def test_single_copies_are_not_groups() -> None:
    assert rc.plan({EVENT: [_copy(1, 1)], "mp3-" + "b" * 32: []}) == []


def test_groups_come_in_event_id_order() -> None:
    other = "mp3-" + "0" * 32
    groups = rc.plan({EVENT: [_copy(1, 1), _copy(2, 2)], other: [_copy(3, 1), _copy(4, 2)]})
    assert [g.event_id for g in groups] == [other, EVENT]


def test_copy_from_document_splits_identity_from_payload() -> None:
    copy = rc.copy_from_document({"_id": 3, "token": 2, **PAYLOAD})
    assert (copy.id, copy.token, dict(copy.payload)) == (3, 2, PAYLOAD)


@pytest.mark.parametrize("token", [None, "1", 1.0, True])
def test_non_integer_tokens_are_rejected(token: Any) -> None:
    with pytest.raises(ValueError, match="non-integer token"):
        rc.copy_from_document({"_id": 1, "token": token, **PAYLOAD})


# ------------------------------------------------------------------ CLI


def test_cli_defaults_to_read_only() -> None:
    args = cli_reconcile.parse_args([])
    assert (args.repair, args.limit_groups) == (False, None)
    args = cli_reconcile.parse_args(["--repair", "--limit-groups", "5"])
    assert (args.repair, args.limit_groups) == (True, 5)


@pytest.mark.parametrize("value", ["0", "-1", "x"])
def test_limit_groups_must_be_positive(value: str) -> None:
    with pytest.raises(SystemExit):
        cli_reconcile.parse_args(["--limit-groups", value])


@pytest.mark.parametrize(
    ("conflicts", "missing", "code"), [(0, 0, 0), (1, 0, 3), (0, 2, 3), (4, 1, 3)]
)
def test_exit_code_flags_what_needs_a_human(conflicts: int, missing: int, code: int) -> None:
    assert cli_reconcile.exit_code(conflicts, missing) == code


def test_missing_credentials_exit_1_without_printing_secrets(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = "s3cret-password-value"
    assert cli_reconcile.main([], {"MONGO_ROOT_PASSWORD": secret}) == 1
    assert "MONGO_ROOT_USERNAME not set" in caplog.text
    assert secret not in caplog.text


# ------------------------------------------------------------------ repair safety stops (F-05)


class FakeResult:
    def __init__(self, deleted_count: int) -> None:
        self.deleted_count = deleted_count


class FakeReadings:
    """Records deletes; `deleted` and `remaining` script what the server reports."""

    def __init__(self, deleted: list[int], remaining: list[object]) -> None:
        self._deleted = deleted
        self._remaining = remaining
        self.filters: list[dict[str, object]] = []

    def delete_many(self, filter: dict[str, object]) -> FakeResult:
        self.filters.append(filter)
        return FakeResult(self._deleted.pop(0))

    def find(self, filter: dict[str, object], projection: dict[str, int]) -> list[dict[str, Any]]:
        return [{"_id": i} for i in self._remaining]


def test_repair_stops_when_a_delete_removes_more_than_planned() -> None:
    group = _group(_copy(1, 1), _copy(2, 2), _copy(3, 3))
    readings = FakeReadings(deleted=[2, 1], remaining=[1])

    with pytest.raises(lp.FatalError, match=r"removed 2 copies, expected at most 1.*so far: 2"):
        rc.repair(cast(Any, readings), [group])
    assert readings.filters == [_op(2, 2).filter]  # no further delete ran


def test_repair_stops_when_the_canonical_copy_is_missing_afterwards() -> None:
    group = _group(_copy(1, 1), _copy(2, 2))
    readings = FakeReadings(deleted=[1], remaining=[2])

    with pytest.raises(lp.FatalError, match=r"canonical copy of .* is missing"):
        rc.repair(cast(Any, readings), [group])


def test_repair_counts_verified_and_unverified_groups() -> None:
    group = _group(_copy(1, 1), _copy(2, 2))
    assert rc.repair(cast(Any, FakeReadings([1], [1])), [group]) == rc.RepairResult(1, 1, 0)
    assert rc.repair(cast(Any, FakeReadings([1], [1, 9])), [group]) == rc.RepairResult(1, 0, 1)
