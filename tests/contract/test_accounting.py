"""Record by record accounting, on in-process results."""
import pytest

from airque_stream.accounting import Ledger

from test_verify import CFG, check_data, run_data


def test_swapped_ids_with_the_same_reason_fail():
    data = run_data()
    one, two = [a for a in data["audit"] if a["reason"] == "duplicate"][:2]
    one["event_id"], two["event_id"] = two["event_id"], one["event_id"]
    one["reason"], two["reason"] = "tisb", "duplicate"
    assert check_data(data)["failures"]


def test_record_sent_to_the_wrong_topic_fails():
    data = run_data()
    data["dlq"].append(data["audit"].pop())
    assert any(f.startswith("output differs") for f in check_data(data)["failures"])


def test_identical_repeat_passes_and_is_counted():
    data = run_data()
    data["state"].append(dict(data["state"][0]))
    report = check_data(data)
    assert report["failures"] == [] and (report["duplicates"], report["state"]) == (1, 155)


@pytest.mark.parametrize("topic", ["state", "dlq"])
def test_repeat_with_other_content_fails(topic):
    data = run_data()
    data[topic].append({**data["state"][0], "lon_deg": 8.0})
    assert check_data(data)["conflicts"] == 1


def test_output_may_arrive_before_its_raw_record():
    data, ledger = run_data(), Ledger(CFG, CFG.pseudonym_key(), remember_s=900, clock=lambda: 100)
    for name in ("state", "dlq", "audit"):
        for record in data[name]:
            ledger.output(name, record)
    for line, raw_ref in data["raw"]:
        ledger.raw(line, raw_ref)
    report = ledger.report()
    assert not (report["missing"] or report["unexpected"] or report["in_flight"])
    assert ledger.oldest_missing_s() == 0


def test_repeated_event_id_in_the_input_fails():
    data = run_data()
    data["raw"].append((data["raw"][0][0], "raw-0-999"))
    assert check_data(data)["raw_duplicates"] == 1


def test_parquet_is_written_without_repeats(tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    from airque_stream.sink import write_parquet

    states = run_data()["state"]
    path = tmp_path / "s.parquet"
    assert write_parquet(states + states[:3], path) == len(states)
    assert pq.read_table(path).num_rows == len(states) and list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("source,licence", [("synthetic", "synthetic"), ("adsb.lol", "ODbL-1.0")])
def test_parquet_names_source_licence_and_attribution(tmp_path, source, licence):
    pq = pytest.importorskip("pyarrow.parquet")
    from airque_stream.sink import write_parquet

    write_parquet([{**s, "source": source} for s in run_data()["state"]], tmp_path / "s.parquet")
    found = pq.read_schema(tmp_path / "s.parquet").metadata
    assert (found[b"airque.source"], found[b"airque.license"]) == (source.encode(), licence.encode())
    assert found[b"airque.attribution"]


def test_only_the_fatal_reasons_that_occurred_are_named():
    data = run_data()
    data["dlq"][0]["reason"] = "internal_error"
    assert "the job reported a program or setup error: internal_error" in check_data(data)["failures"]
