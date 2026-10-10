"""Name-mapping rules for scripts.migrate_storage_layout.

The script itself needs MinIO + Postgres, but the decision of *what moves where*
is a pure function. These tests pin the four legacy shapes and, crucially, the
ambiguous case where the first path segment is a job id rather than a site.
"""

from scripts.migrate_storage_layout import _target

# item_id -> (job_id, site), as built from parsed_items.
INDEX = {
    "ITEM00000001": ("JOB00000001", "www.bbc.com"),
    "ITEM1791169844176": ("JOB1791169833166", "accounts.google.com"),
    "ITEM1791447111957": ("JOB1791446697685", "www.bbc.com"),
    "ITEM1791303746949": ("JOB1791303744918", "www.dbu.edu.et"),
}


def test_joined_raw_and_parsed_name_gains_a_job_folder():
    assert _target("accounts.google.com/JOB1791169833166_ITEM1791169844176.html", INDEX) == (
        "accounts.google.com/JOB1791169833166/ITEM1791169844176.html",
        "",
    )


def test_site_only_export_resolves_its_job():
    assert _target("www.dbu.edu.et/ITEM1791303746949.csv.gz", INDEX) == (
        "www.dbu.edu.et/JOB1791303744918/ITEM1791303746949.csv.gz",
        "",
    )


def test_llm_context_snapshot_keeps_its_suffix():
    assert _target("www.bbc.com/ITEM1791447111957_llm_context.json", INDEX) == (
        "www.bbc.com/JOB1791446697685/ITEM1791447111957_llm_context.json",
        "",
    )


def test_job_first_segment_is_not_mistaken_for_a_site():
    # The bug this pins: a bare JOB id as the first segment is not a site, so
    # the site has to come from the database, never from the path.
    new, reason = _target("JOB00000001/ITEM00000001.csv.gz", INDEX)
    assert reason == ""
    assert new == "www.bbc.com/JOB00000001/ITEM00000001.csv.gz"
    assert not new.startswith("JOB00000001/")


def test_already_migrated_names_are_left_alone():
    assert _target("www.bbc.com/JOB00000001/ITEM00000001.json", INDEX) == (None, "")


def test_flat_legacy_names_are_left_alone():
    assert _target("deep_parsed_JOB1_ITEM2.json", INDEX) == (None, "")


def test_unresolvable_item_is_reported_not_moved():
    new, reason = _target("www.bbc.com/ITEM9999999999.json", {})
    assert new is None
    assert "no parsed_items row" in reason
