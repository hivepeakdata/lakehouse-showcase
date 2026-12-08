"""The PII proof's inputs (lhs_md.pii), without AWS."""

from lhs_md import pii


def test_denied_silver_tables_come_from_the_spec() -> None:
    """D5: the four silver tables with a direct or sensitive column (quasi stays readable)."""
    assert sorted(pii.denied_silver_tables()) == [
        "business_entities",
        "business_entities_versions",
        "users",
        "users_versions",
    ]


def test_masked_email_pattern() -> None:
    assert pii.MASKED_EMAIL.match("j***@acme.com")
    assert not pii.MASKED_EMAIL.match("jane.doe@acme.com")
    assert not pii.MASKED_EMAIL.match("***")
