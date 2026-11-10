"""Static pools: well-known merchants, MCC-by-category map, state weights, name pools.

Faker is only used here, once per run, to build name pools; generators sample from the pools
with numpy and never call Faker per row.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
from faker import Faker

# category -> real ISO 18245 merchant category codes that fit it
CATEGORY_MCCS: dict[str, list[str]] = {
    "software": ["7372", "5734", "7399"],
    "air_travel": ["4511"],
    "lodging": ["7011"],
    "ground_transport": ["4121", "4111", "7512", "4112"],
    "meals": ["5812", "5814"],
    "office_supplies": ["5943", "5111", "5732"],
    "advertising": ["7311"],
    "fuel": ["5541", "5542"],
    "shipping": ["4215", "9402"],
    "utilities": ["4900", "4814", "4899"],
    "professional_services": ["8999", "7392", "8931", "8111"],
    "other": ["5999", "5311", "5200", "7399"],
}

# (name, category, mcc). Seeded into the merchants table ahead of the Faker long tail.
KNOWN_MERCHANTS: list[tuple[str, str, str]] = [
    ("Amazon Web Services", "software", "7372"),
    ("Google Cloud", "software", "7372"),
    ("Microsoft", "software", "5734"),
    ("Slack", "software", "7372"),
    ("Zoom", "software", "7372"),
    ("Atlassian", "software", "7372"),
    ("GitHub", "software", "7372"),
    ("Adobe", "software", "5734"),
    ("Salesforce", "software", "7372"),
    ("Notion", "software", "7372"),
    ("Datadog", "software", "7372"),
    ("HubSpot", "software", "7372"),
    ("Delta Air Lines", "air_travel", "3058"),
    ("United Airlines", "air_travel", "3000"),
    ("American Airlines", "air_travel", "3001"),
    ("Southwest Airlines", "air_travel", "3066"),
    ("JetBlue", "air_travel", "4511"),
    ("Alaska Airlines", "air_travel", "4511"),
    ("Marriott", "lodging", "7011"),
    ("Hilton", "lodging", "7011"),
    ("Hyatt", "lodging", "7011"),
    ("Airbnb", "lodging", "7011"),
    ("Holiday Inn Express", "lodging", "7011"),
    ("Uber", "ground_transport", "4121"),
    ("Lyft", "ground_transport", "4121"),
    ("Enterprise Rent-A-Car", "ground_transport", "7512"),
    ("Hertz", "ground_transport", "7512"),
    ("Avis", "ground_transport", "7512"),
    ("Amtrak", "ground_transport", "4112"),
    ("Starbucks", "meals", "5814"),
    ("Chipotle", "meals", "5814"),
    ("McDonald's", "meals", "5814"),
    ("DoorDash", "meals", "5814"),
    ("Panera Bread", "meals", "5814"),
    ("Sweetgreen", "meals", "5814"),
    ("Olive Garden", "meals", "5812"),
    ("Staples", "office_supplies", "5943"),
    ("Office Depot", "office_supplies", "5943"),
    ("Amazon", "office_supplies", "5999"),
    ("Best Buy", "office_supplies", "5732"),
    ("Apple", "office_supplies", "5732"),
    ("Google Ads", "advertising", "7311"),
    ("Meta Ads", "advertising", "7311"),
    ("LinkedIn Ads", "advertising", "7311"),
    ("Shell", "fuel", "5541"),
    ("Chevron", "fuel", "5541"),
    ("Exxon", "fuel", "5541"),
    ("BP", "fuel", "5541"),
    ("FedEx", "shipping", "4215"),
    ("UPS", "shipping", "4215"),
    ("USPS", "shipping", "9402"),
    ("DHL", "shipping", "4215"),
    ("Verizon", "utilities", "4814"),
    ("AT&T", "utilities", "4814"),
    ("Comcast Business", "utilities", "4899"),
    ("PG&E", "utilities", "4900"),
    ("LegalZoom", "professional_services", "8111"),
    ("Deloitte", "professional_services", "8931"),
    ("Upwork", "professional_services", "7392"),
    ("Costco", "other", "5300"),
    ("Walmart", "other", "5311"),
    ("Home Depot", "other", "5200"),
]

# Merchant countries drawn for the spec's catch-all "other" bucket.
OTHER_COUNTRIES = ["FR", "AU", "IN", "BR", "NL", "SG", "IE", "KR"]

# US states weighted roughly by number of businesses (relative weights, normalized on use).
STATE_WEIGHTS: dict[str, float] = {
    "CA": 14.0,
    "TX": 10.0,
    "FL": 9.5,
    "NY": 7.5,
    "PA": 3.8,
    "IL": 3.7,
    "GA": 3.4,
    "NC": 3.2,
    "OH": 3.1,
    "NJ": 3.0,
    "VA": 2.8,
    "MI": 2.7,
    "WA": 2.6,
    "MA": 2.3,
    "AZ": 2.3,
    "TN": 2.1,
    "CO": 2.0,
    "MD": 2.0,
    "IN": 1.9,
    "MO": 1.8,
    "WI": 1.7,
    "MN": 1.7,
    "SC": 1.6,
    "AL": 1.4,
    "LA": 1.4,
    "KY": 1.3,
    "OR": 1.3,
    "OK": 1.2,
    "CT": 1.2,
    "UT": 1.1,
    "NV": 1.1,
    "IA": 1.0,
    "AR": 0.9,
    "KS": 0.9,
    "MS": 0.8,
    "NM": 0.7,
    "NE": 0.7,
    "ID": 0.6,
    "HI": 0.5,
    "NH": 0.5,
    "ME": 0.5,
    "WV": 0.5,
    "MT": 0.4,
    "RI": 0.4,
    "DE": 0.4,
    "SD": 0.3,
    "ND": 0.3,
    "AK": 0.3,
    "VT": 0.3,
    "WY": 0.3,
}

# Legal-entity suffixes and their weights.
LEGAL_SUFFIX_WEIGHTS: dict[str, float] = {
    "LLC": 0.45,
    "Inc.": 0.30,
    "Corp.": 0.13,
    "PLLC": 0.07,
    "L.P.": 0.05,
}

# Second word of a business name, e.g. "Harper Logistics".
NAME_DESCRIPTORS = [
    "Holdings",
    "Partners",
    "Group",
    "Logistics",
    "Digital",
    "Labs",
    "Consulting",
    "Construction",
    "Foods",
    "Health",
    "Media",
    "Systems",
    "Solutions",
    "Capital",
    "Studios",
    "Industries",
    "Supply",
    "Analytics",
    "Design",
    "Energy",
    "Robotics",
    "Hospitality",
    "Realty",
    "Dental",
    "Legal",
    "Engineering",
    "Marketing",
    "Security",
    "Transport",
    "Cloud",
    "Brewing",
    "Fitness",
    "Education",
    "Staffing",
    "Wellness",
    "Advisors",
    "Ventures",
    "Works",
    "Technologies",
    "Co",
]

# Suffix appended to the trade name of a business's additional accounts.
SECOND_ACCOUNT_TAGS = ["West", "East", "Labs", "Services", "Retail", "Ventures", "International"]


@dataclass(frozen=True)
class NamePools:
    last_names: np.ndarray  # unique surnames, used for business names and (later) users
    first_names: np.ndarray
    company_names: np.ndarray  # Faker company names for the merchant long tail


def build_name_pools(seed: int, n_companies: int) -> NamePools:
    """Build deterministic name pools. Only `n_companies` depends on the spec."""
    fake = Faker("en_US")
    fake.seed_instance(seed)
    last = sorted({fake.last_name() for _ in range(3000)})
    first = sorted({fake.first_name() for _ in range(1500)})
    companies = [fake.company() for _ in range(n_companies)]
    return NamePools(np.array(last), np.array(first), np.array(companies))
