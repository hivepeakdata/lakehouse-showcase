"""Load and validate the simulator spec (config/platforms.yml).

The spec is the contract for the simulator. Validation here catches structural
mistakes early: typos in keys, unknown data types, foreign keys that point at
missing tables or columns, generation order that would create a child before
its parent, and categorical weights that don't sum to 1.

Behavioral rules (`rules`, `lifecycle`) are plain English and are enforced by
the generators and by invariant tests, not here.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path
from typing import Literal, TypeVar

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

DEFAULT_SPEC_PATH = Path(__file__).resolve().parents[2] / "config" / "platforms.yml"

_DATA_TYPE_RE = re.compile(
    r"^(uuid|string|integer|boolean|date|timestamp_utc|decimal\(\s*\d+\s*,\s*\d+\s*\))$"
)
_WEIGHT_TOLERANCE = 1e-6
# "major.minor" (ADR 0036): no patch level, since a contract change is breaking or additive.
_CONTRACT_VERSION_RE = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")

PiiClass = Literal["direct", "sensitive", "quasi"]
"""Personal data classes (ADR 0038, phase 3 D4). A column without one is not personal data."""


def parse_contract_version(v: str) -> tuple[int, int]:
    """(major, minor) of a contract version; ValueError unless it is "major.minor"."""
    m = _CONTRACT_VERSION_RE.match(v)
    if not m:
        raise ValueError(f"contract_version {v!r} is not 'major.minor' (e.g. '1.0')")
    return int(m.group(1)), int(m.group(2))


P = TypeVar("P", bound=BaseModel)


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


# --------------------------------------------------------------------------
# Distributions
# --------------------------------------------------------------------------


class NumericDistribution(_Strict):
    type: Literal["lognormal", "uniform", "poisson", "normal"]
    median: float | None = None
    mean: float | None = None
    sigma: float | None = None
    min: float | None = None
    max: float | None = None
    offset: float | None = None
    round_to: float | None = None

    @model_validator(mode="after")
    def _check_params(self) -> NumericDistribution:
        required = {
            "lognormal": ("median", "sigma"),
            "uniform": ("min", "max"),
            "poisson": ("mean",),
            "normal": ("mean", "sigma"),
        }[self.type]
        missing = [p for p in required if getattr(self, p) is None]
        if missing:
            raise ValueError(f"{self.type} distribution requires {missing}")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError(f"min ({self.min}) > max ({self.max})")
        if self.sigma is not None and self.sigma <= 0:
            raise ValueError("sigma must be > 0")
        return self


CategoricalDistribution = dict[str | int | bool, float]
Distribution = NumericDistribution | CategoricalDistribution


def _check_categorical(dist: CategoricalDistribution, where: str) -> None:
    if not dist:
        raise ValueError(f"{where}: categorical distribution is empty")
    if any(w < 0 for w in dist.values()):
        raise ValueError(f"{where}: negative weight")
    total = sum(dist.values())
    if abs(total - 1.0) > _WEIGHT_TOLERANCE:
        raise ValueError(f"{where}: weights sum to {total:.6f}, expected 1.0")


# --------------------------------------------------------------------------
# Columns and tables
# --------------------------------------------------------------------------


class Reference(_Strict):
    table: str
    column: str
    cardinality: Literal["many_to_one", "one_to_one"] = "many_to_one"


class Column(_Strict):
    name: str
    data_type: str
    primary_key: bool = False
    nullable: bool = False
    null_rate: float | None = Field(default=None, ge=0, le=1)
    references: Reference | None = None
    distribution: Distribution | None = None
    values: list[str] | None = None
    format: str | None = None
    pii: PiiClass | None = None
    # For readers: what a value means. Generated into gold's column descriptions and Glue
    # comments (dbt/scripts/gen_gold_docs.py, ADR 0042); the simulator ignores it.
    description: str | None = None
    notes: str | None = None

    @field_validator("data_type")
    @classmethod
    def _known_type(cls, v: str) -> str:
        if not _DATA_TYPE_RE.match(v):
            raise ValueError(f"unknown data_type {v!r}")
        return v

    @field_validator("format")
    @classmethod
    def _valid_regex(cls, v: str | None) -> str | None:
        if v is not None:
            re.compile(v)
        return v

    @model_validator(mode="after")
    def _check(self) -> Column:
        if self.null_rate is not None and not self.nullable:
            raise ValueError(f"{self.name}: null_rate set on a non-nullable column")
        if self.primary_key and self.nullable:
            raise ValueError(f"{self.name}: primary key cannot be nullable")
        if isinstance(self.distribution, dict):
            _check_categorical(self.distribution, f"column {self.name}")
            # `values` lists every value the column can take (silver's accepted values), so it
            # must cover every drawn value. "other" may be a catch-all filled from a pool
            # (merchants.country), whose members `values` then lists instead of "other"; where
            # `values` adds nothing beyond the distribution, "other" is a real value
            # (merchants.category) and must be listed like any other.
            if self.values is not None:
                pool = set(self.values) - set(self.distribution)
                missing = set(self.distribution) - ({"other"} if pool else set()) - set(self.values)
                if missing:
                    raise ValueError(f"{self.name}: values miss drawn values {sorted(missing)}")
        return self


class PerParent(_Strict):
    table: str
    distribution: Distribution
    # Days after the parent's creation at which children beyond the first appear.
    # Without it, every child is created together with its parent.
    delay_days: NumericDistribution | None = None
    notes: str | None = None

    @model_validator(mode="after")
    def _check(self) -> PerParent:
        if isinstance(self.distribution, dict):
            _check_categorical(self.distribution, f"per_parent({self.table})")
            if not all(isinstance(k, int) and k >= 0 for k in self.distribution):
                raise ValueError("per_parent categorical keys must be non-negative integers")
        return self


class Rate(_Strict):
    per: str
    unit: Literal["day", "week", "month"]
    distribution: NumericDistribution
    notes: str | None = None


class Growth(_Strict):
    """Exponential growth of daily creations: expected rows/day = a * (1 + monthly_rate)^(t/month).

    `base_rows` (at scale 1) is the total expected by `reference_date`; the curve is anchored
    there, so it does not change with the simulation's as_of date.
    """

    monthly_rate: float = Field(gt=0)
    reference_date: date


class Volume(_Strict):
    base_rows: int | None = Field(default=None, gt=0)
    growth: Growth | None = None
    per_parent: PerParent | None = None
    rate: Rate | None = None
    notes: str | None = None

    @model_validator(mode="after")
    def _at_most_one(self) -> Volume:
        if self.growth is not None and self.base_rows is None:
            raise ValueError("growth requires base_rows")
        set_ = [k for k in ("base_rows", "per_parent", "rate") if getattr(self, k) is not None]
        if len(set_) > 1:
            raise ValueError(f"volume may set only one of base_rows/per_parent/rate, got {set_}")
        if not set_ and not self.notes:
            raise ValueError(
                "volume with no base_rows/per_parent/rate must explain itself in notes"
            )
        return self

    @property
    def parent_table(self) -> str | None:
        if self.per_parent:
            return self.per_parent.table
        if self.rate:
            return self.rate.per
        return None


# --------------------------------------------------------------------------
# Per-table generator parameters
# --------------------------------------------------------------------------
# `params` holds constants a generator needs that are neither a column distribution nor a
# volume. Each table's keys are declared here, so `sim validate` rejects misspelled or missing
# keys, out-of-range values and weights that don't sum to 1, instead of failing mid-backfill
# (or, for weights, silently rescaling them).


def _check_whole_days(dist: NumericDistribution, where: str) -> None:
    """A day count drawn as whole days, uniform over [min, max] inclusive, at least 1."""
    if (
        dist.type != "uniform"
        or not float(dist.min).is_integer()
        or not float(dist.max).is_integer()
    ):
        raise ValueError(f"{where} must be uniform with whole-day min and max")
    if dist.min < 1:
        raise ValueError(f"{where}.min must be >= 1")


class MerchantParams(_Strict):
    max_age_days: int = Field(gt=0)  # created_at falls up to this many days before start_date


class BusinessEntityParams(_Strict):
    earliest_formed_date: date
    two_word_name_share: float = Field(ge=0, le=1)  # "Harper Logistics" vs "Harper & Quinn"
    legal_suffix_weights: dict[str, float]

    @model_validator(mode="after")
    def _weights(self) -> BusinessEntityParams:
        _check_categorical(self.legal_suffix_weights, "legal_suffix_weights")
        return self


class LimitBounds(_Strict):
    """Bounds and rounding of a derived money limit."""

    min: float = Field(gt=0)
    max: float = Field(gt=0)
    round_to: float = Field(gt=0)

    @model_validator(mode="after")
    def _check(self) -> LimitBounds:
        if self.min > self.max:
            raise ValueError(f"min ({self.min}) > max ({self.max})")
        return self


def _check_headroom(d: NumericDistribution, name: str) -> None:
    """A multiple of expected monthly spend: needs a positive floor."""
    if d.min is None or d.min <= 0:
        raise ValueError(f"{name} needs min > 0")


class AccountParams(_Strict):
    trade_name_shorten_rate: float = Field(ge=0, le=1)  # 'Acme Holdings, LLC' -> 'Acme'
    # Lifecycle: daily hazards for an account that is open (active or suspended, as noted).
    close_hazard_per_day: float = Field(ge=0, le=1)  # active|suspended -> closed (terminal)
    suspend_hazard_per_day: float = Field(ge=0, le=1)  # active -> suspended
    suspend_return_share: float = Field(ge=0, le=1)  # share of suspensions that end by themselves
    suspend_return_days: NumericDistribution  # whole days until it ends, min..max inclusive
    # credit_limit = expected monthly spend x headroom, rounded and clipped (ADR 0006).
    credit_headroom: NumericDistribution
    credit_limit: LimitBounds  # also caps credit increases
    credit_increase_hazard_per_day: float = Field(ge=0, le=1)  # active accounts only
    credit_increase_min_age_days: int = Field(ge=0)  # "older than 6 months"
    credit_increase_factor: NumericDistribution  # new limit = old * factor, then rounded/capped

    @model_validator(mode="after")
    def _check(self) -> AccountParams:
        _check_whole_days(self.suspend_return_days, "suspend_return_days")
        if self.credit_increase_factor.min is None or self.credit_increase_factor.min <= 1:
            raise ValueError("credit_increase_factor.min must be > 1 (limits only go up)")
        _check_headroom(self.credit_headroom, "credit_headroom")
        return self


class UserParams(_Strict):
    # Multiplies the spec's per_parent poisson mean by the entity's employee_count_band.
    band_factor: dict[str, float]

    @model_validator(mode="after")
    def _check(self) -> UserParams:
        if any(f <= 0 for f in self.band_factor.values()):
            raise ValueError("band_factor values must be > 0")
        return self


class MembershipParams(_Strict):
    second_membership_rate: float = Field(ge=0, le=1)  # new users who also join another account
    removal_hazard_per_day: float = Field(ge=0, le=1)  # per active membership of an open account


class BudgetParams(_Strict):
    # Owner = an active member, by role; keys must be the membership roles (checked in Platform).
    owner_role_weights: dict[str, float]
    one_time_duration_days: NumericDistribution  # whole days from start_date to end_date
    archive_hazard_per_day: float = Field(ge=0, le=1)  # recurring budgets only
    # Monthly amount = expected monthly spend x spend_headroom, rounded to amount_round_to and
    # capped at the credit limit (ADR 0006).
    spend_headroom: NumericDistribution
    amount_round_to: float = Field(gt=0)
    # Whole-number multiplier of the monthly amount by period (keys: the `period` values), so a
    # quarterly or annual budget is not limited to one month's spend; whole numbers keep the
    # amount a multiple of `amount_round_to`.
    period_amount_factor: dict[str, int]

    @model_validator(mode="after")
    def _check(self) -> BudgetParams:
        if any(v < 1 for v in self.period_amount_factor.values()):
            raise ValueError("period_amount_factor values must be >= 1")
        _check_headroom(self.spend_headroom, "spend_headroom")
        _check_categorical(self.owner_role_weights, "owner_role_weights")
        _check_whole_days(self.one_time_duration_days, "one_time_duration_days")
        return self


class CardParams(_Strict):
    # Cardholder = an active member, by role; keys must be the membership roles.
    cardholder_role_weights: dict[str, float]
    freeze_hazard_per_day: float = Field(ge=0, le=1)  # active -> frozen
    unfreeze_share: float = Field(ge=0, le=1)  # share of freezes that end by themselves
    unfreeze_days: NumericDistribution  # whole days until such a freeze ends
    # By card type; keys must be the cards.type values (checked in Platform).
    cancel_hazard_per_day: dict[str, float]
    reissue_on_expiry_share: dict[str, float]
    expiry_years: int = Field(ge=1)
    # spend_limit = expected monthly spend x spend_headroom, rounded, capped at the budget's
    # monthly amount, x the budget's period factor (ADR 0006).
    spend_headroom: NumericDistribution
    spend_limit_round_to: float = Field(gt=0)

    @model_validator(mode="after")
    def _check(self) -> CardParams:
        _check_categorical(self.cardholder_role_weights, "cardholder_role_weights")
        _check_whole_days(self.unfreeze_days, "unfreeze_days")
        _check_headroom(self.spend_headroom, "spend_headroom")
        for name in ("cancel_hazard_per_day", "reissue_on_expiry_share"):
            if any(not 0 <= v <= 1 for v in getattr(self, name).values()):
                raise ValueError(f"{name} values must be in [0, 1]")
        return self


class Currency(_Strict):
    usd_rate: float = Field(gt=0)  # USD per unit of the currency
    decimals: int = Field(ge=0, le=2)  # minor units kept in original_amount


class TransactionParams(_Strict):
    # Multipliers of the daily purchase rate. Keys must match the column values (checked in
    # Platform).
    band_factor: dict[str, float]
    industry_factor: dict[str, float]
    weekday_factor: list[float] = Field(min_length=7, max_length=7)  # Mon..Sun
    month_factor: list[float] = Field(min_length=12, max_length=12)  # Jan..Dec
    first_purchase_within_days: int = Field(ge=1)
    merchant_zipf_s: float = Field(gt=0)
    # Keys must be the merchants.category values.
    category_median_amount: dict[str, float]
    clear_days: NumericDistribution
    cancel_days: NumericDistribution
    refund_share: float = Field(ge=0, le=1)
    refund_delay_days: NumericDistribution
    # Merchant country -> ISO currency; every non-USD currency needs a rate.
    country_currency: dict[str, str]
    currencies: dict[str, Currency]

    @model_validator(mode="after")
    def _check(self) -> TransactionParams:
        for name in ("band_factor", "industry_factor", "category_median_amount"):
            if any(v <= 0 for v in getattr(self, name).values()):
                raise ValueError(f"{name} values must be > 0")
        if any(v < 0 for v in [*self.weekday_factor, *self.month_factor]) or not any(
            self.weekday_factor
        ):
            raise ValueError("weekday_factor and month_factor must be >= 0, weekdays not all 0")
        for name in ("clear_days", "cancel_days", "refund_delay_days"):
            _check_whole_days(getattr(self, name), name)
        # Invariant 4: nothing may stay pending for more than 7 days.
        if max(self.clear_days.max, self.cancel_days.max) > 7:
            raise ValueError("clear_days.max and cancel_days.max must be <= 7 (invariant 4)")
        missing = set(self.country_currency.values()) - set(self.currencies) - {"USD"}
        if missing:
            raise ValueError(f"currencies without a rate: {sorted(missing)}")
        if "USD" in self.currencies:
            raise ValueError("USD is the settlement currency and takes no rate")
        if self.country_currency.get("US") != "USD":
            raise ValueError("country_currency.US must be USD")
        return self


# A table without an entry here must not set params.
TABLE_PARAMS: dict[str, type[BaseModel]] = {
    "merchants": MerchantParams,
    "business_entities": BusinessEntityParams,
    "accounts": AccountParams,
    "users": UserParams,
    "account_user_memberships": MembershipParams,
    "budgets": BudgetParams,
    "cards": CardParams,
    "transactions": TransactionParams,
}


class Table(_Strict):
    name: str
    grain: str
    contract_version: str
    scaled: bool = True
    volume: Volume
    # Parsed generator constants: an instance of TABLE_PARAMS[name], or None for tables without
    # any. Read them with `params_as(Model)` so values arrive typed (e.g. a real `date`).
    params: BaseModel | None = None
    columns: list[Column]
    rules: list[str] = []
    lifecycle: list[str] = []

    @field_validator("contract_version")
    @classmethod
    def _version(cls, v: str) -> str:
        parse_contract_version(v)
        return v

    @model_validator(mode="after")
    def _check(self) -> Table:
        names = [c.name for c in self.columns]
        dupes = {n for n in names if names.count(n) > 1}
        if dupes:
            raise ValueError(f"table {self.name}: duplicate columns {sorted(dupes)}")
        pks = [c.name for c in self.columns if c.primary_key]
        if len(pks) != 1:
            raise ValueError(f"table {self.name}: expected exactly one primary key, got {pks}")
        return self

    @model_validator(mode="before")
    @classmethod
    def _parse_params(cls, data: object) -> object:
        """Validate raw `params` against the table's model and keep the parsed instance."""
        if not isinstance(data, dict) or isinstance(data.get("params"), BaseModel):
            return data
        name, raw = data.get("name"), data.get("params")
        model = TABLE_PARAMS.get(name)
        if model is None:
            if raw:
                raise ValueError(f"table {name}: unexpected params {sorted(raw)}")
            return data
        try:
            parsed = model.model_validate(raw or {})
        except ValidationError as e:
            raise ValueError(f"table {name}: invalid params: {e}") from e
        return {**data, "params": parsed}

    def params_as(self, model: type[P]) -> P:
        """The table's params, typed. Fails if this table's params are not a `model`."""
        if not isinstance(self.params, model):
            raise TypeError(f"table {self.name}: params are not {model.__name__}")
        return self.params

    def column(self, name: str) -> Column:
        for c in self.columns:
            if c.name == name:
                return c
        raise KeyError(f"{self.name}.{name}")

    @property
    def primary_key(self) -> str:
        return next(c.name for c in self.columns if c.primary_key)

    @property
    def dependencies(self) -> set[str]:
        """Tables that must be generated before this one."""
        deps = {c.references.table for c in self.columns if c.references}
        if self.volume.parent_table:
            deps.add(self.volume.parent_table)
        deps.discard(self.name)
        return deps


def _check_param_keys(table: str, params: BaseModel, by_name: dict[str, Table]) -> None:
    """Role- and type-keyed params must name exactly the values their columns can take."""
    roles = set(by_name["account_user_memberships"].column("role").distribution)
    types = set(by_name["cards"].column("type").distribution)
    periods = set(by_name["budgets"].column("period").distribution)
    expected = {
        "period_amount_factor": periods,
        "owner_role_weights": roles,
        "cardholder_role_weights": roles,
        "cancel_hazard_per_day": types,
        "reissue_on_expiry_share": types,
    }
    for name, values in expected.items():
        keys = getattr(params, name, None)
        if keys is not None and set(keys) != values:
            raise ValueError(
                f"{table}.params.{name} keys {sorted(keys)} must match {sorted(values)}"
            )


def _check_transaction_keys(params: TransactionParams, by_name: dict[str, Table]) -> None:
    """Keyed factors must name exactly the values of the columns they key on."""
    entities, merchants = by_name["business_entities"], by_name["merchants"]
    expected = {
        "band_factor": set(entities.column("employee_count_band").distribution),
        "industry_factor": set(entities.column("industry_naics").distribution),
        "category_median_amount": set(merchants.column("category").distribution),
    }
    for name, values in expected.items():
        keys = set(getattr(params, name))
        if keys != values:
            raise ValueError(
                f"transactions.params.{name} keys {sorted(keys)} must match {sorted(values)}"
            )
    # Merchant countries come from the column, except the catch-all bucket, which the
    # generator fills from a pool (checked against pools.OTHER_COUNTRIES in the tests).
    countries = set(merchants.column("country").distribution) - {"other"}
    missing = countries - set(params.country_currency)
    if missing:
        raise ValueError(f"transactions.params.country_currency misses {sorted(missing)}")


class Platform(_Strict):
    description: str
    generation_order: list[str]
    tables: list[Table]

    @model_validator(mode="after")
    def _check(self) -> Platform:
        by_name = {t.name: t for t in self.tables}
        if len(by_name) != len(self.tables):
            raise ValueError("duplicate table names")
        if sorted(self.generation_order) != sorted(by_name):
            raise ValueError(
                "generation_order must list every table exactly once: "
                f"order={self.generation_order}, tables={sorted(by_name)}"
            )
        position = {name: i for i, name in enumerate(self.generation_order)}
        for t in self.tables:
            for c in t.columns:
                if c.references is None:
                    continue
                ref = c.references
                if ref.table not in by_name:
                    raise ValueError(f"{t.name}.{c.name} references unknown table {ref.table}")
                target = by_name[ref.table]
                if ref.column not in {x.name for x in target.columns}:
                    raise ValueError(
                        f"{t.name}.{c.name} references unknown column {ref.table}.{ref.column}"
                    )
                if target.column(ref.column).data_type != c.data_type:
                    raise ValueError(
                        f"{t.name}.{c.name} type differs from {ref.table}.{ref.column}"
                    )
            if isinstance(t.params, UserParams):
                bands = set(by_name["business_entities"].column("employee_count_band").distribution)
                if set(t.params.band_factor) != bands:
                    raise ValueError(
                        f"users.params.band_factor keys {sorted(t.params.band_factor)} must match "
                        f"employee_count_band values {sorted(bands)}"
                    )
            if isinstance(t.params, (BudgetParams, CardParams)):
                _check_param_keys(t.name, t.params, by_name)
            if isinstance(t.params, TransactionParams):
                _check_transaction_keys(t.params, by_name)
            for dep in t.dependencies:
                if dep not in by_name:
                    raise ValueError(f"{t.name} depends on unknown table {dep}")
                if position[dep] >= position[t.name]:
                    raise ValueError(f"{t.name} must come after {dep} in generation_order")
        return self

    def table(self, name: str) -> Table:
        for t in self.tables:
            if t.name == name:
                return t
        raise KeyError(name)


# --------------------------------------------------------------------------
# Top level
# --------------------------------------------------------------------------


class Defaults(_Strict):
    seed: int = 42
    scale: float = Field(default=1.0, gt=0)
    start_date: date
    as_of_date: date | None = None
    timezone: Literal["UTC"] = "UTC"


class Output(_Strict):
    format: Literal["parquet"] = "parquet"
    path_template: str
    max_rows_per_file: int = Field(default=250_000, gt=0)
    state_days_kept: int = Field(default=7, gt=0)
    metadata_columns: list[Column] = []


class ColumnTarget(_Strict):
    table: str
    column: str
    rate: float = Field(ge=0, le=1)


class LateArrival(_Strict):
    rate: float = Field(ge=0, le=1)
    delay_days: NumericDistribution

    @model_validator(mode="after")
    def _whole_days(self) -> LateArrival:
        _check_whole_days(self.delay_days, "late_arrival.delay_days")
        return self


NoiseVariant = Literal["upper", "lower", "leading_space", "trailing_space", "double_space"]


class RateFrom(_Strict):
    """A rate that applies from `date` (by event day) on."""

    date: date
    rate: float = Field(ge=0, le=1)


class DescriptorNoise(ColumnTarget):
    """Raw card statement descriptors in place of a name (ADR 0008)."""

    rate_from: RateFrom | None = None
    prefixes: dict[str, float]  # "" = no prefix
    reference_share: float = Field(ge=0, le=1)
    reference_length: int = Field(gt=0)  # characters after the '*'
    max_length: int = Field(gt=0)

    @model_validator(mode="after")
    def _prefixes(self) -> DescriptorNoise:
        _check_categorical(self.prefixes, "descriptor_noise.prefixes")
        # The longest prefix plus '*' + reference must leave at least one character for the name.
        reference = 1 + self.reference_length
        too_long = [p for p in self.prefixes if len(p) + reference >= self.max_length]
        if too_long:
            raise ValueError(
                f"descriptor_noise prefixes {too_long} plus a {reference}-character reference "
                f"leave no room for a name within max_length {self.max_length}"
            )
        return self


class SchemaDrift(_Strict):
    """An upstream schema change from `effective_date` on (by arrival day, ADR 0008). Only
    renames for now; other kinds come back when a spec entry needs one."""

    table: str
    effective_date: date
    change: Literal["rename_column"]
    from_: str = Field(alias="from")
    to: str
    # The table's contract version from effective_date on. Every drift kind is breaking (ADR
    # 0036), so it starts a major version: "N.0" with N >= 2 (landing days before it are older).
    contract_version: str
    notes: str | None = None

    @field_validator("contract_version")
    @classmethod
    def _starts_a_major(cls, v: str) -> str:
        major, minor = parse_contract_version(v)
        if major < 2 or minor != 0:
            raise ValueError(
                f"schema_drift contract_version {v!r}: a breaking change starts N.0, N >= 2"
            )
        return v


class Corruption(_Strict):
    enabled: bool = True
    duplicate_row_rate: float = Field(default=0.0, ge=0, le=1)
    duplicate_cross_batch_share: float = Field(default=0.0, ge=0, le=1)
    late_arrival: LateArrival | None = None
    null_injection: list[ColumnTarget] = []
    whitespace_and_case_noise: list[ColumnTarget] = []
    whitespace_and_case_variants: list[NoiseVariant] = []
    descriptor_noise: list[DescriptorNoise] = []
    schema_drift: list[SchemaDrift] = []

    @model_validator(mode="after")
    def _variants(self) -> Corruption:
        if self.whitespace_and_case_noise and not self.whitespace_and_case_variants:
            raise ValueError("whitespace_and_case_noise needs whitespace_and_case_variants")
        if len(set(self.whitespace_and_case_variants)) != len(self.whitespace_and_case_variants):
            raise ValueError("whitespace_and_case_variants has repeats")
        return self


class Spec(_Strict):
    version: Literal[2]
    defaults: Defaults
    output: Output
    corruption: Corruption = Corruption()
    platforms: dict[str, Platform]

    @model_validator(mode="after")
    def _check_corruption_targets(self) -> Spec:
        tables = {t.name: t for p in self.platforms.values() for t in p.tables}
        for t in tables.values():
            g = t.volume.growth
            if g is not None and g.reference_date <= self.defaults.start_date:
                raise ValueError(f"{t.name}: growth.reference_date must be after start_date")
        c = self.corruption
        text_targets = [*c.whitespace_and_case_noise, *c.descriptor_noise]
        for tgt, is_text in [(t, False) for t in c.null_injection] + [
            (t, True) for t in text_targets
        ]:
            if tgt.table not in tables:
                raise ValueError(f"corruption targets unknown table {tgt.table}")
            cols = {col.name: col for col in tables[tgt.table].columns}
            col = cols.get(tgt.column)
            if col is None:
                raise ValueError(f"corruption targets unknown column {tgt.table}.{tgt.column}")
            if col.primary_key:
                raise ValueError(f"corruption must not target primary key {tgt.table}.{tgt.column}")
            if is_text and col.data_type != "string":
                raise ValueError(f"text noise needs a string column, not {tgt.table}.{tgt.column}")
        for drift in c.schema_drift:
            if drift.table not in tables:
                raise ValueError(f"schema_drift targets unknown table {drift.table}")
            names = {col.name for col in tables[drift.table].columns}
            if drift.from_ not in names:
                raise ValueError(f"schema_drift renames unknown column {drift.table}.{drift.from_}")
            if drift.to in names:
                raise ValueError(
                    f"schema_drift renames to existing column {drift.table}.{drift.to}"
                )
            drift_major = parse_contract_version(drift.contract_version)[0]
            table_major = parse_contract_version(tables[drift.table].contract_version)[0]
            if drift_major > table_major:
                raise ValueError(
                    f"schema_drift on {drift.table} starts contract {drift.contract_version}, "
                    f"past the table's contract_version {tables[drift.table].contract_version}"
                )
        return self


def load_spec(path: str | Path = DEFAULT_SPEC_PATH) -> Spec:
    """Parse and validate the spec. Raises pydantic.ValidationError on problems."""
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    return Spec.model_validate(raw)
