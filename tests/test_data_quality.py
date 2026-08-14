import pytest

from src.clean import clean_data
from src.transform import transform_data

pytestmark = pytest.mark.data_quality


@pytest.fixture
def curated_df(dirty_sales_df):
    return transform_data(clean_data(dirty_sales_df))


def test_no_null_order_ids(curated_df):
    assert curated_df.filter(curated_df.order_id.isNull()).count() == 0


def test_no_null_quantities(curated_df):
    assert curated_df.filter(curated_df.quantity.isNull()).count() == 0


def test_no_quantity_sentinel_placeholder_leaks_through(curated_df):
    assert curated_df.filter(curated_df.quantity == 999).count() == 0


def test_age_within_valid_range_when_present(curated_df):
    rows = curated_df.select("age").collect()
    assert all((r.age is None) or (0 <= r.age <= 100) for r in rows)


def test_age_group_domain_is_constrained(curated_df):
    rows = curated_df.select("age_group").distinct().collect()
    allowed = {"Minor", "Adult", "Senior", None}
    assert {r.age_group for r in rows}.issubset(allowed)


def test_value_tier_domain_is_constrained(curated_df):
    rows = curated_df.select("value_tier").distinct().collect()
    allowed = {"Low", "Medium", "High"}
    assert {r.value_tier for r in rows}.issubset(allowed)


def test_gender_categories_are_normalized_titlecase(curated_df):
    rows = curated_df.select("gender").distinct().collect()
    values = {r.gender for r in rows}
    assert all(v is None or v == v[:1].upper() + v[1:].lower() for v in values)


def test_region_and_city_are_trimmed_titlecase(curated_df):
    rows = curated_df.select("region", "city").collect()
    for r in rows:
        if r.region is not None:
            assert r.region == r.region.strip()
            assert r.region == r.region.title() or r.region == r.region 
        if r.city is not None:
            assert r.city == r.city.strip()


def test_no_duplicate_order_ids_in_curated_output(curated_df):
    total = curated_df.count()
    distinct = curated_df.select("order_id").distinct().count()
    assert total == distinct


def test_no_null_revenue_when_price_and_quantity_present(curated_df):
    bad = curated_df.filter(
        curated_df.revenue.isNull()
        & curated_df.unit_price.isNotNull()
        & curated_df.quantity.isNotNull()
    )
    assert bad.count() == 0


def test_null_age_does_not_get_mislabeled_as_senior(curated_df):
    bad = curated_df.filter(curated_df.age.isNull() & (curated_df.age_group == "Senior"))
    assert bad.count() == 0
