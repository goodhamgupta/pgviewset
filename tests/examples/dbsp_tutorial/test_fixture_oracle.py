from __future__ import annotations

from datetime import date

import pytest
from examples.dbsp_tutorial.constants import FIXTURE_SHA256
from examples.dbsp_tutorial.domain import (
    InputRecord,
    MonthlyTotal,
    MonthlyWithAverage,
    RollingAverage,
    SignedTopMonth,
    TopMonth,
    Vaccination,
    VaccinationRate,
)
from examples.dbsp_tutorial.oracle import (
    read_vaccinations_csv,
    tutorial_1,
    tutorial_2,
    tutorial_3,
    tutorial_4,
    tutorial_5,
    tutorial_6,
    tutorial_7,
    tutorial_8,
    tutorial_9,
    verify_fixture,
)


@pytest.fixture(scope="module")
def rows() -> tuple[Vaccination, ...]:
    return read_vaccinations_csv()


def test_pinned_fixture_and_basic_tutorial_outputs(
    rows: tuple[Vaccination, ...],
) -> None:
    verification = verify_fixture()
    assert verification.sha256 == FIXTURE_SHA256
    assert verification.row_count == 3_961
    assert verification.null_daily_vaccinations == 12
    assert verification.uk_row_count == 3_083
    assert verification.monthly_group_count == 105

    records = tutorial_1(rows)
    assert len(records) == 3_961
    assert records[:5] == (
        InputRecord(1, "England", date(2021, 1, 10), 18_637, None),
        InputRecord(2, "England", date(2021, 1, 11), 18_638, 140_441),
        InputRecord(3, "England", date(2021, 1, 12), 18_639, 164_043),
        InputRecord(4, "England", date(2021, 1, 13), 18_640, 192_088),
        InputRecord(5, "England", date(2021, 1, 14), 18_641, 213_978),
    )
    assert tutorial_2(rows).record_count == 3_961
    assert len(tutorial_3(rows)) == 3_083


def test_monthly_aggregate_rolling_range_and_join(
    rows: tuple[Vaccination, ...],
) -> None:
    assert tutorial_4(rows)[:6] == (
        MonthlyTotal("England", 2021, 1, 5_600_174),
        MonthlyTotal("England", 2021, 2, 9_377_418),
        MonthlyTotal("England", 2021, 3, 11_861_175),
        MonthlyTotal("England", 2021, 4, 11_288_945),
        MonthlyTotal("England", 2021, 5, 13_772_946),
        MonthlyTotal("England", 2021, 6, 10_944_915),
    )
    assert tutorial_5(rows)[:6] == (
        RollingAverage("England", 2021, 1, 5_600_174),
        RollingAverage("England", 2021, 2, 7_488_796),
        RollingAverage("England", 2021, 3, 8_946_255),
        RollingAverage("England", 2021, 4, 10_842_512),
        RollingAverage("England", 2021, 5, 12_307_688),
        RollingAverage("England", 2021, 6, 12_002_268),
    )
    assert tutorial_6(rows)[:3] == (
        MonthlyWithAverage("England", 2021, 1, 5_600_174, 5_600_174),
        MonthlyWithAverage("England", 2021, 2, 9_377_418, 7_488_796),
        MonthlyWithAverage("England", 2021, 3, 11_861_175, 8_946_255),
    )


def test_rolling_average_uses_month_ordinal_range_not_row_count() -> None:
    sparse = (
        Vaccination("England", date(2021, 1, 1), 1, 10),
        Vaccination("England", date(2021, 3, 1), 2, 20),
        Vaccination("England", date(2021, 4, 1), 3, 40),
    )
    assert tutorial_5(sparse) == (
        RollingAverage("England", 2021, 1, 10),
        RollingAverage("England", 2021, 3, 15),
        RollingAverage("England", 2021, 4, 30),
    )


def test_top_three_is_complete_and_deterministic(
    rows: tuple[Vaccination, ...],
) -> None:
    assert tutorial_7(rows) == (
        TopMonth("England", 2021, 12, 14_801_300, 1),
        TopMonth("England", 2021, 5, 13_772_946, 2),
        TopMonth("England", 2021, 3, 11_861_175, 3),
        TopMonth("Northern Ireland", 2021, 12, 489_059, 1),
        TopMonth("Northern Ireland", 2021, 4, 436_870, 2),
        TopMonth("Northern Ireland", 2021, 5, 394_047, 3),
        TopMonth("Scotland", 2021, 12, 1_388_549, 1),
        TopMonth("Scotland", 2021, 5, 1_272_194, 2),
        TopMonth("Scotland", 2021, 6, 1_244_155, 3),
        TopMonth("Wales", 2021, 3, 836_844, 1),
        TopMonth("Wales", 2021, 12, 822_945, 2),
        TopMonth("Wales", 2021, 4, 707_714, 3),
    )

    tied = (
        Vaccination("England", date(2021, 1, 1), 1, 10),
        Vaccination("England", date(2022, 1, 1), 2, 10),
        Vaccination("England", date(2022, 2, 1), 3, 10),
        Vaccination("England", date(2022, 3, 1), 4, 9),
    )
    assert [(item.report_year, item.report_month) for item in tutorial_7(tied)] == [
        (2022, 2),
        (2022, 1),
        (2021, 1),
    ]


def test_cumulative_population_join(rows: tuple[Vaccination, ...]) -> None:
    rates = tutorial_8(rows)
    assert rates[:6] == (
        VaccinationRate("England", 2021, 1, 5_600_174, 56_286_961),
        VaccinationRate("England", 2021, 2, 14_977_592, 56_286_961),
        VaccinationRate("England", 2021, 3, 26_838_767, 56_286_961),
        VaccinationRate("England", 2021, 4, 38_127_712, 56_286_961),
        VaccinationRate("England", 2021, 5, 51_900_658, 56_286_961),
        VaccinationRate("England", 2021, 6, 62_845_573, 56_286_961),
    )
    assert format(rates[0].percent, ".2f") == "9.95"


def test_incremental_batches_and_first_three_signed_deltas(
    rows: tuple[Vaccination, ...],
) -> None:
    steps = tutorial_9(rows)
    assert [step.input_count for step in steps] == [500] * 7 + [461]
    assert steps[0].changes == (
        SignedTopMonth("England", 2021, 3, 11_861_175, 1),
        SignedTopMonth("England", 2021, 5, 13_772_946, 1),
        SignedTopMonth("England", 2021, 12, 14_801_300, 1),
    )
    assert steps[1].changes == (
        SignedTopMonth("Northern Ireland", 2021, 3, 328_990, 1),
        SignedTopMonth("Northern Ireland", 2021, 5, 394_047, 1),
        SignedTopMonth("Northern Ireland", 2021, 4, 436_870, 1),
    )
    assert steps[2].changes == (
        SignedTopMonth("Northern Ireland", 2021, 3, 328_990, -1),
        SignedTopMonth("Northern Ireland", 2021, 12, 489_059, 1),
    )
