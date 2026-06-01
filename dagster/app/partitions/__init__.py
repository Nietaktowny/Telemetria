import dagster as dg

daily_including_today = dg.DailyPartitionsDefinition(
    start_date="2026-01-01",
    timezone="Europe/Warsaw",
    end_offset=1
)