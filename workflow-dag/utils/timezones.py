from datetime import datetime
import pendulum


def apply_timezone_to_datetime(datetime_obj: datetime, time_zone: str) -> datetime:
    """
    Applies a specific timezone to a datetime

        Parameters:
            datetime_obj: datetime
            time_zone: str (check IANA time zone database for examples)

        Returns:
            datetime with a time zone
    """
    return pendulum.datetime(
        datetime_obj.year, datetime_obj.month, datetime_obj.day, tz=time_zone
    )


def parse_string_to_datetime(datetime_obj: datetime, time_zone: str) -> datetime:
    """
    Returns a datetime with specific timezone

        Parameters:
            datetime_obj: datetime
            time_zone: str (check IANA time zone database for examples)

        Returns:
            datetime with a time zone, or None (if there is no datetime)
    """
    if datetime_obj is None or datetime_obj == "":
        return None
    datetime_obj = apply_timezone_to_datetime(datetime_obj, time_zone)
    return datetime_obj
