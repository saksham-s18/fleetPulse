"""Shared column type for string-backed enums.

Enums are stored as constrained ``VARCHAR`` (never native PostgreSQL ``ENUM``)
so adding a value needs a plain CHECK-constraint migration instead of
``ALTER TYPE``.
"""

from enum import Enum as PyEnum

from sqlalchemy import Enum

from app.models.enums import enum_values


def enum_column(enum_type: type[PyEnum], name: str, *, length: int = 16) -> Enum:
    """Return the SQLAlchemy type for ``enum_type`` persisted as a checked string."""
    return Enum(
        enum_type,
        values_callable=enum_values,
        native_enum=False,
        create_constraint=True,
        validate_strings=True,
        length=length,
        name=name,
    )
