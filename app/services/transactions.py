"""Transaction helpers shared by service modules."""

from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories.errors import translate_integrity_error


async def flush_session(session: AsyncSession) -> None:
    """Flush pending rows to the database, translating integrity failures.

    A flush is only needed when later statements in the same transaction depend
    on rows that have not been inserted yet (for example an audit event whose
    actor is the user being created). It applies the same error translation as
    :func:`commit_session`, so a race cannot surface a driver exception.
    """
    try:
        await session.flush()
    except IntegrityError as exc:
        await session.rollback()
        raise translate_integrity_error(exc) from exc
    except SQLAlchemyError:
        await session.rollback()
        raise


async def commit_session(session: AsyncSession) -> None:
    """Commit the current unit of work, translating integrity failures.

    The session is always rolled back when the commit fails so callers never
    observe a partially applied transaction.
    """
    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise translate_integrity_error(exc) from exc
    except SQLAlchemyError:
        await session.rollback()
        raise
