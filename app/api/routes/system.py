"""System-level diagnostics for the UI.

Currently just outbound connectivity — whether the host running the crawler can
reach the public internet. The UI calls this before starting a crawl so a user
with no (or a very slow) connection is told to connect first instead of
watching a job hang, and ``/connectivity`` is the contract that check is built
on.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from app.security.auth import get_current_user
from app.services.connectivity_service import check_outbound_connectivity

router = APIRouter()


@router.get("/connectivity")
async def get_connectivity(
    force: bool = Query(
        False,
        description="Probe again immediately instead of reusing the cached result.",
    ),
    _: dict = Depends(get_current_user),
):
    """Report whether the crawler host can reach the public internet.

    Requires authentication (the UI only checks while signed in). ``online`` is
    the field the UI acts on: when false, a crawl started now cannot succeed, so
    the UI tells the user to connect to the internet and try again.
    """
    result = await check_outbound_connectivity(force=force)
    return result.as_dict()
