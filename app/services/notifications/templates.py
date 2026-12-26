"""The e-mails FleetPulse sends: one layout, plain text and HTML.

Every value is escaped. Links point to the configured address only and never
carry a token or an identifier.
"""

from __future__ import annotations

from dataclasses import dataclass
from html import escape

from app.models.enums import AlertSeverity
from app.security.permissions import OrganizationRole

_ACCENT = {
    AlertSeverity.INFO: "#2563eb",
    AlertSeverity.WARNING: "#b45309",
    AlertSeverity.CRITICAL: "#b91c1c",
}


@dataclass(frozen=True, slots=True)
class RenderedEmail:
    subject: str
    text: str
    html: str


def _layout(
    *,
    organization: str,
    heading: str,
    paragraphs: list[str],
    code: str | None,
    footer: str,
    url: str | None,
    accent: str,
    link: str = "Open FleetPulse",
) -> tuple[str, str]:
    lines = [heading, "", *(line for item in paragraphs for line in (item, ""))]
    if code is not None:
        lines += [f"    {code}", ""]
    if url is not None:
        lines += [f"{link}: {url}", ""]
    text = "\n".join([*lines, "-- ", f"{organization} · FleetPulse", footer, ""])

    parts = [f'<p style="margin:0 0 16px">{escape(item)}</p>' for item in paragraphs]
    if code is not None:
        parts.append(
            '<p style="margin:0 0 16px;padding:12px;background:#f3f4f6;border-radius:6px;'
            f'font-family:monospace;word-break:break-all">{escape(code)}</p>'
        )
    if url is not None:
        parts.append(
            f'<p style="margin:0 0 16px"><a href="{escape(url)}" style="color:{accent}">'
            f"{escape(link)}</a></p>"
        )
    html = (
        '<!doctype html><html lang="en"><body style="margin:0;padding:24px;background:#f3f4f6;'
        'font-family:Arial,Helvetica,sans-serif;font-size:15px;line-height:1.5;color:#111827">'
        '<div style="max-width:560px;margin:0 auto;padding:24px;background:#ffffff;'
        f'border-top:4px solid {accent};border-radius:6px">'
        f'<p style="margin:0 0 8px;font-size:13px;color:#4b5563">{escape(organization)} &middot; '
        "FleetPulse</p>"
        f'<h1 style="margin:0 0 16px;font-size:20px">{escape(heading)}</h1>'
        f"{''.join(parts)}"
        '<p style="margin:16px 0 0;font-size:12px;color:#6b7280">'
        f"{escape(footer)}</p></div></body></html>"
    )
    return text, html


def notification_email(
    *,
    organization: str,
    severity: AlertSeverity,
    title: str,
    body: str,
    url: str | None,
) -> RenderedEmail:
    text, html = _layout(
        organization=organization,
        heading=title,
        paragraphs=[body],
        code=None,
        footer=(
            f"You receive this because you are a member of {organization}. "
            "Change what is e-mailed to you in your notification preferences."
        ),
        url=url,
        accent=_ACCENT[severity],
    )
    prefix = "Critical: " if severity is AlertSeverity.CRITICAL else ""
    return RenderedEmail(f"[{organization}] {prefix}{title}", text, html)


def invitation_email(
    *,
    organization: str,
    role: OrganizationRole,
    token: str,
    valid_until: str,
    url: str | None,
) -> RenderedEmail:
    if url is not None:
        # In the fragment, which browsers keep to themselves.
        url = f"{url.rstrip('/')}/invitation#code={token}"
    text, html = _layout(
        organization=organization,
        heading=f"You are invited to join {organization} on FleetPulse",
        paragraphs=[
            f"You were invited as {role.value.replace('_', ' ')}. To join, sign in to FleetPulse "
            "with this e-mail address, or create your account, and use this invitation code:",
            f"The code works once, until {valid_until}. It gives access to the organization: "
            "do not forward it.",
        ],
        code=token,
        footer="If you did not expect this invitation, ignore this message.",
        url=url,
        accent=_ACCENT[AlertSeverity.INFO],
        link="Accept the invitation",
    )
    return RenderedEmail(f"Invitation to join {organization} on FleetPulse", text, html)
