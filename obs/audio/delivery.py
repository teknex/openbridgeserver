"""Player settings. A saved Admin override always wins, including explicit off."""

import re
from ipaddress import ip_network
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, HttpUrl

from obs.config import get_settings
from obs.db.database import Database

DELIVERY_KEY = "audio.delivery"
_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")


def _base_url(raw: str) -> str:
    # HttpUrl normalizes malformed inputs such as http:server and backslashes.
    # Reject those before normalization so the saved target is unambiguous.
    parts = urlsplit(raw)
    if not parts.hostname or parts.netloc.endswith(":") or parts.port == 0 or re.search(r"[\s\x00-\x1f\x7f\\?#@]", raw):
        raise ValueError
    url = HttpUrl(raw)
    if url.host in {"0.0.0.0", "[::]"}:
        raise ValueError
    if not url.host.startswith("["):
        # Do not turn abbreviated or octal IPv4 input into a different target.
        if parts.hostname != url.host and (parts.hostname.isascii() or re.fullmatch(r"[0-9.]+", url.host)):
            raise ValueError
        if len(url.host) > 254 or not all(_HOST_LABEL.fullmatch(label) for label in url.host.removesuffix(".").split(".")):
            raise ValueError
    # Percent-encoding can exceed HttpUrl's length limit on the next read.
    canonical = str(url).rstrip("/")
    HttpUrl(canonical)
    return canonical


class DeliverySettings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    enabled: bool
    base_url: str | None
    allowed_networks: list[str]

    def validated(self) -> "DeliverySettings":
        if self.enabled and not self.base_url:
            raise ValueError("missingUrl")
        if self.enabled and not self.allowed_networks:
            raise ValueError("missingNetworks")
        try:
            base = _base_url(self.base_url) if self.base_url else None
        except ValueError as exc:
            raise ValueError("invalidUrl") from exc
        try:
            # Don't silently widen a host with a mistyped mask into a whole subnet.
            if len(self.allowed_networks) > 64:
                raise ValueError
            networks = [ip_network(entry) for entry in self.allowed_networks]
            if any(net.prefixlen == 0 for net in networks):
                raise ValueError
        except ValueError as exc:
            raise ValueError("invalidNetworks") from exc
        return DeliverySettings(enabled=self.enabled, base_url=base, allowed_networks=list(dict.fromkeys(map(str, networks))))


class DeliveryStatus(DeliverySettings):
    source: Literal["admin", "startup", "default", "invalid"]
    startup_enabled: bool


async def delivery_status(db: Database) -> DeliveryStatus:
    startup = get_settings().audio
    enabled = bool(startup.base_url and startup.allowed_networks)
    row = await db.fetchone("SELECT value FROM app_settings WHERE key=?", (DELIVERY_KEY,))
    if row is None:
        return DeliveryStatus(
            enabled=enabled,
            base_url=str(startup.base_url).rstrip("/") if startup.base_url else None,
            allowed_networks=startup.allowed_networks,
            source="startup" if startup.base_url or startup.allowed_networks else "default",
            startup_enabled=enabled,
        )
    try:
        saved = DeliverySettings.model_validate_json(row["value"]).validated()
    except ValueError:
        # A damaged override must not silently re-enable startup delivery.
        return DeliveryStatus(enabled=False, base_url=None, allowed_networks=[], source="invalid", startup_enabled=enabled)
    return DeliveryStatus(**saved.model_dump(), source="admin", startup_enabled=enabled)
