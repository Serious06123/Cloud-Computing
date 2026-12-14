"""Enterprise Cold-Chain Operations Portal package (FastAPI + PostgreSQL 16 + Kafka KRaft HA)."""

__version__ = "2.0.0"

ROLE_OPERATOR = "operator"
ROLE_QA = "qa"
ROLE_ADMIN = "admin"
ALL_ROLES = (ROLE_OPERATOR, ROLE_QA, ROLE_ADMIN)

SITE_HCM = "site-hcm"
SITE_HN = "site-hn"
SITE_ALL = "ALL"

INCIDENT_OPEN = "OPEN"
INCIDENT_ACK = "ACKNOWLEDGED"
INCIDENT_QUARANTINED = "QUARANTINED"
INCIDENT_CLOSED_RELEASED = "CLOSED_RELEASED"
INCIDENT_CLOSED_REJECTED = "CLOSED_REJECTED"

ACTIVE_INCIDENT_STATUSES = (INCIDENT_OPEN, INCIDENT_ACK, INCIDENT_QUARANTINED)
CLOSED_INCIDENT_STATUSES = (INCIDENT_CLOSED_RELEASED, INCIDENT_CLOSED_REJECTED)

MONITORED_KAFKA_TOPICS = (
    "iot.temperature",
    "iot.device.status",
    "iot.temperature.dlq",
)


def normalize_site_id(site_id: str | None, device_id: str | None = None) -> str:
    """Normalize shorthand branch IDs (e.g. 'hcm' -> 'site-hcm') so RBAC scope filtering never misses records."""
    raw = (site_id or "").strip().lower()
    if raw in ("site-hcm", "hcm", "hcmc", "hochiminh"):
        return SITE_HCM
    if raw in ("site-hn", "hn", "hanoi"):
        return SITE_HN
    if raw.startswith("site-"):
        return raw

    dev = (device_id or "").strip().lower()
    if dev.startswith("hcm-") or "hcm" in dev:
        return SITE_HCM
    if dev.startswith("hn-") or "hn" in dev:
        return SITE_HN
    return raw or SITE_HCM
