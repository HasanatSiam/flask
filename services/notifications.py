"""
Shared Notification Service
===========================
Sends notifications through the Node.js Notifications API
(`POST {NODE_NOTIFICATION_API_URL}`, default https://129.146.123.215/api/v1/notifications)
so they are stored AND pushed in real time to the user's notification bell.

Authentication:
  Node.js and Flask share JWT_SECRET_ACCESS_TOKEN, so we sign a short-lived
  access token for `sender` (Flask-JWT-Extended compatible claims) and send it
  as the `access_token` cookie. Works inside Celery (no JWTManager needed).

Environment variables (optional):
  NODE_NOTIFICATION_API_URL   Full URL of the notifications endpoint
  NODE_API_VERIFY_SSL         "true" to verify TLS certs (default "false" because
                              the server currently uses a self-signed certificate)
  NODE_API_TIMEOUT            Request timeout in seconds (default 10)

Usage (from any workflow task script):
    from services.notifications import send_notification
    result = send_notification(
        subject="Bug Closed: BUG-512",
        body="Bug BUG-512 has passed QA verification.",
        sender=111,
        recipients=[110, 111],
    )
    # result -> {"success": True, "notification_id": "...", "status_code": 201, ...}
"""

import os
import uuid
from datetime import datetime, timedelta, timezone

import jwt
import requests

DEFAULT_API_URL = "https://129.146.123.215/api/v1/notifications"


def _api_url() -> str:
    return os.getenv("NODE_NOTIFICATION_API_URL", DEFAULT_API_URL)


def _verify_ssl() -> bool:
    return os.getenv("NODE_API_VERIFY_SSL", "false").strip().lower() == "true"


def _timeout() -> float:
    try:
        return float(os.getenv("NODE_API_TIMEOUT", "10"))
    except ValueError:
        return 10.0


def _service_token(user_id: int, minutes: int = 5) -> str:
    """Sign a short-lived access token for `user_id` with the shared JWT secret."""
    secret = os.getenv("JWT_SECRET_ACCESS_TOKEN")
    if not secret:
        try:
            from config import jwt_secret_key
            secret = jwt_secret_key
        except Exception:
            secret = None
    if not secret:
        raise RuntimeError("JWT_SECRET_ACCESS_TOKEN is not configured")

    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(user_id),
        "iat": int(now.timestamp()),
        "nbf": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=minutes)).timestamp()),
        "jti": str(uuid.uuid4()),
        "type": "access",
        "fresh": False,
        "isLoggedIn": True,
        "user_id": int(user_id),
    }
    token = jwt.encode(payload, secret, algorithm="HS256")
    return token.decode("utf-8") if isinstance(token, bytes) else token


def _unique_ints(values) -> list:
    out = []
    for v in values or []:
        try:
            iv = int(v)
        except (TypeError, ValueError):
            continue
        if iv not in out:
            out.append(iv)
    return out


def send_notification(
    subject: str,
    body: str,
    sender: int,
    recipients: list,
    notification_type: str = "ACTION ITEM",
    action_item_id: int = None,
    alert_id: int = None,
    involved_users: list = None,
    parent_notification_id: str = None,
    status: str = "SENT",
    notification_id: str = None,
) -> dict:
    """
    Send a notification through the Node.js Notifications API.

    Returns a dict:
      {"success": bool, "notification_id": str, "status_code": int|None,
       "response": dict|str|None, "error": str|None}
    Never raises — callers can decide how to handle failures.
    """
    notification_id = notification_id or str(uuid.uuid4())
    sender_id = int(sender)
    recipient_ids = _unique_ints(recipients)
    involved = _unique_ints(involved_users) or _unique_ints([sender_id] + recipient_ids)

    payload = {
        "notification_id": notification_id,
        "notification_type": notification_type,
        "recipients": recipient_ids,
        "subject": (subject or "")[:100],
        "notification_body": body or "",
        "status": status,
        "parent_notification_id": parent_notification_id or notification_id,
        "involved_users": involved,
        "readers": [sender_id],
        "holders": involved,
        "recycle_bin": [],
        "action_item_id": action_item_id,
        "alert_id": alert_id,
        "sender": sender_id,
    }

    try:
        token = _service_token(sender_id)
        resp = requests.post(
            _api_url(),
            json=payload,
            cookies={"access_token": token},
            timeout=_timeout(),
            verify=_verify_ssl(),
        )
        try:
            resp_body = resp.json()
        except ValueError:
            resp_body = resp.text

        success = 200 <= resp.status_code < 300
        return {
            "success": success,
            "notification_id": notification_id,
            "status_code": resp.status_code,
            "response": resp_body,
            "error": None if success else f"HTTP {resp.status_code}: {resp_body}",
        }
    except Exception as e:
        return {
            "success": False,
            "notification_id": notification_id,
            "status_code": None,
            "response": None,
            "error": str(e),
        }


def create_action_item_with_notification(
    *,
    title: str,
    description: str,
    sender: int,
    recipients: list[int],
    execution_id: int,
    node_id: str,
) -> dict:
    """
    Create a notification first (satisfying def_action_items.notification_id FK),
    then insert DefActionItem + assignments + DefExecutionActionItems, and
    finally link def_notifications.action_item_id back to the new action item.
    """
    from executors.extensions import db
    from executors.models import (
        DefActionItem,
        DefActionItemAssignment,
        DefExecutionActionItems,
        DefNotifications,
    )

    now = datetime.utcnow()
    notif_id = str(uuid.uuid4())

    notif_res = send_notification(
        subject=title[:150],
        body=description,
        sender=int(sender),
        recipients=[int(r) for r in recipients],
        notification_type="ACTION ITEM",
        notification_id=notif_id,
    )
    notif_ok = bool(notif_res.get("success"))

    action_item = DefActionItem(
        action_item_name=title[:150],
        description=description,
        notification_id=notif_id if notif_ok else None,
        created_by=int(sender),
        creation_date=now,
        last_updated_by=int(sender),
        last_update_date=now,
    )
    db.session.add(action_item)
    db.session.flush()

    for uid in recipients:
        db.session.add(DefActionItemAssignment(
            action_item_id=action_item.action_item_id,
            user_id=int(uid),
            status="NEW",
            created_by=int(sender),
            last_updated_by=int(sender),
        ))

    db.session.add(DefExecutionActionItems(
        execution_id=int(execution_id),
        action_item_id=action_item.action_item_id,
        node_id=str(node_id),
        created_by=int(sender),
        last_updated_by=int(sender),
    ))

    if notif_ok:
        db.session.execute(
            db.text("UPDATE apps.def_notifications SET action_item_id = :aid WHERE notification_id = :nid"),
            {"aid": action_item.action_item_id, "nid": notif_id},
        )

    db.session.commit()

    return {
        "action_item_id": action_item.action_item_id,
        "notification_id": notif_id if notif_ok else None,
        "notification_sent": notif_ok,
        "notification_error": notif_res.get("error"),
    }
