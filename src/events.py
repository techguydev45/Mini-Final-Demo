"""Signup event models for the User Signup Event Pipeline."""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class SignupEvent:
    """Represents a user signup event published to Kafka filter pipeline."""

    user_id: str
    username: str
    email: str
    full_name: str
    signup_source: str
    event_type: str = "USER_SIGNUP"
    timestamp: str = field(default_factory=utc_now_iso)

    @classmethod
    def create(
        cls,
        username: str,
        email: str,
        full_name: str,
        signup_source: str = "web",
    ) -> SignupEvent:
        return cls(
            user_id=str(uuid.uuid4()),
            username=username,
            email=email,
            full_name=full_name,
            signup_source=signup_source,
        )

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, payload: str) -> SignupEvent:
        data = json.loads(payload)
        return cls(**data)

    def summary(self) -> str:
        return (
            f"{self.full_name} (@{self.username}) "
            f"<{self.email}> via {self.signup_source}"
        )
