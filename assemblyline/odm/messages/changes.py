"""
Messages about configuration changes internal to assemblyline.

Uses standard library
"""
from __future__ import annotations
import enum
import json
from dataclasses import asdict, dataclass
from typing import Optional


class Operation(enum.IntEnum):
    Added = 1
    Removed = 2
    Modified = 3
    Incompatible = 4


@dataclass
class ServiceChange:
    name: str
    operation: Operation
    reason: Optional[str] = None




@dataclass
class SignatureChange:
    signature_id: str
    signature_type: str
    source: str
    operation: Operation


