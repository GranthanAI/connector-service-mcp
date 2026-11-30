"""`make proto-check`: diff proto/granthan/billing/v1/billing.proto against billing-service's copy."""

import sys
from pathlib import Path

REL = Path("granthan/billing/v1/billing.proto")
ROOT = Path(__file__).resolve().parents[1]
mine = ROOT / "proto" / REL
theirs = ROOT.parent / "billing-service" / "proto" / REL

if not theirs.exists():
    print("proto-check: ../billing-service/proto not found, skipped")
elif not mine.exists():
    print("proto-check: proto/ not copied yet (Phase 3 copies it), skipped")
elif mine.read_bytes() != theirs.read_bytes():
    print("proto-check: billing.proto differs from billing-service's copy")
    sys.exit(1)
else:
    print("proto-check: billing.proto matches billing-service")
