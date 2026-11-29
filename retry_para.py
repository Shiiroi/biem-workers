#!/usr/bin/env python3
"""Auto-retry launching Oracle Cloud VM.Standard.A1.Flex (para) in ap-tokyo-1."""

import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

import oci

INTERVAL_SEC = int(os.environ.get("RETRY_SECONDS", "90"))
DISCORD_WEBHOOK = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()

EXTRA_SSH_KEY = (
    "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABAQCqs4xh5i3I1HidHmUJxUQMmH8EB8E3PjLeumjqIDRCYUiFakz2M7JGiyKqV7IL1NvoiCg7JJCghPotIVU5YiXh0JfAgodjMMYDA0rEbeQzORtS/LTIkI1etenFN/Yq9cBCsoUCAzh34OR1f4fVnnVG1lBwwoY4EJuBjEKpTAdVyv6Z81a2l498gFiZ1R2xzvCGgDOLE78+KdO7TBDYSlh1KNQGwGfXodrlqZupPVfVz7zlASzDfunj7GTf2zXcOGNvjLDCkiKNY6LYLKJf/RBn7gtMfci5BU5Z1QDLzKQdyGYviPUa2oqqvDWldtBY5j1QbHFgtheNcy73VeDKulIv ssh-key-2026-11-13"
)


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{ts}] {msg}", flush=True)


def notify_discord(msg: str) -> None:
    if not DISCORD_WEBHOOK:
        return
    try:
        req = urllib.request.Request(
            DISCORD_WEBHOOK,
            data=json.dumps({"content": msg}).encode("utf-8"),
            headers={"Content-Type": "application/json", "User-Agent": "oci-retry/1.0"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10):
            pass
    except Exception as exc:
        log(f"Discord webhook failed: {exc}")


def load_ssh_keys() -> str:
    keys = []
    auth_path = os.path.expanduser("~/.ssh/authorized_keys")
    if os.path.exists(auth_path):
        with open(auth_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    keys.append(line)
    if EXTRA_SSH_KEY not in keys:
        keys.append(EXTRA_SSH_KEY)
    if not keys:
        raise RuntimeError("No SSH public keys found.")
    return "\n".join(keys)


def find_target_resources(config: dict) -> tuple[str, str, str, str]:
    compartment_id = config["tenancy"]
    identity = oci.identity.IdentityClient(config)
    vcn = oci.core.VirtualNetworkClient(config)
    compute = oci.core.ComputeClient(config)

    ads = identity.list_availability_domains(compartment_id).data
    if not ads:
        raise RuntimeError("No Availability Domains found.")
    ad_name = ads[0].name

    subnets = vcn.list_subnets(compartment_id=compartment_id).data
    subnet = next((s for s in subnets if s.display_name == "MyTailscaleSubnet"), None)
    if not subnet:
        names = [s.display_name for s in subnets]
        raise RuntimeError(f"Subnet MyTailscaleSubnet not found. Available: {names}")

    images = oci.pagination.list_call_get_all_results(
        compute.list_images,
        compartment_id=compartment_id,
        shape="VM.Standard.A1.Flex",
        sort_by="TIMECREATED",
        sort_order="DESC",
    ).data
    image = next(
        (
            img
            for img in images
            if "Canonical-Ubuntu-24.04-Minimal-aarch64" in (img.display_name or "")
        ),
        None,
    )
    if not image:
        image = next(
            (
                img
                for img in images
                if "Canonical-Ubuntu-24.04-aarch64" in (img.display_name or "")
            ),
            None,
        )
    if not image:
        raise RuntimeError("Could not find Canonical Ubuntu 24.04 aarch64 image for A1.Flex.")

    return compartment_id, ad_name, subnet.id, image.id


def main() -> int:
    config = oci.config.from_file()
    oci.config.validate_config(config)

    ssh_keys = load_ssh_keys()
    compartment_id, ad_name, subnet_id, image_id = find_target_resources(config)
    compute = oci.core.ComputeClient(config)

    log(f"Target ready: AD={ad_name}, subnet={subnet_id}, image={image_id}")
    log(f"Retrying launch of para (VM.Standard.A1.Flex 1 OCPU / 6 GB) every {INTERVAL_SEC}s...")

    attempt = 0
    while True:
        attempt += 1
        try:
            details = oci.core.models.LaunchInstanceDetails(
                compartment_id=compartment_id,
                availability_domain=ad_name,
                display_name="para",
                shape="VM.Standard.A1.Flex",
                shape_config=oci.core.models.LaunchInstanceShapeConfigDetails(
                    ocpus=1.0,
                    memory_in_gbs=6.0,
                ),
                source_details=oci.core.models.InstanceSourceViaImageDetails(
                    source_type="image",
                    image_id=image_id,
                ),
                create_vnic_details=oci.core.models.CreateVnicDetails(
                    subnet_id=subnet_id,
                    assign_public_ip=True,
                ),
                metadata={"ssh_authorized_keys": ssh_keys},
            )
            resp = compute.launch_instance(details)
            inst = resp.data
            msg = f"SUCCESS! Launched para ({inst.id}) in state {inst.lifecycle_state} after {attempt} attempts."
            log(msg)
            notify_discord(msg)
            return 0
        except oci.exceptions.RequestException as exc:
            log(f"Attempt #{attempt}: Network error ({exc}). Sleeping {INTERVAL_SEC}s...")
            time.sleep(INTERVAL_SEC)
        except oci.exceptions.ServiceError as exc:
            err_msg = (exc.message or "").lower()
            if exc.status == 429 or exc.code == "TooManyRequests":
                log(f"Attempt #{attempt}: Rate limited (429). Sleeping 180s...")
                time.sleep(180)
            elif exc.status == 500 or "capacity" in err_msg or "internalerror" in (exc.code or "").lower():
                log(f"Attempt #{attempt}: Out of capacity ({exc.status} {exc.code}). Sleeping {INTERVAL_SEC}s...")
                time.sleep(INTERVAL_SEC)
            else:
                log(f"Fatal OCI error ({exc.status} {exc.code}): {exc.message}")
                notify_discord(f"OCI retry script stopped with fatal error: {exc.status} {exc.code} - {exc.message}")
                return 1


if __name__ == "__main__":
    sys.exit(main())
