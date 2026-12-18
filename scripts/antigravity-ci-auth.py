#!/usr/bin/python3
"""Provision or restore only the pinned Antigravity CLI's keyring credential."""

import argparse
import base64
import binascii
import json
import os
import subprocess

import dbus


SERVICE = "org.freedesktop.secrets"
ATTRIBUTES = {"service": "gemini", "username": "antigravity"}
SECRET_NAME = "ANTIGRAVITY_KEYRING_B64"


def validate(value):
    try:
        profile = json.loads(value)
        refresh = profile["token"]["refresh_token"]
        if not isinstance(refresh, str) or not refresh:
            raise ValueError
    except (ValueError, KeyError, TypeError):
        raise ValueError("Antigravity credential must contain a refresh token") from None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    save = commands.add_parser("save", help="Save the current login as an Actions secret")
    save.add_argument("--repo", required=True, help="GitHub OWNER/REPO")
    commands.add_parser("restore", help="Restore the Actions secret into a temporary keyring")
    args = parser.parse_args()

    bus = dbus.SessionBus()
    service = dbus.Interface(bus.get_object(SERVICE, "/org/freedesktop/secrets"),
                             "org.freedesktop.Secret.Service")
    _, session = service.OpenSession("plain", dbus.String("", variant_level=1))
    try:
        if args.command == "save":
            unlocked, locked = service.SearchItems(ATTRIBUTES)
            if len(unlocked) != 1 or locked:
                raise ValueError("Expected one unlocked Antigravity credential; run agy login first")
            item = dbus.Interface(bus.get_object(SERVICE, unlocked[0]),
                                  "org.freedesktop.Secret.Item")
            value = bytes(item.GetSecret(session)[2])
            validate(value)
            # gh encrypts the value for GitHub. Keep it off disk, argv and stdout.
            result = subprocess.run(
                ["gh", "secret", "set", SECRET_NAME, "--repo", args.repo],
                input=base64.b64encode(value), capture_output=True, check=False)
            if result.returncode:
                raise ValueError("Could not save the Actions secret; check gh authentication and repository access")
            print(f"Saved {SECRET_NAME} for {args.repo}.")
        else:
            encoded = os.environ.pop(SECRET_NAME, "")
            if not encoded:
                raise ValueError(f"{SECRET_NAME} is required; provision it with this script's save command")
            try:
                value = base64.b64decode(encoded, validate=True)
            except (ValueError, binascii.Error):
                raise ValueError(f"{SECRET_NAME} must contain valid base64") from None
            validate(value)
            collection_path = service.ReadAlias("default")
            if collection_path == "/":
                raise ValueError("Start and unlock a temporary default keyring before restoring credentials")
            collection = dbus.Interface(bus.get_object(SERVICE, collection_path),
                                        "org.freedesktop.Secret.Collection")
            properties = {
                "org.freedesktop.Secret.Item.Label": "Password for 'antigravity' on 'gemini'",
                "org.freedesktop.Secret.Item.Attributes": dbus.Dictionary(ATTRIBUTES, signature="ss"),
            }
            secret = dbus.Struct((session, dbus.ByteArray(b""), dbus.ByteArray(value), "text/plain"),
                                 signature="oayays")
            _, prompt = collection.CreateItem(properties, secret, True)
            if prompt != "/":
                raise ValueError("The temporary keyring must be unlocked")
            print("Restored the Antigravity credential into the temporary keyring.")
    finally:
        dbus.Interface(bus.get_object(SERVICE, session), "org.freedesktop.Secret.Session").Close()


if __name__ == "__main__":
    try:
        main()
    except (ValueError, dbus.DBusException) as error:
        # Never print native credential payloads or subprocess output.
        if isinstance(error, ValueError):
            raise SystemExit(str(error)) from None
        raise SystemExit("Antigravity keyring operation failed; check the D-Bus session and unlocked keyring") from None
