"""Keep a private Keycloak token for each of the two PostgreSQL logins."""

import logging
import os
import tempfile
import time
from pathlib import Path

import psycopg
import requests


def connect(login, application_name="provider"):
    return psycopg.connect(
        host="pg-vexec",
        dbname="analytics",
        user=login,
        password=f"{login}-demo",
        application_name=application_name,
        connect_timeout=5,
        autocommit=True,
    )


def sign_in(login):
    response = requests.post(
        "http://keycloak:8080/realms/iceberg/protocol/openid-connect/token",
        data={
            "grant_type": "password",
            "client_id": "pg-vexec",
            "username": login,
            "password": "iceberg",
            "scope": "openid",
        },
        timeout=15,
    )
    response.raise_for_status()
    return response.json()


def publish(login):
    with connect(login) as pg:
        (oid,) = pg.execute("SELECT session_user::regrole::oid").fetchone()
    credentials = sign_in(login)
    # NamedTemporaryFile creates a private file. Rename publishes it atomically.
    with tempfile.NamedTemporaryFile(dir="/tokens", mode="w", delete=False) as token:
        token.write(credentials["access_token"])
    os.replace(token.name, f"/tokens/{oid}")
    print(f"Installed token for {login} (role OID {oid})")
    return credentials["expires_in"]


if __name__ == "__main__":
    while True:
        try:
            lifetime = min(publish("peter"), publish("anna"))
            Path("/tmp/ready").touch()
            time.sleep(lifetime / 2)
        except Exception:
            logging.exception("Token renewal failed. Retrying in 5 seconds.")
            time.sleep(5)
