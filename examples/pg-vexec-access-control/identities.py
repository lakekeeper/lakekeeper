"""Keep a private Keycloak token for each of the two PostgreSQL logins."""

import logging
import os
import sys
import tempfile
import time
from contextlib import suppress
from pathlib import Path
from threading import Thread

LOGINS = ("peter", "anna")
TOKENS = Path("/tokens")


def connect(login, application_name="provider"):
    import psycopg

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
    import requests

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


def write_atomic(path, content):
    # NamedTemporaryFile creates a private file. Rename publishes it atomically.
    staging = tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False)
    try:
        with staging:
            staging.write(content)
        os.replace(staging.name, path)
    except BaseException:
        with suppress(OSError):
            os.unlink(staging.name)
        raise


def publish(login):
    with connect(login) as pg:
        (oid,) = pg.execute("SELECT session_user::regrole::oid").fetchone()
    requested_at = int(time.time())
    credentials = sign_in(login)
    lifetime = credentials["expires_in"]
    expires_at = requested_at + lifetime
    write_atomic(TOKENS / str(oid), credentials["access_token"])
    write_atomic(TOKENS / f"{login}.ready", f"{oid} {expires_at}")
    logging.info("Installed token for %s (role OID %s)", login, oid)
    return lifetime


def ready():
    try:
        for login in LOGINS:
            oid, expires_at = (TOKENS / f"{login}.ready").read_text().split()
            if time.time() >= int(expires_at) or not (TOKENS / oid).is_file():
                return False
    except (OSError, ValueError):
        return False
    return True


def renew(login):
    while True:
        try:
            lifetime = publish(login)
        except Exception:
            logging.exception("Token renewal failed for %s. Retrying in 5 seconds.", login)
            time.sleep(5)
        else:
            time.sleep(lifetime / 2)


if __name__ == "__main__":
    if sys.argv[1:] == ["--healthcheck"]:
        sys.exit(0 if ready() else 1)

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    workers = [Thread(target=renew, args=(login,)) for login in LOGINS]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
