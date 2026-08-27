"""Shared pytest fixtures.

Postgres — pipeline state DB (testcontainers postgres:16 + migrations applied
via /docker-entrypoint-initdb.d, mirroring docker-compose).
MinIO — S3-compatible object storage for Bronze (testcontainers minio/minio).

Both are session-scoped: one container per test session. Requires a Docker
compatible socket; locally this is the podman rootless socket (see
~/.testcontainers.properties).
"""
import os
from pathlib import Path

import pytest

# docker SDK (docker.from_env) honors DOCKER_HOST. On machines without a real
# docker daemon (e.g. this dev box), fall back to the podman rootless socket.
if not os.environ.get("DOCKER_HOST"):
    podman_sock = Path(f"/run/user/{os.getuid()}/podman/podman.sock")
    if podman_sock.exists() and not Path("/var/run/docker.sock").exists():
        os.environ["DOCKER_HOST"] = f"unix://{podman_sock}"

# Ryuk (testcontainers reaper) cannot run under rootless podman — disable it.
# Fixtures stop their own containers on teardown; ryuk only covers crashes.
os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")

# Rootless podman: container bridge IPs are unreachable from the host — use
# mapped ports on localhost instead of bridge_ip mode.
os.environ.setdefault("TESTCONTAINERS_CONNECTION_MODE", "docker_host")

MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "spark_deployment" / "migrations"


@pytest.fixture(scope="session")
def postgres():
    from testcontainers.community.postgres import PostgresContainer

    with PostgresContainer(
        "postgres:16", username="gdetl", password="gdetl", dbname="gdetl"
    ).with_volume_mapping(str(MIGRATIONS_DIR), "/docker-entrypoint-initdb.d") as pg:
        # get_connection_url() returns SQLAlchemy-style postgresql+psycopg2://;
        # psycopg3 accepts the plain postgresql:// form.
        yield pg.get_connection_url().replace("+psycopg2", "")


@pytest.fixture(scope="session")
def minio():
    from testcontainers.community.minio import MinioContainer

    with MinioContainer(
        "minio/minio", access_key="gdetl", secret_key="gdetlsecret"
    ) as minio_container:
        # No get_connection_url() on MinioContainer — build from mapped port.
        endpoint = (
            f"http://{minio_container.get_container_host_ip()}:"
            f"{minio_container.get_exposed_port(9000)}"
        )
        yield endpoint
