#!/bin/bash
set -e

echo "Starting Superset Initialization..."

# Install Trino python driver so Superset can query it
pip install trino sqlalchemy-trino

# Initialize the Database
superset db upgrade

# Create the admin user
superset fab create-admin \
              --username admin \
              --firstname Admin \
              --lastname User \
              --email admin@example.com \
              --password admin || true

# Init roles and permissions
superset init

echo "Superset initialized successfully! Starting webserver..."

# Start the webserver
superset run -p 8088 --with-threads --reload --host=0.0.0.0
