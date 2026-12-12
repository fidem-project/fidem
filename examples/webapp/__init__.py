"""Wallets: a web application on FastAPI, PostgreSQL and fidem.

A user registers, logs in with the email and the password and transfers money to other users. The web process
serves the HTTP API and writes events to the outbox, the worker dispatches them: it notifies the recipient
of a transfer and records the activity of both users.

Start PostgreSQL, apply the migrations and run both processes:

    docker run --rm -d -p 5432:5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:17-alpine
    uv run python -m examples.webapp.migrate
    uv run uvicorn examples.webapp.web:create_app --factory
    uv run python -m examples.webapp.worker

Another server is set with `DATABASE_URL`. Both processes connect to the dashboard when `DASHBOARD_URL` is set,
with the token from `DASHBOARD_TOKEN`. With `DASHBOARD_ALLOW_EXECUTE=1` the dashboard also runs commands and queries,
and a query of a logged-in user takes the input `access_token` as `{"raw": "<token>"}`. Try the API in the browser
at http://localhost:8000/docs or with curl:

    curl -X POST localhost:8000/users -H 'Content-Type: application/json' \\
        -d '{"email": "alice@example.com", "password": "alice-secret"}'
    curl -X POST localhost:8000/users -H 'Content-Type: application/json' \\
        -d '{"email": "bob@example.com", "password": "bob-secret"}'
    curl -X POST localhost:8000/sessions -H 'Content-Type: application/json' \\
        -d '{"email": "alice@example.com", "password": "alice-secret"}'
    curl -X POST localhost:8000/transfers -H 'Authorization: Bearer <token>' \\
        -H 'Idempotency-Key: 3f2a7c1e-8b4d-4e6f-9a0b-5c1d2e3f4a5b' -H 'Content-Type: application/json' \\
        -d '{"recipient_email": "bob@example.com", "amount": "30"}'
    curl localhost:8000/activity -H 'Authorization: Bearer <token>'
"""
