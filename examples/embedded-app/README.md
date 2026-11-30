# Embedded app example

A ten-line integration: an Express app that runs durable workflows using only the Postgres
it already has. No workflow server, no Redis, no extra container.

```bash
docker compose up -d                       # from the repo root (or point DATABASE_URL at your Postgres)
npx tsx examples/embedded-app/app.ts
curl -X POST localhost:4000/signup -H "content-type: application/json" \
     -H "Idempotency-Key: signup-ana" -d '{"email":"ana@example.com"}'
curl localhost:4000/signup/<runId>
```

Try killing the process (Ctrl+C or kill -9) during the 2 second sleep and starting it again: the
workflow resumes, and the welcome email is not sent a second time by replay.

What happens on startup:

1. `createEngine` connects and runs migrations under a Postgres advisory lock, so starting
   several instances of the app at once is safe (one migrates, the others wait, then see nothing to do).
2. `engine.startWorker()` starts polling the `tasks` table inside this process.
3. Every instance of the app is also a worker; they coordinate only through Postgres row locks.
