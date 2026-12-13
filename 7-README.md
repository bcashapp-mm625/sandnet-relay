# سند نت — relay

Small Go relay that lets the SAND Net phones find each other behind carrier NAT.
Both sides only make outbound WebSocket connections on 443, so no inbound port is needed.

- `GET /ws` — the tunnel endpoint (JSON control frames, binary data frames).
- `GET /healthz` — status.
- `GET /app/version.json` and `/app/SANDNet.apk` — what the in-app updater reads.

Environment:
- `SANDNET_PIN` — the family code. Every phone must send the same value.
- `PORT` — defaults to 8080.
- `SANDNET_APP_DIR` — where version.json and the APK live (default `.`).

Deploy on Render free (no card): New → Blueprint → pick this repo. `render.yaml` does the rest.
Free instances sleep after 15 minutes with no WebSocket traffic; the first connect afterwards takes about a minute.
