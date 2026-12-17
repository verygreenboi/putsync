# putsync test stack

Sonarr, Radarr, putsync and a mock put.io in one compose project, plus an
end-to-end test.

```sh
# from the repository root
cargo build --release --target x86_64-unknown-linux-musl
cd test-stack
mkdir -p data/downloads && sudo chown -R 1000:1000 data
docker compose up -d --build
python3 e2e.py          # about 2 minutes
```

The mock put.io (`mock-putio/server.py`) "downloads" each added torrent in
`CLOUD_SECS`, then serves one `FILE_MB` video file (plus a `sample` folder)
with Range support at `PER_CONN_MBPS` per connection, like a slow home line.
A release with `CORRUPT` in its name gets one flipped byte on its first
download, to exercise the CRC32 check.

`e2e.py` registers putsync as a Transmission client in Sonarr and Radarr,
adds one release for each, and checks that:

- the item stays "downloading" until its file is on disk, the bar never goes
  backwards, and the put.io leg fills only its share of the bar;
- a 300 MiB file is pulled as five parallel 64 MiB ranges and matches put.io's
  CRC32, and a corrupted copy is downloaded again;
- Sonarr and Radarr see the item downloading, then completed;
- `/api/v1/status` needs the login, lists both releases on put.io and then syncing, is never
  behind the *arr's percentage, records the CRC mismatch and the other events, and writes
  `history.jsonl`;
- `torrent-remove` deletes the put.io transfer and the local copy.

It writes a progress timeline to `results/timeline.csv`.

To try real put.io instead, remove the `mock-putio` service and the two
`PUTIO_*_URL` variables from `docker-compose.yaml`, and put your token in
`config/putsync/config.toml`.
