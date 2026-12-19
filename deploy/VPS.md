# DinoSocial test server

This guide covers the single-server IP test deployment. Use disposable accounts only. HTTP traffic can be read or changed in transit. Public admin access is disabled. Keep SSH private keys, passwords, environment files and backup archives out of the repository.

Connect with the deployment account and its SSH key. Root SSH and password authentication are disabled. Keep the provider console recovery details in a separate secure location.

## Operate the server

Run the following over SSH as dino. The application is in `~/apps/dino-backend` with Python 3.12 in `.venv`. The private configuration files are `~/.config/dino/app.env` and `minio.env`. Keep the JWT secret and password pepper stable. The Nginx site is `/etc/nginx/sites-available/dino`.

```bash
sudo systemctl status dino-backend dino-worker minio redis-server postgresql nginx --no-pager
sudo journalctl -u dino-backend -u dino-worker -u minio --since "15 minutes ago" --no-pager
sudo tail -50 /var/log/nginx/error.log
df -h /
free -h
sudo systemctl restart dino-worker
sleep 8
sudo systemctl restart dino-backend
curl -fsS "http://${SERVER_IP:?Set SERVER_IP}/privacy" -o /dev/null
```

The API checks the Redis worker heartbeat on startup. If startup fails, check the worker and database logs first. Gunicorn runs one Eventlet worker with background schedulers. Keep the current Gunicorn pin until the Eventlet dependency is replaced and retested.

## Backups and recovery

At 03:15 UTC daily, the timer saves a PostgreSQL dump, media objects, and secret configuration under `~/backups`. Local retention is seven days. The snapshots are sequential, so simultaneous uploads or deletions can cause differences. Redis jobs and sessions are excluded. Monitor free space and arrange encrypted off-server copies before relying on these backups. A lost VPS also loses local backups.

```bash
sudo systemctl start dino-backup
sudo journalctl -u dino-backup -n 15 --no-pager
systemctl list-timers dino-backup.timer
ls -lt ~/backups
```

Restore into a separate database and a new media bucket on this host. Select the timestamp you want from the listing and replace TIMESTAMP. Use unused names on every attempt.

```bash
set -e
snapshot="$HOME/backups/TIMESTAMP"
test -s "$snapshot/database.dump"
sudo -u postgres createdb -O dino dino_recovered
pg_restore --exit-on-error --no-owner --role=dino -d dino_recovered "$snapshot/database.dump"
psql -d dino_recovered -c 'SELECT count(*) FROM users'
source ~/.local/bin/dino-storage-admin
~/apps/dino-backend/.venv/bin/python ~/.local/bin/dino-media.py restore "$snapshot/media" media-recovered
~/.local/bin/dino-grant-media media-recovered
```

To switch over, stop dino-backend and dino-worker, preserve the current environment file, change the database name in DATABASE_URL and MINIO_BUCKET in app.env, and preserve the matching password pepper from the snapshot. Restart the worker and API in order. Verify login and media before retiring the old data. To roll back, restore the previous environment file and restart both services.

## Later HTTPS rollout

Point the chosen DNS A record to the server IP, configure the Nginx server name and host check, open TCP 443, issue a trusted certificate and test renewal. Update APP_PUBLIC_BASE_URL and both origin lists to HTTPS. Rebuild the clients with the HTTPS URL and remove the temporary debug IP exception. Test secure cookies, media and WebSockets before redirecting HTTP traffic. Configure push credentials separately if required.

## Test observations

During the two-account smoke test, the worker and socket handler tried to store the same group message. PostgreSQL rejected the duplicate. Automatic retry succeeded and the recipient received the message. Watch for recurring errors with `sudo journalctl -u dino-worker --since today | grep -E 'UniqueViolation|async_task_retry_scheduled'`. A backend follow-up should coordinate message persistence and worker dispatch. The messaging checks exercise event delivery using test payloads, and do not verify on-device encryption or push delivery.
