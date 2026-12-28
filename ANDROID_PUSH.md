# Android push operations

Push is off by default. Existing socket delivery and backend history continue to work without Google. FCM cannot guarantee background delivery during outages or after force-stop. A server acceptance is not evidence that a phone displayed a message.

## Prepare a pilot

1. Register Android package `com.sec.message` in the intended Firebase project. Enable the Cloud Messaging API. Use a separate test project and database for the first pilot.
2. Copy these Android client values from the matching google-services.json into untracked `android/Dino_app/local.properties` or Gradle project properties. Keep all four absent for an unconfigured build.

| Property | Source |
|---|---|
| google_app_id | client.client_info.mobilesdk_app_id |
| google_api_key | client.api_key entry's current_key |
| project_id | project_info.project_id |
| gcm_defaultSenderId | project_info.project_number |

3. Build from the Android project with `bash gradlew :androidApp:testDebugUnitTest :androidApp:assembleDebug`. Install on pilot phones with Play services. Allow notifications. Never bundle server credentials in the client.
4. From backend/Dino_backend, use Python 3.12 and install `python -m pip install -r requirements.txt`. Apply `psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/android_push.sql` against the existing PostgreSQL database before rolling out code. This creates three additional tables. SQLite test databases use db.create_all().
5. Set `FCM_ENABLED=1` on gateways and workers. Restart them together. Keep the existing message, activity and push workers running. Start `python run_fcm_worker.py` as a supervised service with the same DATABASE_URL and SOCKETIO_MESSAGE_QUEUE. Only this process needs Google application default credentials with Firebase messaging send permission. For a service account file, mount it read-only outside the repository and set GOOGLE_APPLICATION_CREDENTIALS to its absolute path. Check that the selected project matches the Android app.
6. Sign in, then use Admin Panel → Android announcements → Test with one user. Test sends create real inbox items. Send to selected usernames before trying Everyone. Everyone is public content eligible for automatic display even if login state changes. Use selected usernames for sensitive audience targeting. Announcement titles and bodies pass through Firebase. Chat bodies are only included as encrypted content. Sender and conversation metadata travel through Firebase.

## Verify and monitor

- Try private and group messages with two signed-in phones. Verify a second alert updates the first, active chats stay quiet, group and private taps open the right page, and unavailable keys or oversized ciphertext produce a fallback. Check account changes and logout offline and online.
- Repeat on the lock screen, after swiping away, in Doze, with permission denied, and after network recovery. Explicit force-stop requires reopening. Check both foreground and cold-start announcement taps and inbox history. Delayed alerts can race with reads on another device.
- Compare registration, latency and missed alerts without a VPN on Hamrah Aval, Irancell, Rightel and fixed broadband. Test Samsung and Xiaomi battery settings. Confirm console access and worker connectivity separately. Do not expand rollout until the pilot meets the team's delivery expectations.
- Admin history shows per-device outcomes. Received, posted and opened are best-effort app reports. Posted tracks the Android notify call, not actual visibility. Automatically displayed background announcements may report only an open. Absent reports are inconclusive. Never log registration tokens, message bodies, ciphertext, or credentials.

Run these queries in PostgreSQL for aggregate monitoring.

```sql
SELECT count(*) AS registrations FROM android_device;
SELECT status, count(*), max(attempts), avg(accepted-queued) AS acceptance_delay,
       avg(received-queued) AS receipt_delay, count(posted), count(opened)
FROM android_delivery WHERE queued > (now() AT TIME ZONE 'UTC') - interval '24 hours'
GROUP BY status;
SELECT min(due) AS oldest_ready FROM android_delivery WHERE due <= now() AT TIME ZONE 'UTC';
```

Investigate sustained queue growth, invalid credentials or elevated expiry rates. Scale dedicated workers using PostgreSQL row locking. Delivery is at least once. Retain completed rows through the replay window to preserve deduplication. Chat delivery expires after five minutes, activities after 24 hours. Retryable failures use backoff with up to 12 attempts. Plan retention for delivery history according to local policy.

## Rollback

Stop the dedicated worker, set FCM_ENABLED=0 on all processes and restart. Leave the tables intact. Already accepted pushes may still arrive. Incomplete broadcasts resume on re-enable, so review outstanding campaigns before restarting the worker. Existing database messages and activity records remain available. No APNs or browser credentials change.
