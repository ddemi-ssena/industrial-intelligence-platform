# Five-minute demo

A script for showing the platform to someone, live or in a recording. The readings are historical: they were recorded in 2020 and are replayed now. Say so at the start.

## Before you start

1. Follow the [quick start](../README.md#quick-start) to the end, training and analytics included.
2. Start the platform, and check that every service is `healthy`:

   ```bash
   docker compose --profile app up -d
   docker compose --profile app ps
   ```

3. Choose where the replay starts. A reading that is already stored is skipped, so the dashboard moves only with new ones. The script uses 14:00 on 5 June 2020, inside the third documented air leak. If you have replayed that part before, take a later start; the leak lasts until 7 June, 14:30.

The demo adds up to 360 readings to the database.

## The script

| Time | Do | Show | Say |
|---|---|---|---|
| 0:00 | Start the replay (below), then open the [README](../README.md#how-it-works) | The diagram | "These are real sensor readings from a train's air compressor, recorded in 2020. I replay them as if they were arriving now." |
| 0:45 | Open http://127.0.0.1:8090 | **Overview**: total readings rise, and the machine is online | "Each reading goes through Kafka, is checked and stored, and reaches this page without a refresh." |
| 1:30 | Click **Machine** | **Machine Monitoring**: the current sensor values and compressor state | "The compressor is running without a break. In normal operation it switches on and off. This is the third documented air leak." |
| 2:15 | Click **Anomalies**, then **Show sensors** on the newest row, and scroll down to **Sensor context** | **Anomaly Detection**: new rows appear at the top; the sensor values of the chosen one are below the list | "The model never saw examples of failures. It learned what is normal and flags what is not. An anomaly is a hint, not a prediction." |
| 3:00 | Click **Analytics** | **Analytics and Reports**: failure days compared with all other days | "These tables are built by a daily pipeline and tested before they are published. They are history, not live." |
| 3:45 | When the first replay has finished, run it again with `--speed max` | The totals do not change | "The same readings arrive a second time. Nothing is counted twice." |
| 4:30 | Open the [limitations](limitations.md) | The section on the models | "One machine and four failures. That is enough to show the engineering, not enough to promise predictions." |

The replay, for 0:00. It needs about 25 seconds to start, and then sends one hour of readings in three minutes:

```bash
docker compose run --rm producer --interval 0.5 --start "2020-06-05 14:00:00" --limit 360
```

The first five minutes of readings after a jump in time are never scored, so the first anomalies can take about 20 seconds to appear. For 3:45, use `--speed max` instead of `--interval 0.5`: after the same 25 seconds, it finishes at once. In a test run, the first replay added 360 readings and 96 anomalies, and the second added nothing.

## If something looks wrong

| You see | Reason |
|---|---|
| The totals do not move | These readings are already stored. Take a later `--start`. |
| No anomalies | The scorer is still starting, or no model is trained: `docker compose logs --tail 20 scorer` |
| "analytics not built" | The pipeline has not run yet ([quick start](../README.md#quick-start), step 5) |
| The machine is offline | No new reading arrived in the last 60 seconds. This is normal after the replay ends. |

## Recording it

Show only the browser and one terminal, at 1280 pixels wide or more. Never show `.env`. Start the replay about a minute before recording if you want anomalies on screen from the first second.
