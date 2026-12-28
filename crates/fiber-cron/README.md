# fiber-cron

`fiber-cron` parses UTC cron expressions and drives one schedule on Tokio.
Use a standard five-field expression or add a leading seconds field, such as
`*/5 * * * * *` for every five seconds. Each callback receives the scheduled
Unix timestamp in milliseconds.

The scheduler starts at the next future tick and awaits the callback before
looking for another. It does not replay ticks missed before startup or during
a run. The daemon controls workflow admission and cancels the schedule on
shutdown.
