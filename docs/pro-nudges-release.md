# Trial reminders, popup Pro card, rating trigger: release steps

**Released early in 1.6.0 (submitted 2026-12-21), by Ben's decision to drop the 1.5.0 baseline measurement.**
`release-hold.json` was deleted in the 1.6.0 release PR. The 1.5.0 funnel read on 18 January covers only
2026-12-19 to the day 1.6.0 went live, so treat it as a short, partial baseline. The text below is kept as history.

## Why the wait

Chrome 1.5.0 (live 2026-12-19) is the baseline for the Pro funnel: trial starts, trial-to-paid and direct
purchases, read from ExtensionPay each Monday from 21 December to 18 January (change log row `b20c8a214f`).
Releasing anything from `main` in that window changes what is being measured.

A crash, install or security fix that cannot wait should be built from the 1.5.0 commit (`8d02a78`), not from
`main`, and uploaded with `--override-hold "reason"`.

## What ships

- **Trial reminders.** A card at the top of the popup on day 10 of the 14-day trial ("ends in 4 days", until
  dismissed), and once when it ends. While one is waiting, the toolbar icon shows a short label ("4d", or "1"
  after the trial ends). Only trials that start after the new version first runs get reminders
  (`proNoticesSince`), so 1.5.0-era trials stay the comparison group. There is no `notifications` or `alarms`
  permission, nothing is added to Scholar pages, and nothing is sent to ExtensionPay: the trial date comes from
  ExtPay's cached user.
- **Pro card in the popup, direct buy first.** Every buyer so far bought directly (ExtensionPay on 2026-12-20:
  13 trials in 90 days, none paid; 3 direct purchases). So for anyone who has not bought, the card shows the
  prices as plain text ("Pro: $20 a year, $40 once, or $3 a month", taken from `PRO_PLANS`) and a "See plans and
  buy" button that opens the extension's own plans page (Yearly preselected, direct Stripe checkout). "Try free
  for 14 days" stays as a secondary link while the trial is unused. Buyers see a short "Pro is on" line.
- **"Yours free forever" list.** Installs from before Pro launched (24 September 2026) see "Your early features
  stay free forever", with the seven tools in a folded list in the popup (and listed on the Options Pro card).
  The buy button is framed as unlocking the newer tools.
  The career citation rank (top-2% data) is free for everyone and is not on any Pro list.
- **1.5.0-era trials see nothing new.** A trial that started before the new version first ran gets no reminder,
  no trial card and no "trial ended" line for 21 days from its start (`inBaselineFollowUp`), the funnel's
  follow-up window.
- **Rating ask after a success.** The popup's rating card has been there since 1.0.1. It now also waits for a
  success in the last 3 days: a paper saved for the first time, or a BibTeX entry copied. It never shares the
  popup with a trial reminder. Options and Library keep the old rule. This can only lower how often the popup
  asks, and people who only use the badges never qualify there. If ratings stay flat after the release, widen
  the trigger (for example, a run of active days).

## Release day (on or after 2027-01-19, after the funnel read on 18 January)

1. Read the funnel first. If the 18 January price review changes prices, ship that as its own release and log it
   separately, so the two changes can be told apart.
2. Release PR: delete `release-hold.json`, bump the version (minor: 1.6.0), and update the what's-new page and the
   store notes. Check the manifest permission diff is empty (`tests/permission-growth.test.mjs`).
3. `bash scripts/package_release.sh`, then `node scripts/publish_stores.mjs` (dry run), then upload.
4. On the day it goes live, log it:

   ```bash
   python3 ~/.purplelink/insights/changelog/log_change.py add --date YYYY-MM-DD --area extension --what 'Scholar Utility Belt: trial day-10 and expiry notices, popup Pro card with direct-buy button, permanent-access list for early users' --affected 'everyone who opens the popup (Pro card, direct-buy button); trial reminders only for trials starting on or after the release' --comparison 'trials started 2026-12-21 to the release (no notices); prices, listing, permissions, free tier unchanged' --metric 'direct purchases per weekly user and trial-to-paid (ExtensionPay); guardrails uninstalls/day, new 1-2 star ratings'
   ```

5. Read two numbers, not one: trial-to-paid, and payers per weekly user. The popup card will bring in more,
   lower-intent trials, so trial-to-paid can fall even when the reminders work.
6. Guardrails for the following weeks: stop if uninstalls go above 5 a day for a week, or any new 1-2 star review
   mentions the reminders.

## Store screenshots (Ben uploads; not part of the release)

Candidates are in `store-assets/pro-candidates/`: two store-ready 1280x800 images in the same template as the current four, and two popup captures (trial reminder, early-install card) for reference only. The listing
takes up to 5 screenshots; 4 are in use. The recommendation is to add the plans-page image as screenshot 5.
Uploading changes the listing, which the logged comparison says stays unchanged. So upload after the release,
and log the upload as its own `log_change.py` row (area `listing`). If the 18 January price review changes a
price, rebuild the images first: `store-assets/source/specs-pro.json` holds the captions, and the prices come
from the captured plans page.
