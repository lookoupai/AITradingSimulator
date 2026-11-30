# PC28 trusted draw rollout and recovery

The simulator is the source of prediction signals; the execution platform schedules and sends them. This change is opt-in: PC28_TRUSTED_SIMULATOR_EXECUTION=false keeps existing behavior. Switch it on only after backing up both databases, seeding the trusted draw record, and quarantining the two explicitly identified bad issues.

## What changes

- The simulator persists a single trusted PC28 head. A first seed must match two consecutive issue/result rows from the official feed and one independent feed. Official开奖 timestamps provide the clock; JND is preferred for corroboration and Feiji can confirm issue/result when JND is unavailable.
- Every new draw is checked against the trusted head. The head advances through continuous 210-second issues. A gap is accepted only when elapsed official time permits it and both sources agree on a consecutive issue/result pair. A same-issue result conflict, impossible issue jump, future timestamp, or unverified feed leaves the head unchanged.
- Predictions use the trusted head and only target its immediate next issue while it remains inside the existing send window. Single-model, consensus, and best-pair execution exports query that exact pending issue.
- The execution platform applies the same target to Simulator-source signal selection and rechecks at job pull and immediately before sending. An older or higher-numbered issue cannot be claimed, sent, or retried. This scope is the ai_trading_simulator_export source type for PC28; other sources retain their current path.
- Stale rows remain reviewable in dedicated quarantine tables. Sent, rejected, or unconfirmed execution attempts are never rewritten.

## Two-phase production rollout

Run under the existing www deployment identity from stopped-service snapshots. Keep the sender paused until every check succeeds.

1. Stop the Simulator prediction service and PC28 mutators. Stop the platform API, source sync, auto-trigger, settlement, and executor workers. Verify no process has either SQLite database open for writes. Make separate consistent backups and run PRAGMA quick_check; save file hashes and the live code revisions alongside them.
2. Deploy both isolated changes with the strict feature flag still false. Let the normal schema initialization create pc28_trusted_draw. Use the explicit seed operation only when both feeds expose a matching consecutive pair:
   PC28_TRUSTED_SIMULATOR_EXECUTION=true /www/wwwroot/AITradingSimulator/.venv/bin/python scripts/maintenance/seed_pc28_trusted_draw.py --db /path/to/pc28_predictor.db --apply
   The command stops with an error and leaves the trusted head unset if the providers disagree or neither can corroborate. Verify that the stored head and returned accepted rows identify the current normal PC28 period.
3. Preview the one known Simulator anomaly on the Simulator copy, then apply it to the stopped database only after the preview IDs and anchor match the saved inventory:
   /path/to/python scripts/maintenance/quarantine_pc28_bad_issue.py --db /path/to/pc28_predictor.db --draw-issue 9000099 --target-issue 9000100
   Append --apply only for the reviewed apply. This archives the exact draw and pending predictions in pc28_quarantined_records.
4. Preview the corresponding execution-side quarantine for every imported 9000100 Simulator signal:
   /path/to/python scripts/maintenance/quarantine_pc28_execution_signals.py --db /path/to/pc28touzhu.db --issue 9000100
   Append --apply only after confirming it affects those IDs and reports no sending/unconfirmed job or attempt. It archives raw payloads/signals, marks them permanently quarantined, and expires only unsent jobs. The executor pull and retry paths ignore that state.
5. Start the Simulator with PC28_TRUSTED_SIMULATOR_EXECUTION=true; check the exported current issue against the trusted head and ensure local-model predictions resume. Restart platform workers with the same flag; verify auto-trigger selection, source sync, executor pull, and the final claim check all reject 9000100. Do not start the sender until these checks pass.
6. Allow one current issue to pass through a scheduled test observation without changing user rules. Confirm the execution issue matches the clock, the task and idempotency key are unique, the existing send-window margin is retained, and the delivery receipt is recorded. Then resume normal sender operation.

The dry-run is the default for the two quarantine commands. The seed command requires explicit --apply. If an in-flight or unconfirmed task appears, leave that job untouched and reconcile it against its delivery evidence before quarantining. Never restore the full pre-rollout execution database over new jobs or receipts; roll back code and use the matching backups only under the existing stopped-writer release procedure.

## Verification matrix

tests.test_pc28_trusted_draw replays 3512593 → 9000099 → 3512594, same-issue conflicts, impossible and corroborated gaps, the explicit quarantine preview/apply, and the immediate-next send window. tests.test_signal_export.SignalExportTests.test_trusted_execution_exports_only_the_trusted_target_issue checks both single and consensus selection against a pending 9000100 alongside the current prediction.

The platform tests check that selection fetches only the trusted next issue, that a stale signal cannot become retryable, that an existing task is expired before pull after the clock advances, and that the last claim validation rejects an issue that becomes drawn while the sender connects. The quarantine test verifies that original raw evidence and signal metadata survive and that in-flight delivery state stops apply.

JND's /api/ai-predict 503 remains an upstream availability incident. Local predictors can resume independently. A fixed-pool consensus returns an empty list until its required current-issue predictors arrive.
