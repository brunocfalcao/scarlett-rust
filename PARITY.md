# Parity with PHP Scarlett

This file records how `scarlett` (Rust, version 0.2.0) maps to the PHP package `brunocfalcao/scarlett` (v2.4.2), what is different, and how every PHP test maps to a Rust test.

## Summary

- PHP test cases: 439 (384 in the package, 55 in the host application `scarlett.test`).
- 390 are ported: the same scenario runs as one or more Rust tests.
- 49 cannot apply in Rust because they test PHP-only mechanics. Each is listed in the test map with the reason and the Rust test that covers the same behaviour.
- Rust tests: 602 (415 in `tests/suite`, 104 in `tests/collision`, 82 in `tests/host`, 1 lib unit test). Of these, 451 are direct ports of PHP cases and 151 are additional (Friday layers, flood suite, and v0.2.0 hardening/multi-DB regressions).
- `tests/suite` (415 tests) passes on PostgreSQL, MySQL/MariaDB, and SQLite.
- No test is skipped or ignored.

## Source areas

| PHP source | Rust | Status |
| --- | --- | --- |
| `ScarlettServiceProvider.php`, `Configuration.php`, `config/scarlett.php` | `src/lib.rs`, `src/config.rs` | Ported. Configuration is a struct given to the provider. |
| `Facades/Scarlett.php`, `Engine.php` | `src/lib.rs` (`Scarlett`), `src/engine.rs` | Ported. |
| `Definition/*` | `src/definition.rs`, `src/config.rs` (`ExecutionOptions`), `src/step.rs` (`ChildPlan`) | Ported. |
| `Step.php`, `Execution/Context.php`, `Execution/Decision.php`, `Execution/Failure.php` | `src/step.rs` | Ported. A step is a type that implements the `Step` trait. |
| `Execution/Runner.php`, `Invoker.php`, `Progression.php`, `Completion.php`, `RuntimeChildren.php`, `NodeStore.php`, `WorkflowAttemptLock.php` | `src/runner.rs`, `src/engine.rs` | Ported. |
| `Execution/Delivery.php`, `OutboxPublisher.php`, `Jobs/*` | `src/delivery.rs`, `src/jobs.rs` | Ported on plain queue jobs. |
| `Execution/Journal.php`, `History.php` | `src/history.rs` | Ported: journal, archive, purge. |
| `Execution/Signature.php` | `src/signature.rs` | Ported for declared parameters and the stored inputs of an attempt. |
| `Execution/StoredError.php`, `Exceptions/*` | `src/error.rs` | Ported. |
| `Execution/ThrottleReservations.php`, `Policies/Throttle.php`, `Policies/RateLimit.php` | `src/throttle.rs`, `src/step.rs` | Ported. |
| `Execution/ConnectionRelease.php` | none | Not needed: connections are pooled, and the engine holds no connection while a step's own code runs. |
| `Failures/*` | `src/failures.rs` | Ported. |
| `Admission.php` | `src/admission.rs` | Ported. |
| `Recovery.php` | `src/engine.rs`, `src/lib.rs` | Ported. |
| `WorkflowSlots.php`, `SubjectDeletion.php` | `src/slots.rs` | Ported. |
| `Inputs/FromResult.php`, `Inputs/InputBindings.php` | `src/inputs.rs`, `src/definition.rs` | Ported. |
| `Inputs/Service.php`, `Inputs/ModelReference.php`, `Inputs/PayloadCodec.php`, `Contracts/PayloadMapper.php` | none | Not ported. See below. |
| `Policies/RetryPolicy.php`, `ExceptionHandler.php`, `InputExceptionHandler.php` | `src/policies.rs` | Ported. |
| `States/*` | `src/state.rs` | Ported as a closed enum. `StateRegistry` is not ported. |
| `Models/*` | `src/records.rs` | Ported. |
| `Commands/*` | `src/commands.rs` | Ported, same command names. |
| `database/migrations/*` | `database/migrations/*` | Same final schema in one forward-only migration. No foreign key cascades on delete. |

## Not ported, or different

- **Encrypted payloads**: out of scope for this version.
- **Payload codec**: PHP stores typed payloads (mapped objects, enums, model references, dates) through a codec with versions. Here inputs and results are plain JSON values. Nesting is limited to `MAX_JSON_DEPTH` (100).
- **Service and model inputs**: a Rust step reads its inputs by name in `build`. There are no container-resolved or model inputs. Input types are checked when the step is built, not by reflection when the workflow is admitted.
- **Custom step states, transitions and completion guards**: `StepState` is a closed set with exactly the PHP built-in states and the 19 PHP built-in moves.
- **Migrations**: forward-only. The PHP upgrade and rollback tests map to repeated `migrate` runs and to rows written in an older shape.
- **Connection release**: see the source table. The collision tests prove the same promise with a pool of one connection.
- **Collision workers**: PHP starts worker processes. Here the races run as tasks on separate pooled connections with real commits. The queue tests and the host tests start real worker processes.
- **Databases**: PostgreSQL (default Cargo feature `postgres`), MySQL 8.0+ / MariaDB 11.4.6+ (`mysql`), and SQLite 3 (`sqlite`) are supported via additive Cargo features. See `docs/databases.md`.
- **Stored error text**: a step's own error text is stored as the step produced it, as in PHP. Text the engine writes for a database error (including wrapped `sqlx::Error` causes) is reduced to the SQLSTATE/code while full details are logged.
- **`save_arguments`** returns `false` instead of throwing when the attempt is no longer current.
- **Host application** (`scarlett.test`): ported as `tests/host` with the example program `examples/scarlett-host.rs`, supporting both Unix and Windows. Differences: `scarlett:stress` creates an isolated disposable database on the active driver (PostgreSQL, MySQL/MariaDB, or SQLite WAL), the "configuration is cached" refusal became "host program is missing", the peak-memory assertion of the scale test is PHP-only, and a failed stress run exits with code 1.
- **Scarlett UI**: out of scope.

## Added beyond PHP Scarlett

These parts port Friday's background-work layer, so an application needs nothing but Scarlett for its background work.

| Friday (PHP) | Rust | Tests |
| --- | --- | --- |
| `BackgroundWork` | `Work`, `work::*`, `Scarlett::start_work` | `suite::single_work` (18) |
| `BackgroundStep` settings, `FridayRetryPolicy`, `FailTimedOutStep` | `StepPolicy`, `policy::*`, `Step::POLICY` and the `retries`, `retry_delay`, `ignores`, `failure_reason` hooks, `NeverRerunLostWork` | `suite::step_policy` (50) |
| `StepLock` | `StepLock`, `exclusively`, table `scarlett_step_locks` | `suite::step_lock` (19), `collision::step_lock` (4) |
| Dispatch daemon, readiness check | `scarlett:daemon`, `scarlett:alive`, `keeper::*` | `suite::keeper` (23), one Redis test in `collision::queue_redis` |
| Scheduled archive and purge | `ScarlettServiceProvider::schedule_retention` | `suite::keeper` |

Differences from Friday:

- Friday's fixed owner keys became `Work::owners(&[..])` and `work::workflow(nodes, owner_keys)`.
- Friday's private (sealed) error text depends on the encrypted payload store and is not ported. A step overrides `failure_reason` to hide text. The default reason is the error message cut to 2,000 characters, or "Error" when it is empty.
- Passing database errors also include the framework's lost-connection list (for example SQLSTATE `08003`) and broken sockets without a SQLSTATE.
- The provider's default retry policy is `BudgetRetryPolicy`, as in PHP Scarlett. `NeverRerunLostWork` is an opt-in (`.retry_policy(NeverRerunLostWork)`); a step type's "do not rerun" setting has no effect without it.
- `fail_on_timeout` is enforced by the job's own time limit, not by a queue listener.
- The heartbeat is kept in the application cache. The default `memory` store is per process, so a readiness check in another process needs `keeper_cache_store`, for example `redis` (tested against a real Redis in `collision::queue_redis::keeps_the_keeper_heartbeat_in_a_redis_store_that_every_engine_reads`). The age limit is 15 seconds by default and at least 5.

## Framework limits worked around

- A cache lock cannot be taken under a chosen owner with a duration. The step lock therefore uses its own table.
- A statement that raises a lost-connection SQLSTATE makes the framework drop the test connection. Tests for those states build the database error by hand.
- The framework's workflow module is not used anywhere.

## Tests

| Binary | Tests | Ports of PHP cases | Content |
| --- | --- | --- | --- |
| `tests/suite` | 415 | 271 | PHP `tests/Feature` (verified on PostgreSQL, MySQL/MariaDB, and SQLite), plus the added layers, flood suite, and hardening regressions |
| `tests/collision` | 104 | 99 | PHP `tests/Collision`: real commits and parallel connections |
| `tests/host` | 82 | 81 | `scarlett.test`: HTTP boundary, real queue workers, `scarlett:stress` |
| unit (`src`) | 1 | 0 | |

A Pest dataset runs either as one Rust test per row (all listed) or as rows inside the one listed test.

Additional Rust tests: `suite::flood` (every state move, every decision on every phase, budget edges, schema checks), `suite::hardening` (wrapped DB error redaction, panic fail-fast, duplicate step registration, `StepLock` panic release, `Throttled` metadata, recovery batching and N+1 prevention), the five modules of the added layers, and extra cases inside ported modules.

### Break-checks

For each guard below the guard was removed, at least one test failed, and the file was restored from its saved text.

1. lease check
2. rescue gating
3. child-before-parent hook ordering
4. never-rerun policy
5. fail on any exception
6. last attempt of a lenient step
7. permanent database error
8. retry later keeps its seconds
9. passing database error retried first
10. lease margin
11. fail on timeout mapping
12. continue later spends no attempt
13. lock owner take-back
14. lock expiry takeover
15. lock busy refusal
16. lock released only by owner
17. lock freed after the work
18. heartbeat age limit
19. recovery interval
20. hourly archive schedule
21. empty owners left out
22. step title cut
23. descendant walk reaches two levels below a failure hook owner
24. saved result recognised after its save reported a lost connection

## Test map

Rust test names are written as `binary::module::test`.

### brunocfalcao/scarlett/tests/Feature/RateLimitTest.php (19)

| PHP test | Rust test | Note |
| --- | --- | --- |
| shares an allowance across workflows while isolating five different keys | `suite::rate_limit::shares_an_allowance_across_workflows_while_isolating_five_different_keys` |  |
| runs independent sixty and ten second policies without repeatedly deferring admitted work | `suite::rate_limit::runs_independent_sixty_and_ten_second_policies_without_repeatedly_deferring_admitted_work` |  |
| allows twenty admissions in a rolling minute and releases only expired capacity | `suite::rate_limit::allows_twenty_admissions_in_a_rolling_minute_and_releases_only_expired_capacity` |  |
| does not charge the same current attempt twice even after its bucket is pruned | `suite::rate_limit::does_not_charge_the_same_current_attempt_twice_even_after_its_bucket_is_pruned` |  |
| spends retries only for failed calls and rechecks quota before the next call | `suite::rate_limit::spends_retries_only_for_failed_calls_and_rechecks_quota_before_the_next_call` |  |
| rejects cancelled expired and superseded attempts without consuming another allowance | `suite::rate_limit::rejects_cancelled_expired_and_superseded_attempts_without_consuming_another_allowance` |  |
| rounds the remaining wait up and preserves the other account allowance | `suite::rate_limit::rounds_the_remaining_wait_up_and_preserves_the_other_account_allowance` |  |
| rejects malformed named policies instead of silently running unthrottled | `suite::rate_limit::rejects_malformed_named_policies_instead_of_silently_running_unthrottled` |  |
| rejects a policy name or sharing key that is not valid UTF-8 before any quota is touched | `suite::rate_limit::keeps_a_valid_utf8_sharing_key_usable_as_a_quota_identity` | Not applicable: Rust strings are always valid UTF-8, so the invalid-byte case cannot be written. Behaviour covered by the listed test. |
| keeps a valid UTF-8 sharing key usable as a quota identity | `suite::rate_limit::keeps_a_valid_utf8_sharing_key_usable_as_a_quota_identity` |  |
| refuses a window that stops being representable after the policy was accepted | `suite::rate_limit::refuses_a_window_that_stops_being_representable_after_the_policy_was_accepted` |  |
| accepts a window that is representable when the quota is checked | `suite::rate_limit::accepts_a_window_that_is_representable_when_the_quota_is_checked` |  |
| rolls quota and receipt back together without disturbing another policy | `suite::rate_limit::rolls_quota_and_receipt_back_together_without_disturbing_another_policy` |  |
| rechecks lease expiry after acquiring the shared quota lock | `suite::rate_limit::rechecks_lease_expiry_after_acquiring_the_shared_quota_lock` |  |
| keeps an admitted allowance after worker loss and charges the recovered attempt separately | `suite::rate_limit::keeps_an_admitted_allowance_after_worker_loss_and_charges_the_recovered_attempt_separately` |  |
| refuses inconsistent worker quotas until the existing window expires | `suite::rate_limit::refuses_inconsistent_worker_quotas_until_the_existing_window_expires` |  |
| prunes only expired identities with bounded batches and rejects invalid options | `suite::rate_limit::prunes_only_expired_identities_with_bounded_batches_and_rejects_invalid_options` |  |
| deletes expired throttle buckets one batch per statement and never removes a renewed bucket | `suite::rate_limit::deletes_expired_throttle_buckets_one_batch_per_statement_and_never_removes_a_renewed_bucket` |  |
| installs upgrades repeats and safely rolls back the throttle schema | `suite::package_migrations::loads_the_package_migration_through_the_provider_and_makes_repeated_migrate_a_no_op` | Not applicable: The crate ships forward-only migrations; there is no rollback or upgrade path to exercise. Behaviour covered by the listed test. |

### brunocfalcao/scarlett/tests/Feature/StepDefaultsTest.php (1)

| PHP test | Rust test | Note |
| --- | --- | --- |
| snapshots class defaults without constructing future steps and lets node options replace them | `suite::step_defaults::snapshots_class_defaults_without_constructing_future_steps_and_lets_node_options_replace_them` |  |

### brunocfalcao/scarlett/tests/Feature/CascadingRecoveryTest.php (10)

| PHP test | Rust test | Note |
| --- | --- | --- |
| drains mixed skipped and successful rescues before releasing ancestor recovery | `suite::cascading_recovery::drains_mixed_skipped_and_successful_rescues_before_releasing_ancestor_recovery` |  |
| drains parallel and sequential child rescues before activating parent recovery | `suite::cascading_recovery::drains_parallel_and_sequential_child_rescues_before_activating_parent_recovery` |  |
| waits for recovery of a failed rescue and cancels its later stages | `suite::cascading_recovery::waits_for_recovery_of_a_failed_rescue_and_cancels_its_later_stages` |  |
| waits for already-running siblings and their own recovery before parent recovery | `suite::cascading_recovery::waits_for_already_running_siblings_and_their_own_recovery_before_parent_recovery` |  |
| does not activate recovery for successful skipped or cancelled children | `suite::cascading_recovery::does_not_activate_recovery_for_successful_skipped_or_cancelled_children` |  |
| keeps ancestors waiting through a throttled resolver without consuming its retries | `suite::cascading_recovery::keeps_ancestors_waiting_through_a_throttled_resolver_without_consuming_its_retries` |  |
| revokes a recovering subtree without admitting ancestor rescues or accepting stale outcomes | `suite::cascading_recovery::revokes_a_recovering_subtree_without_admitting_ancestor_rescues_or_accepting_stale_outcomes` |  |
| drains every level of a deep cascade exactly once regardless of declaration order | `suite::cascading_recovery::drains_every_level_of_a_deep_cascade_exactly_once_regardless_of_declaration_order` |  |
| keeps recovery cascading after resolver retry or verification exhaustion | `suite::cascading_recovery::keeps_recovery_cascading_after_resolver_retry_or_verification_exhaustion` |  |
| resumes cascading recovery after an exhausted resolver lease without accepting its old worker | `suite::cascading_recovery::resumes_cascading_recovery_after_an_exhausted_resolver_lease_without_accepting_its_old_worker` |  |

### brunocfalcao/scarlett/tests/Feature/ProgressionTest.php (2)

| PHP test | Rust test | Note |
| --- | --- | --- |
| queues only the first parallel stage without constructing later work | `suite::progression::queues_only_the_first_parallel_stage_without_constructing_later_work` |  |
| runs a sequence from committed results without a polling tick | `suite::progression::runs_a_sequence_from_committed_results_without_a_polling_tick` |  |

### brunocfalcao/scarlett/tests/Feature/InputRecoveryTest.php (9)

| PHP test | Rust test | Note |
| --- | --- | --- |
| recovers temporary input failures after the configured wait without running the action early | `suite::input_recovery::recovers_temporary_preparation_failures_after_the_configured_wait_without_running_the_action_early` |  |
| exhausts preparation retries and cancels only dependent work | `suite::input_recovery::exhausts_preparation_retries_and_cancels_only_dependent_work` |  |
| fails invalid or deleted inputs without retrying | `suite::input_recovery::fails_invalid_or_missing_inputs_without_retrying` |  |
| honors configured terminal input exception classes | `suite::input_recovery::honors_configured_terminal_input_error_types` |  |
| uses the verification budget for preparation failures after an action was saved | `suite::input_recovery::uses_the_verification_budget_for_preparation_failures_after_an_action_was_saved` |  |
| retries temporary constructor failures without constructing successors early | `suite::input_recovery::recovers_temporary_preparation_failures_after_the_configured_wait_without_running_the_action_early` | Not applicable: A failing input and a failing constructor are the same failing `build` here. Behaviour covered by the listed test. |
| retries mapped input restoration through the same budget | `suite::input_recovery::recovers_temporary_preparation_failures_after_the_configured_wait_without_running_the_action_early` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| resolves several result inputs with one step lookup instead of loading the workflow and each source | `suite::input_recovery::resolves_several_result_inputs_beside_literals` |  |
| keeps literal, missing and unproduced inputs behaving as before | `suite::input_recovery::fails_a_step_whose_result_source_is_missing_or_produced_nothing`<br>`suite::input_recovery::resolves_several_result_inputs_beside_literals` |  |

### brunocfalcao/scarlett/tests/Feature/ConnectionReleaseTest.php (3)

| PHP test | Rust test | Note |
| --- | --- | --- |
| keeps in-memory SQLite data alive when release is enabled | `collision::connection_release::returns_the_connection_to_the_pool_without_losing_committed_data` | Not applicable: PDO handle mechanics; connections are pooled here (`tests/suite` runs on SQLite, MySQL/MariaDB, and PostgreSQL). Behaviour covered by the listed test. |
| does not open an unused default connection during cleanup | `collision::connection_release::returns_the_connection_to_the_pool_without_losing_committed_data` | Not applicable: PDO handle mechanics; connections are pooled here. Behaviour covered by the listed test. |
| releases an idle default connection for every MySQL-family driver | `collision::connection_release::returns_the_connection_to_the_pool_without_losing_committed_data` | Not applicable: PDO handle mechanics; connections are pooled here (`tests/suite` runs on MySQL/MariaDB). Behaviour covered by the listed test. |

### brunocfalcao/scarlett/tests/Feature/PoliciesTest.php (10)

| PHP test | Rust test | Note |
| --- | --- | --- |
| keeps retries bounded and refuses old deliveries without reconstructing the step | `suite::policies::keeps_retries_bounded_and_refuses_old_deliveries_without_reconstructing_the_step` |  |
| throttles without consuming failure retries | `suite::policies::throttles_without_consuming_failure_retries` |  |
| retries verification without repeating the original business action | `suite::policies::retries_verification_without_repeating_the_original_business_action` |  |
| ignores duplicate and obsolete outcomes and does not cancel running work | `suite::policies::ignores_duplicate_and_obsolete_outcomes_and_does_not_cancel_running_work` |  |
| does not publish rolled-back workflow work | `suite::policies::does_not_publish_rolled_back_workflow_work` |  |
| waits for already-running siblings before propagating a child failure | `suite::policies::waits_for_already_running_siblings_before_propagating_a_child_failure` |  |
| keeps a settled workflow immutable when obsolete notifications arrive | `suite::policies::keeps_a_settled_workflow_immutable_when_obsolete_notifications_arrive` |  |
| settles a cancelled held workflow without reopening admission | `suite::policies::settles_a_cancelled_held_workflow_without_reopening_admission` |  |
| propagates cancellation through a held subtree before admission opens | `suite::policies::propagates_cancellation_through_a_held_subtree_before_admission_opens` |  |
| does not enter a later lifecycle hook after ownership is lost during throttling | `suite::policies::does_not_enter_a_later_lifecycle_hook_after_ownership_is_lost_during_throttling` |  |

### brunocfalcao/scarlett/tests/Feature/RetentionCommandsTest.php (6)

| PHP test | Rust test | Note |
| --- | --- | --- |
| archives old settled workflows across batches without restarting retention or touching live work | `suite::retention_commands::archives_old_settled_workflows_across_batches_without_restarting_retention_or_touching_live_work_days`<br>`suite::retention_commands::archives_old_settled_workflows_across_batches_without_restarting_retention_or_touching_live_work_minutes` |  |
| purges only old archived settled workflows across batches and safely repeats | `suite::retention_commands::purges_only_old_archived_settled_workflows_across_batches_and_safely_repeats` |  |
| accepts explicit zero ages and either unit for empty retention runs | `suite::retention_commands::accepts_explicit_zero_ages_and_either_unit_for_empty_retention_runs` |  |
| rejects invalid retention options before changing history | `suite::retention_commands::rejects_invalid_retention_options_before_changing_history` |  |
| retries retention transactions after a transient concurrency error within the configured attempts | `suite::retention_commands::retries_retention_transactions_after_a_transient_concurrency_error_within_the_configured_attempts` |  |
| reads only the retention columns it decides on and removes large step sets in bounded chunks | `suite::retention_commands::reads_only_the_retention_columns_it_decides_on_and_removes_large_step_sets_in_bounded_chunks` |  |

### brunocfalcao/scarlett/tests/Feature/LifecycleEdgeCasesTest.php (17)

| PHP test | Rust test | Note |
| --- | --- | --- |
| progresses multi-entry backoff schedules and clamps beyond the final entry for action and verification retries | `suite::lifecycle_edge_cases::progresses_multi_entry_backoff_schedules_and_clamps_beyond_the_final_entry_for_action_and_verification_retries` |  |
| retries verification on thrown exceptions without re-running handle and exhausts to failed | `suite::lifecycle_edge_cases::retries_verification_on_thrown_errors_without_re_running_handle_and_exhausts_to_failed` |  |
| completes directly from before() without invoking handle() while still running verify() | `suite::lifecycle_edge_cases::completes_directly_from_before_without_invoking_handle_while_still_running_verify` |  |
| settles immediately when onException returns skip or stop without spending retry budget | `suite::lifecycle_edge_cases::settles_immediately_when_on_exception_returns_skip_stop_or_fail_without_spending_retry_budget` |  |
| rejects InputExceptionHandler returning complete or children decisions | `suite::lifecycle_edge_cases::rejects_input_exception_handlers_returning_complete_or_children_decisions` |  |
| rejects negative delays on Decision::retry, Decision::throttle and Throttled | `suite::lifecycle_edge_cases::a_throttled_request_keeps_its_delay_and_default_message` | Not applicable: The Rust type system rules the case out at compile time. Delays are unsigned. Behaviour covered by the listed test. |
| rejects Failure::literalInput for non-literal or missing bindings | `suite::lifecycle_edge_cases::rejects_failure_literal_input_for_non_literal_or_missing_bindings` |  |
| reports Context::canRetry() accurately at final attempts and expired leases for both step and failure hooks | `suite::lifecycle_edge_cases::reports_can_retry_accurately_at_final_attempts_and_expired_leases_for_both_step_and_failure_hooks` |  |
| reports the budget of the phase it runs in when action and verification budgets differ | `suite::lifecycle_edge_cases::reports_the_budget_of_the_phase_it_runs_in_when_action_and_verification_budgets_differ` |  |
| delegates Step::onFailure() to static::onFailureWithoutInstance() by default | `suite::lifecycle_edge_cases::delegates_on_failure_to_on_failure_without_instance` |  |
| rejects invalid StateRegistry custom states and transitions | `suite::contracts::keeps_the_step_states_a_closed_set_with_fixed_failure_semantics` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |
| activates rescue branches and settles workflow as failed for custom activatesRecovery states | `suite::contracts::keeps_the_step_states_a_closed_set_with_fixed_failure_semantics` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |
| rejects runtime child plans whose resultFrom targets a nested grandchild or rescue node | `suite::lifecycle_edge_cases::rejects_runtime_child_plans_whose_result_source_is_a_nested_grandchild_or_rescue_node` |  |
| settles a WaitingForChildren parent as Cancelled without re-verifying when a runtime child is cancelled | `suite::lifecycle_edge_cases::settles_a_waiting_parent_as_cancelled_without_re_verifying_when_a_runtime_child_is_cancelled` |  |
| waits for running siblings before settling a WaitingForChildren parent after cancellation | `suite::lifecycle_edge_cases::waits_for_running_siblings_before_settling_a_waiting_parent_after_cancellation` |  |
| deletes an active workflow via History::delete(..., includingRunning: true) and rejects non-positive batch sizes | `suite::lifecycle_edge_cases::deletes_an_active_workflow_including_running_and_rejects_non_positive_batch_sizes` |  |
| keeps the upstream cause, code and default message of a Throttled request, and accepts a zero delay | `suite::lifecycle_edge_cases::a_throttled_request_keeps_its_delay_and_default_message` |  |

### brunocfalcao/scarlett/tests/Feature/DefinitionTest.php (17)

| PHP test | Rust test | Note |
| --- | --- | --- |
| rejects duplicate identities before any work can be registered | `suite::definition::rejects_duplicate_identities_before_any_work_can_be_registered` |  |
| rejects parent cycles without instantiating business steps | `suite::definition::rejects_parent_cycles_without_instantiating_business_steps` |  |
| accepts sequence and parallel definitions | `suite::definition::accepts_sequence_and_parallel_definitions` |  |
| rejects a missing required binding before persisting the workflow | `suite::definition::rejects_a_missing_required_binding_before_persisting_the_workflow` |  |
| rejects misspelled bindings instead of silently ignoring them | `suite::definition::rejects_misspelled_bindings_instead_of_silently_ignoring_them` |  |
| validates the key storage boundary before admitting work | `suite::definition::validates_the_key_storage_boundary_before_admitting_work` |  |
| rejects invalid UTF-8 and oversized bounded workflow strings before admission | `suite::definition::rejects_oversized_bounded_workflow_strings_before_admission` |  |
| rejects empty routing names and unencodable metadata before admission | `suite::definition::rejects_empty_routing_names_and_unencodable_metadata_before_admission` |  |
| rejects self-containing metadata as an invalid definition | `suite::definition::rejects_empty_routing_names_and_unencodable_metadata_before_admission` | Not applicable: A JSON value is a tree and cannot contain itself. Behaviour covered by the listed test. |
| accepts a one-character queue and connection and JSON-safe metadata | `suite::definition::accepts_a_one_character_queue_and_connection_and_json_safe_metadata` |  |
| reports the first invalid part of a definition in its documented order | `suite::definition::reports_the_first_invalid_part_of_a_definition_in_its_documented_order` |  |
| rejects incompatible literal constructor types before constructing any step | `suite::definition::fails_an_incompatible_literal_input_without_running_the_action` | Input types are checked when the step is built, not by reflection at admission. |
| preserves union nullable boolean and variadic literal types through execution | `suite::definition::preserves_number_nullable_boolean_and_list_literal_types_through_execution` |  |
| rejects incompatible variadic literals before admission | `suite::definition::fails_an_incompatible_literal_input_without_running_the_action` | Not applicable: There are no variadic inputs; a list input is checked when the step is built. Behaviour covered by the listed test. |
| resolves shared constructor and handler service inputs through late-bound container aliases | `suite::consumer_readiness::hands_the_attempt_context_to_construction_and_action_and_fences_transactional_consumer_writes` | Not applicable: Rust steps have no container service or model inputs. Behaviour covered by the listed test. |
| validates long ancestry chains and still rejects a cycle reached after acyclic siblings were verified | `suite::definition::validates_long_ancestry_chains_and_still_rejects_a_cycle_reached_after_acyclic_siblings_were_verified` |  |
| stores the earlier-stage sibling prerequisites of fanouts, child groups and rescue groups | `suite::definition::stores_the_earlier_stage_sibling_prerequisites_of_fanouts_child_groups_and_rescue_groups` |  |

### brunocfalcao/scarlett/tests/Feature/CurrentWorkflowsTest.php (4)

| PHP test | Rust test | Note |
| --- | --- | --- |
| reads a page of current assignments in one query without leaking other slots or subjects | `suite::current_workflows::reads_a_page_of_current_assignments_in_one_query_without_leaking_other_slots_or_subjects` |  |
| keeps held completed and archived assignments and omits missing or deleted workflows | `suite::current_workflows::keeps_held_completed_and_archived_assignments_and_omits_missing_or_deleted_workflows` |  |
| returns an empty mapping without a database query for an empty page | `suite::current_workflows::returns_an_empty_mapping_without_a_database_query_for_an_empty_page` |  |
| rejects invalid subject identities before querying | `suite::current_workflows::rejects_invalid_subject_identities_before_querying` |  |

### brunocfalcao/scarlett/tests/Feature/ResultPersistenceTest.php (9)

| PHP test | Rust test | Note |
| --- | --- | --- |
| fails an unstorable successful action without invoking it again | `suite::validation_and_encoding::fails_an_unstorable_successful_action_without_invoking_it_again` |  |
| fails a result write error without classifying it as an action failure | `suite::result_persistence::fails_a_result_write_error_without_classifying_it_as_an_action_failure` |  |
| retries a result save that hits a passing database error under the step's own rules | `suite::result_persistence::retries_a_result_save_that_hits_a_passing_database_error_under_the_steps_own_rules` |  |
| verifies a result whose save committed before its connection dropped | `suite::result_persistence::verifies_a_result_whose_save_committed_before_its_connection_dropped` |  |
| stores a database error that refuses a result save without the text it quotes | `suite::result_persistence::fails_a_result_write_error_without_classifying_it_as_an_action_failure` | Shares its test with the generic write error: only the database can refuse a save here. |
| verifies the same restored result type on first execution and retries | `suite::result_persistence::verifies_the_same_restored_result_on_first_execution_and_on_retries` |  |
| does not verify after ownership is revoked while restoring the saved result | `suite::result_persistence::does_not_verify_or_keep_a_result_after_ownership_is_revoked_during_the_action` |  |
| exits cleanly when a step is deleted concurrently with a passing database error during result save | `suite::result_persistence::exits_cleanly_when_a_step_is_deleted_while_a_passing_database_error_is_handled` |  |
| keeps database error bindings out of step records when onException crashes or verification hits a database error | `suite::result_persistence::keeps_database_error_text_out_of_step_records_when_the_handler_crashes_or_verification_hits_a_database_error` |  |

### brunocfalcao/scarlett/tests/Feature/ExtensionTest.php (6)

| PHP test | Rust test | Note |
| --- | --- | --- |
| round trips false zero null empty nested values dates collections and mapped DTOs | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` |  |
| applies custom success semantics to progression and retention | `suite::extension::applies_success_to_progression_and_retention` |  |
| rejects unknown payload versions and arbitrary objects | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| fails an absent predecessor result rather than inventing a value | `suite::extension::fails_an_absent_predecessor_result_rather_than_inventing_a_value` |  |
| rejects coercion of persisted inputs into incompatible scalar signatures | `suite::extension::rejects_coercion_of_persisted_inputs_into_incompatible_scalar_types` |  |
| preserves floating point types through the persisted JSON representation | `suite::extension::preserves_floating_point_types_through_the_persisted_json_representation` |  |

### brunocfalcao/scarlett/tests/Feature/SubjectDeletionTest.php (7)

| PHP test | Rust test | Note |
| --- | --- | --- |
| atomically deletes every target lane and history while leaving guarded subjects unchanged | `suite::subject_deletion::atomically_deletes_every_target_lane_and_history_while_leaving_guarded_subjects_unchanged` |  |
| rolls back callback writes on veto or exception before revoking anything | `suite::subject_deletion::rolls_back_callback_writes_on_veto_or_error_before_revoking_anything` |  |
| can veto from a related subjects running step without revoking that subject | `suite::subject_deletion::can_veto_from_a_related_subjects_running_step_without_revoking_that_subject` |  |
| runs the callback for empty subjects and restores deletion when an outer transaction rolls back | `suite::subject_deletion::runs_the_callback_for_empty_subjects_and_restores_deletion_when_an_outer_transaction_rolls_back` |  |
| locks every retained workflow step set in one batched read before the consumer callback runs | `suite::subject_deletion::locks_every_retained_workflow_step_set_in_one_batched_read_before_the_consumer_callback_runs` |  |
| does not issue a slot delete when the subject has no slot pointers | `suite::subject_deletion::does_not_issue_a_slot_delete_when_the_subject_has_no_slot_pointers` |  |
| reads step locks in bounded batches of workflows, keeping one lock order across batches | `suite::subject_deletion::reads_step_locks_in_bounded_batches_of_workflows_keeping_one_lock_order_across_batches` |  |

### brunocfalcao/scarlett/tests/Feature/ThrottleTest.php (4)

| PHP test | Rust test | Note |
| --- | --- | --- |
| waits the configured minimum for zero throttles without spending failures | `suite::throttle::waits_the_configured_minimum_for_zero_throttles_without_spending_failures` |  |
| normalizes direct zero throttle outcomes but preserves ordinary zero retries and positive waits | `suite::throttle::normalizes_direct_zero_throttle_outcomes_but_preserves_ordinary_zero_retries_and_positive_waits` |  |
| supplies a positive default zero-throttle wait | `suite::throttle::supplies_a_positive_default_zero_throttle_wait` |  |
| rejects invalid minimum throttle waits before publication | `suite::throttle::rejects_invalid_minimum_throttle_waits_before_publication` |  |

### brunocfalcao/scarlett/tests/Feature/SubjectSlotsTest.php (5)

| PHP test | Rust test | Note |
| --- | --- | --- |
| replaces only a named current slot and revokes the old attempt before preparing the replacement | `suite::subject_slots::replaces_only_a_named_current_slot_and_revokes_the_old_attempt_before_preparing_the_replacement` |  |
| rolls back cancellation pointer and callback writes when replacement is vetoed | `suite::subject_slots::rolls_back_cancellation_pointer_and_callback_writes_when_replacement_is_vetoed` | PHP vetoes with null or false; both are the one `None` here. |
| rolls back a failed definition or callback and never publishes replacement jobs | `suite::subject_slots::rolls_back_a_failed_definition_or_callback_and_never_publishes_replacement_jobs` |  |
| keeps slot identities exact and handles held completed and deleted current workflows | `suite::subject_slots::keeps_slot_identities_exact_and_handles_held_completed_and_deleted_current_workflows` |  |
| defers publication to the outer commit and restores replacement on outer rollback | `suite::subject_slots::defers_publication_to_the_outer_commit_and_restores_replacement_on_outer_rollback` |  |

### brunocfalcao/scarlett/tests/Feature/RecoveryTest.php (11)

| PHP test | Rust test | Note |
| --- | --- | --- |
| holds new workflows during cooldown but drains started workflows | `suite::recovery::holds_new_workflows_during_cooldown_but_drains_started_workflows` |  |
| registers one delivery callback when reopening multiple held workflows | `suite::recovery::publishes_every_held_workflow_when_reopening` |  |
| recovers expired ownership and rejects the old worker outcome | `suite::recovery::recovers_expired_ownership_and_rejects_the_old_worker_outcome` |  |
| replays an unsent delivery without claiming a healthy running step | `suite::recovery::replays_an_unsent_delivery_without_claiming_a_healthy_running_step` |  |
| gives a dispatched delivery its retry grace from the moment it becomes due | `suite::recovery::gives_a_dispatched_delivery_its_retry_grace_from_the_moment_it_becomes_due` |  |
| does not replay a queued step without an eligible delivery | `suite::recovery::does_not_replay_a_queued_step_without_an_eligible_delivery` |  |
| resumes confirmation after a crash without repeating the saved action | `suite::recovery::resumes_confirmation_after_a_crash_without_repeating_the_saved_action` |  |
| keeps the next delivery durable when transport fails after an outcome commit | `suite::recovery::keeps_the_next_delivery_durable_when_transport_fails_after_an_outcome_commit` |  |
| keeps a newer publishing lease when a stale publisher releases after a failed dispatch | `suite::recovery::keeps_a_newer_publishing_lease_when_a_stale_publisher_releases_after_a_failed_dispatch` |  |
| does not publish the same delivery twice during overlapping flushes | `suite::recovery::does_not_publish_the_same_delivery_twice_during_overlapping_flushes` |  |
| returns committed work when the publication lookup fails | `suite::recovery::returns_committed_work_when_publication_fails` |  |

### brunocfalcao/scarlett/tests/Feature/ConfigurationShapeTest.php (4)

| PHP test | Rust test | Note |
| --- | --- | --- |
| accepts numeric identifiers in enum, model and throttle configuration | `suite::configuration_shape::accepts_numeric_identifiers_in_throttle_configuration` |  |
| accepts empty enum and model aliases | `suite::configuration_shape::accepts_numeric_identifiers_in_throttle_configuration` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| accepts associative outer state and transition configuration keys | `suite::contracts::keeps_the_step_states_a_closed_set_with_fixed_failure_semantics` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |
| accepts an empty custom state alias because stored rows keep the alias exactly | `suite::contracts::keeps_the_step_states_a_closed_set_with_fixed_failure_semantics` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |

### brunocfalcao/scarlett/tests/Feature/StorageTest.php (7)

| PHP test | Rust test | Note |
| --- | --- | --- |
| restores an explicit model reference from current data while snapshots remain unchanged | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| purges only archived settled history and preserves active and newer workflows | `suite::storage::purges_only_archived_settled_history_and_preserves_active_and_newer_workflows` |  |
| dispatches eligible priority order and keeps queue routing per step | `suite::storage::dispatches_eligible_priority_order_and_keeps_queue_routing_per_step` |  |
| purges by the cutoff instant regardless of its timezone | `suite::storage::purges_by_the_cutoff_instant_regardless_of_its_timezone` |  |
| keeps unknown archive exceptional and unknown deletion idempotent | `suite::storage::keeps_unknown_archive_exceptional_and_unknown_deletion_idempotent` |  |
| preserves named date timezones and daylight-saving arithmetic while reading old payloads | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| inherits an owner priority as an integer for runtime children even when the driver hydrates it as a string | `suite::storage::inherits_an_owner_priority_and_queue_for_runtime_children` | The string-hydration row is PHP driver behaviour; the column is read as an integer. |

### brunocfalcao/scarlett/tests/Feature/AdmissionTransactionsTest.php (5)

| PHP test | Rust test | Note |
| --- | --- | --- |
| commits consumer writes and admission together and rolls both back on an exception | `suite::admission_transactions::commits_consumer_writes_and_admission_together_and_rolls_both_back_on_an_error` |  |
| admits guarded follow-ups from action and failure contexts and rejects obsolete ownership | `suite::admission_transactions::admits_guarded_follow_ups_from_action_and_failure_contexts_and_rejects_obsolete_ownership` |  |
| respects cooldown and an enclosing transaction rollback | `suite::admission_transactions::respects_cooldown_and_an_enclosing_transaction_rollback` |  |
| fails closed when the admission control row is missing | `suite::admission_transactions::fails_closed_when_the_admission_control_row_is_missing` |  |
| retries cooldown after a transient concurrency error within the configured attempts | `suite::admission_transactions::retries_cooldown_after_a_transient_concurrency_error_within_the_configured_attempts`<br>`suite::admission_transactions::cools_down_without_an_injected_error`<br>`suite::admission_transactions::gives_up_cooldown_when_the_transient_error_outlasts_the_configured_attempts` |  |

### brunocfalcao/scarlett/tests/Feature/CommandsAndConfigTest.php (9)

| PHP test | Rust test | Note |
| --- | --- | --- |
| recovers stalled steps and failure hooks globally or scoped to one workflow via scarlett:recover | `suite::commands_and_config::recovers_stalled_steps_and_failure_hooks_globally_or_scoped_to_one_workflow_via_the_recover_command` |  |
| ignores queued failure hooks that are delayed or currently publishing during recovery scans | `suite::commands_and_config::ignores_queued_failure_hooks_that_are_delayed_or_currently_publishing_during_recovery_scans` |  |
| exposes admission, cooldown and slot workflows through the Scarlett facade | `suite::commands_and_config::exposes_admission_cooldown_and_slot_workflows_through_the_resolved_engine` |  |
| publishes the scarlett-config tag via vendor:publish | `suite::commands_and_config::rejects_invalid_global_scarlett_configuration_values` | Not applicable: Configuration is a Rust struct handed to the provider; there is no file to publish. Behaviour covered by the listed test. |
| rejects invalid global Scarlett configuration values | `suite::commands_and_config::rejects_invalid_global_scarlett_configuration_values` |  |
| rejects invalid registry, retry policy and throttle configuration before admission | `suite::commands_and_config::rejects_invalid_throttle_configuration_before_admission` |  |
| rejects invalid ExecutionOptions retry and verification policies before admission | `suite::commands_and_config::rejects_invalid_execution_options_retry_and_verification_policies_before_admission` |  |
| rejects a retry backoff schedule that is not a list when a delay is requested | `suite::commands_and_config::returns_the_scheduled_delay_for_a_list_backoff_and_reuses_its_last_entry` | Not applicable: The Rust type system rules the case out at compile time. A schedule is a list of unsigned numbers. Behaviour covered by the listed test. |
| returns the scheduled delay for a list backoff and reuses its last entry | `suite::commands_and_config::returns_the_scheduled_delay_for_a_list_backoff_and_reuses_its_last_entry` |  |

### brunocfalcao/scarlett/tests/Feature/ContractsTest.php (14)

| PHP test | Rust test | Note |
| --- | --- | --- |
| preserves published construction while coordinating action and failure attempts | `suite::contracts::coordinates_action_and_failure_attempts_however_the_engine_was_obtained` |  |
| keeps accepted exceptions behind mandatory verification and preserves zero results | `suite::contracts::keeps_accepted_exceptions_behind_mandatory_verification_and_preserves_zero_results` |  |
| uses a custom completion state after its descendants conclude | `suite::contracts::applies_the_completion_state_only_after_its_descendants_conclude` |  |
| rejects unsafe timing and unknown state transitions before work starts | `suite::contracts::rejects_unsafe_timing_before_work_starts` |  |
| keeps ordered recovery stages behind all parallel recovery outcomes | `suite::contracts::keeps_ordered_recovery_stages_behind_all_parallel_recovery_outcomes` |  |
| attributes an unreachable completion state to the choosing step | `suite::contracts::attributes_an_unusable_completion_state_to_the_step_that_stored_it` |  |
| rejects result-producing completion with skip semantics | `suite::contracts::rejects_result_producing_completion_with_skip_semantics` |  |
| rejects mapper configuration mistakes before admitting scalar-only workflows | `suite::contracts::rejects_configuration_mistakes_before_admitting_any_workflow` | Mapper settings do not exist; the same promise holds for the settings that do. |
| attributes denied completion guards to their owner without rolling back children | `suite::contracts::attributes_an_unusable_completion_state_to_the_step_that_stored_it` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |
| settles each descendant rescue branch before failing its parent | `suite::contracts::settles_each_descendant_rescue_branch_before_failing_its_parent` |  |
| rejects state declarations that cannot be constructed or that break failure semantics | `suite::contracts::keeps_the_step_states_a_closed_set_with_fixed_failure_semantics` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |
| rejects custom state aliases that the state column cannot store | `suite::contracts::keeps_the_step_states_a_closed_set_with_fixed_failure_semantics` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |
| rejects custom transition classes that cannot be constructed | `suite::contracts::allows_only_the_listed_state_transitions` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |
| accepts a skipping settled state and a valid custom state alias at the column limit | `suite::contracts::keeps_the_step_states_a_closed_set_with_fixed_failure_semantics` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |

### brunocfalcao/scarlett/tests/Feature/ValidationAndEncodingTest.php (21)

| PHP test | Rust test | Note |
| --- | --- | --- |
| rejects malformed workflow definitions and invalid step signatures | `suite::validation_and_encoding::rejects_malformed_workflow_definitions` |  |
| invokes optional defaults, mixed, iterable, callable, literal bools and intersection types | `suite::definition::preserves_number_nullable_boolean_and_list_literal_types_through_execution` | Not applicable: PHP signature reflection; a Rust step reads its inputs by name. Behaviour covered by the listed test. |
| rejects constructing or handling a context-dependent step without an execution context | `suite::consumer_readiness::hands_the_attempt_context_to_construction_and_action_and_fences_transactional_consumer_writes` | Not applicable: The Rust type system rules the case out at compile time. The context is a required argument. Behaviour covered by the listed test. |
| rejects empty or invalid UTF-8 Subject and SubjectSlot identities | `suite::validation_and_encoding::rejects_empty_subject_and_subject_slot_identities` | Empty rows only. Rust strings are always valid UTF-8, so the invalid-byte case cannot be written. |
| rejects empty or invalid UTF-8 SubjectSlot name | `suite::validation_and_encoding::rejects_an_empty_subject_slot_name` | Empty row only. Rust strings are always valid UTF-8, so the invalid-byte case cannot be written. |
| round trips registered string and integer BackedEnums and rejects unregistered or unknown aliases | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| rejects non-finite floats, unknown payload node types and invalid model alias configurations | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. A JSON number cannot be NaN or infinite. Behaviour covered by the listed test. |
| reports malformed payload nodes and unsupported resources without resolving mappers | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| rejects malformed payload values before restoring them | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| rejects configured classes that do not qualify before constructing them | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| restores well-formed payload nodes of every type unchanged | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| rejects malformed UTF-8 text and keys at encode time | `suite::validation_and_encoding::stores_valid_utf8_strings_and_keys_unchanged` | Not applicable: Rust strings are always valid UTF-8, so the invalid-byte case cannot be written. Behaviour covered by the listed test. |
| rejects arrays that contain themselves instead of recursing without bound | `suite::validation_and_encoding::stores_nesting_up_to_the_readable_depth_limit_and_refuses_one_level_beyond_it` | Not applicable: A JSON value is a tree and cannot contain itself; depth is bounded instead. Behaviour covered by the listed test. |
| encodes valid UTF-8 strings and keys unchanged | `suite::validation_and_encoding::stores_valid_utf8_strings_and_keys_unchanged` |  |
| refuses custom objects when payload mappers are not configured as an array | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| restores a ModelReference using its explicit database connection | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| restores a ModelReference using the model declared connection when no override is supplied | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| resolves each configured payload mapper once per encode call | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| rejects malformed UTF-8 in model references and enum values at encode time | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| keeps valid model references and enum values encodable | `suite::extension::round_trips_false_zero_null_empty_nested_values_dates_and_structured_values` | Not applicable: The PHP payload codec (mappers, enums, model references, payload versions) has no counterpart: values are plain JSON. Behaviour covered by the listed test. |
| stores nesting up to the readable JSON depth limit and refuses one level beyond it | `suite::validation_and_encoding::stores_nesting_up_to_the_readable_depth_limit_and_refuses_one_level_beyond_it` |  |

### brunocfalcao/scarlett/tests/Feature/RuntimeChildrenTest.php (24)

| PHP test | Rust test | Note |
| --- | --- | --- |
| hands off nested backups and verifies the effective result before admitting successors | `suite::runtime_children::hands_off_nested_backups_and_verifies_the_effective_result_before_admitting_successors` |  |
| admits staged fanout atomically once and forwards local prerequisite inputs | `suite::runtime_children::admits_staged_fanout_atomically_once_and_forwards_local_prerequisite_inputs` |  |
| rejects stale cancelled and expired attempts without adding children | `suite::runtime_children::rejects_stale_cancelled_and_expired_attempts_without_adding_children` |  |
| verifies an empty child plan without replaying the parent action | `suite::runtime_children::verifies_an_empty_child_plan_without_replaying_the_parent_action` |  |
| rolls back invalid child plans without changing the running parent | `suite::runtime_children::rolls_back_invalid_child_plans_without_changing_the_running_parent` |  |
| settles a rejected handle() child plan once without replaying the action or its classifier | `suite::runtime_children::settles_a_rejected_handle_child_plan_once_without_replaying_the_action_or_its_classifier` |  |
| hands off a valid handle() child plan once and waits for its child | `suite::runtime_children::hands_off_a_valid_handle_child_plan_once_and_waits_for_its_child` |  |
| settles a child handoff that cannot be saved as a result persistence failure | `suite::runtime_children::settles_a_child_handoff_that_cannot_be_saved_as_a_result_persistence_failure` |  |
| records a rejected exception handler child plan as a handler crash without replaying the action | `suite::runtime_children::records_a_rejected_exception_handler_child_plan_as_a_handler_crash_without_replaying_the_action` |  |
| classifies a passing database error during a handle() child handoff so the step retries it | `suite::runtime_children::classifies_a_passing_database_error_during_a_handle_child_handoff_so_the_step_retries_it` |  |
| settles a rejected child plan once even when its rejection text mentions a deadlock | `suite::runtime_children::settles_a_rejected_child_plan_once_even_when_its_rejection_text_mentions_a_deadlock` |  |
| leaves a database error during throttling to lease recovery instead of the action classifier | `suite::runtime_children::leaves_a_database_error_during_throttling_to_lease_recovery_instead_of_the_action_classifier` |  |
| rejects a second plan on predefined children and during verification | `suite::runtime_children::rejects_a_second_plan_on_predefined_children_and_during_verification` |  |
| inherits routing through local ancestors while preserving explicit zero priority and execution options | `suite::runtime_children::inherits_routing_through_local_ancestors_while_preserving_explicit_zero_priority_and_execution_options` |  |
| drains runtime child rescues before failing the owner and admitting its rescue | `suite::runtime_children::drains_runtime_child_rescues_before_failing_the_owner_and_admitting_its_rescue` |  |
| fails clearly when the selected child skips without producing a result | `suite::runtime_children::fails_clearly_when_the_selected_child_skips_without_producing_a_result` |  |
| recovers parent verification without replaying actions or adding more children | `suite::runtime_children::recovers_parent_verification_without_replaying_actions_or_adding_more_children` |  |
| retries before handoff and recovers lost child delivery without duplicating the plan | `suite::runtime_children::retries_before_handoff_and_recovers_lost_child_delivery_without_duplicating_the_plan` |  |
| keeps the runtime schema until active plans finish and preserves results through upgrade | `collision::migrations::leaves_repeated_migrations_and_committed_workflow_data_untouched` | Not applicable: The crate ships forward-only migrations; there is no rollback or upgrade path to exercise. Behaviour covered by the listed test. |
| rolls back the complete handoff with its enclosing transaction | `suite::runtime_children::rolls_back_the_complete_handoff_with_its_enclosing_transaction` |  |
| preserves typed child results and defers scheduled children at the exact key boundary | `suite::runtime_children::preserves_child_results_and_defers_scheduled_children_at_the_exact_key_boundary` |  |
| runs runtime child failure hooks before the parent and preserves the typed cause | `suite::runtime_children::runs_runtime_child_failure_hooks_before_the_parent_and_preserves_the_typed_cause` |  |
| applies configured completion guards after runtime children and parent verification | `suite::contracts::applies_the_completion_state_only_after_its_descendants_conclude` | Not applicable: Step states are a closed Rust enum; custom states, transitions and completion guards cannot be registered. Behaviour covered by the listed test. |
| hands a finished runtime child result to parent verification with one parent step update | `suite::runtime_children::hands_a_finished_runtime_child_result_to_parent_verification` |  |

### brunocfalcao/scarlett/tests/Feature/ParentChildScenariosTest.php (9)

| PHP test | Rust test | Note |
| --- | --- | --- |
| keeps nested stage barriers for every parallel completion order | `suite::parent_child_scenarios::keeps_nested_stage_barriers_for_every_parallel_completion_order` |  |
| propagates leaf outcomes through every ancestor without releasing forbidden work | `suite::parent_child_scenarios::propagates_leaf_outcomes_through_every_ancestor_without_releasing_forbidden_work` |  |
| never constructs descendants when the root declines execution | `suite::parent_child_scenarios::never_constructs_descendants_when_the_root_declines_execution` |  |
| keeps descendants behind action and verification retry barriers | `suite::parent_child_scenarios::keeps_descendants_behind_action_and_verification_retry_barriers` |  |
| holds the parent until a delayed or throttled child actually finishes | `suite::parent_child_scenarios::holds_the_parent_until_a_delayed_or_throttled_child_actually_finishes` |  |
| runs nested rescue work without reopening the failed normal branch | `suite::parent_child_scenarios::runs_nested_rescue_work_without_reopening_the_failed_normal_branch` |  |
| rejects a late grandchild outcome after whole-tree revocation | `suite::parent_child_scenarios::rejects_a_late_grandchild_outcome_after_whole_tree_revocation` |  |
| drains a branching tree under varied delivery order and duplicate jobs | `suite::parent_child_scenarios::drains_a_branching_tree_under_varied_delivery_order_and_duplicate_jobs` |  |
| settles durable failure hooks from the deepest descendant upward even after a hook retry | `suite::parent_child_scenarios::settles_durable_failure_hooks_from_the_deepest_descendant_upward_even_after_a_hook_retry` |  |

### brunocfalcao/scarlett/tests/Feature/DispatcherParityTest.php (12)

| PHP test | Rust test | Note |
| --- | --- | --- |
| persists falsy scalar, empty array, zero float and null results and passes them downstream via FromResult | `suite::dispatcher_parity::persists_falsy_scalar_empty_array_zero_float_and_null_results_and_passes_them_downstream_via_from_result` |  |
| completes a parent when one parallel child skips while another completes and keeps rescues skipped | `suite::dispatcher_parity::completes_a_parent_when_one_parallel_child_skips_while_another_completes_and_keeps_rescues_skipped` |  |
| refuses non-forced cancellation of a WaitingForChildren parent and isolates stage failures across parallel work and workflows | `suite::dispatcher_parity::refuses_non_forced_cancellation_of_a_waiting_parent_and_isolates_stage_failures_across_parallel_work_and_workflows` |  |
| orders deliveries by priority within a stage and inherits queue, connection, and priority onto runtime children | `suite::dispatcher_parity::orders_deliveries_by_priority_within_a_stage_and_inherits_queue_connection_and_priority_onto_runtime_children` |  |
| allows already-running multi-stage and runtime-child workflows to finish during cooldown while new work stays held | `suite::dispatcher_parity::allows_already_running_multi_stage_and_runtime_child_workflows_to_finish_during_cooldown_while_new_work_stays_held` |  |
| runs children and grandchildren created after cooldown begins inside a running parent while unrelated work stays held | `suite::dispatcher_parity::runs_children_and_grandchildren_created_after_cooldown_begins_inside_a_running_parent_while_unrelated_work_stays_held` |  |
| handles before() skip/stop/fail/retry decisions without prematurely executing handle() | `suite::dispatcher_parity::handles_before_skip_stop_fail_and_retry_decisions_without_prematurely_executing_handle` |  |
| recovers exceptions in onException() via complete() or children() without activating failure hooks | `suite::dispatcher_parity::recovers_exceptions_in_on_exception_via_complete_or_children_without_activating_failure_hooks` |  |
| ignores obsolete or duplicate ExecuteStep transport deliveries on settled or recovered steps | `suite::dispatcher_parity::ignores_obsolete_or_duplicate_deliveries_on_settled_or_recovered_steps` |  |
| executes past-due and immediate parallel siblings immediately while holding future notBefore siblings and blocking stage 1 | `suite::dispatcher_parity::executes_past_due_and_immediate_parallel_siblings_while_holding_future_not_before_siblings_and_blocking_stage_1` |  |
| queries workflows cleanly across statuses and batch-reads active SubjectSlot assignments without cross-subject leakage | `suite::dispatcher_parity::queries_workflows_across_statuses_and_batch_reads_active_slot_assignments_without_cross_subject_leakage` |  |
| refuses to archive or purge workflows while any branch step or unfinished durable failure hook keeps the graph unsettled | `suite::dispatcher_parity::refuses_to_archive_or_purge_workflows_while_an_unfinished_durable_failure_hook_keeps_the_graph_unsettled` |  |

### brunocfalcao/scarlett/tests/Feature/DurableFailureTest.php (20)

| PHP test | Rust test | Note |
| --- | --- | --- |
| defaults terminal hook transport timeout while preserving the named timeout argument | `suite::durable_failure::failure_jobs_carry_the_owner_steps_worker_timeout` |  |
| extends only a current failure lease and rejects stale expired and cancelled heartbeats | `suite::durable_failure::extends_only_a_current_failure_lease_and_rejects_stale_expired_and_cancelled_heartbeats` |  |
| durably handles terminal origins with a stable cause and useful reason exactly once per claimed attempt | `suite::durable_failure::durably_handles_terminal_origins_with_a_stable_cause_and_useful_reason_exactly_once_per_claimed_attempt` |  |
| stores the exception message as onException() left it when a step retries | `suite::durable_failure::stores_the_reason_the_exception_handler_chose_when_a_step_retries` |  |
| runs failure handling from stored identifiers when original construction cannot succeed | `suite::durable_failure::runs_failure_handling_from_stored_identifiers_when_original_construction_cannot_succeed` |  |
| recovers a lost hook attempt and rejects its stale guarded writes | `suite::durable_failure::recovers_a_lost_hook_attempt_and_rejects_its_stale_guarded_writes` |  |
| runs child failure hooks before their parent and preserves rescue behavior | `suite::durable_failure::runs_child_failure_hooks_before_their_parent_and_preserves_rescue_behavior` |  |
| retries hook errors within their own budget and protects unfinished failure history | `suite::durable_failure::retries_hook_errors_within_their_own_budget_and_protects_unfinished_failure_history` |  |
| stores a database error from a failure hook without the text it quotes | `suite::durable_failure::stores_a_database_error_from_a_failure_hook_without_the_text_it_quotes` |  |
| never invokes failure hooks for cancelled skipped or successfully completed work | `suite::durable_failure::never_invokes_failure_hooks_for_cancelled_skipped_or_successfully_completed_work` |  |
| uses persisted scalar identifiers when a service or model input is no longer available | `suite::durable_failure::uses_persisted_literals_when_an_input_can_no_longer_be_resolved` | Rust steps have no container service or model inputs. The same promise is kept for literal inputs. |
| records a diagnostic instead of silently discarding an unavailable instance-only handler | `suite::durable_failure::records_a_diagnostic_instead_of_silently_discarding_an_unavailable_instance_only_handler` |  |
| still settles missing step classes and preserves a recoverable failure diagnostic | `suite::durable_failure::still_settles_missing_step_types_and_preserves_a_recoverable_failure_diagnostic` |  |
| holds the parent hook until an already-running sibling and its hook settle | `suite::durable_failure::holds_the_parent_hook_until_an_already_running_sibling_and_its_hook_settle` |  |
| restores hook ownership after a replacement veto and revokes it after replacement commits | `suite::durable_failure::restores_hook_ownership_after_a_replacement_veto_and_revokes_it_after_replacement_commits` |  |
| recovers missing failure delivery without duplicating the durable record | `suite::durable_failure::recovers_missing_failure_delivery_without_duplicating_the_durable_record` |  |
| gives a dispatched failure hook its retry grace from the moment its backoff elapses | `suite::durable_failure::gives_a_dispatched_failure_hook_its_retry_grace_from_the_moment_its_backoff_elapses` |  |
| keeps a newer publishing lease when a stale failure publisher releases after a failed dispatch | `suite::durable_failure::keeps_a_newer_publishing_lease_when_a_stale_failure_publisher_releases_after_a_failed_dispatch` |  |
| writes a retried failure hook in a single update | `suite::durable_failure::writes_a_retried_failure_hook_in_a_single_update` |  |
| dispatches typed failure handling when result persistence or completion guards reject the outcome | `suite::durable_failure::dispatches_typed_failure_handling_when_a_completion_state_rejects_the_outcome`<br>`suite::durable_failure::dispatches_typed_failure_handling_when_result_persistence_rejects_the_outcome` |  |

### brunocfalcao/scarlett/tests/Feature/ExecutionEfficiencyTest.php (8)

| PHP test | Rust test | Note |
| --- | --- | --- |
| does not reload sibling steps for a heartbeat or guarded consumer write | `suite::execution_efficiency::does_not_reload_sibling_steps_for_a_heartbeat_or_guarded_consumer_write` |  |
| walks failure descendants through the indexed parent map | `suite::execution_efficiency::walks_failure_descendants_through_the_indexed_parent_map` |  |
| restricts recovery candidates to indexed active states | `suite::execution_efficiency::restricts_recovery_candidates_to_indexed_active_states` |  |
| reuses registry validation across hydration and refreshes changed configuration | `suite::commands_and_config::rejects_invalid_global_scarlett_configuration_values` | Not applicable: The PHP registry cache does not exist: step types are registered once on the provider and configuration/duplicate step names are validated by the engine (`Scarlett::validate`). Behaviour covered by the listed test and `suite::hardening`. |
| loads publication steps in one batch and excludes obsolete deliveries | `suite::execution_efficiency::loads_publication_steps_in_one_batch_and_excludes_obsolete_deliveries` |  |
| keeps the recovery scan query count flat as queued steps wait on recent deliveries | `suite::execution_efficiency::keeps_the_recovery_scan_query_count_flat_as_queued_steps_wait_on_recent_deliveries` |  |
| reads the workflow row once per saved action and once per finish | `suite::execution_efficiency::reads_the_workflow_row_once_per_saved_action_and_once_per_finish` |  |
| does not reload failure hooks that the advance pass already loaded when a workflow completes | `suite::execution_efficiency::does_not_reload_failure_hooks_that_the_advance_pass_already_loaded_when_a_workflow_completes` |  |

### brunocfalcao/scarlett/tests/Collision/RateLimitTest.php (2)

| PHP test | Rust test | Note |
| --- | --- | --- |
| grants one shared allowance to simultaneous attempts in different workflows | `collision::rate_limit::grants_one_shared_allowance_to_simultaneous_attempts_in_different_workflows` |  |
| reads the latest receipt even inside an older consumer transaction snapshot | `collision::rate_limit::reads_the_latest_receipt_even_inside_an_older_consumer_transaction_snapshot` |  |

### brunocfalcao/scarlett/tests/Feature/LifecycleTest.php (9)

| PHP test | Rust test | Note |
| --- | --- | --- |
| holds the parallel barrier until both outcomes and constructs the successor late | `suite::lifecycle::holds_the_parallel_barrier_until_both_outcomes_and_constructs_the_successor_late` |  |
| waits for nested children before releasing the parent successor | `suite::lifecycle::waits_for_nested_children_before_releasing_the_parent_successor` |  |
| propagates failure and activates only the applicable recovery path | `suite::lifecycle::propagates_failure_and_activates_only_the_applicable_recovery_path` |  |
| skips work without executing its action and continues the next stage | `suite::lifecycle::skips_work_without_executing_its_action_and_continues_the_next_stage` |  |
| skips a whole predefined subtree and leaves unrelated branches untouched | `suite::lifecycle::skips_a_whole_predefined_subtree_and_leaves_unrelated_branches_untouched` |  |
| cancels queued children once their parent fails | `suite::lifecycle::cancels_queued_children_once_their_parent_fails` |  |
| keeps numeric-looking parent keys distinct | `suite::lifecycle::keeps_numeric_looking_parent_keys_distinct` |  |
| persists progression failure reasons for recovery consumers | `suite::lifecycle::persists_progression_failure_reasons_for_recovery_consumers` |  |
| binds results from a zero-valued parent or rescue owner key | `suite::lifecycle::binds_results_from_a_zero_valued_parent_or_rescue_owner_key` |  |

### brunocfalcao/scarlett/tests/Feature/WorkflowMetadataTest.php (12)

| PHP test | Rust test | Note |
| --- | --- | --- |
| stores optional labels without changing identities and preserves them through replacement | `suite::workflow_metadata::stores_optional_labels_without_changing_identities_and_preserves_them_through_replacement` |  |
| records signatures without constructing defaults and captures actual defaults context services and variadics once | `suite::workflow_metadata::records_signatures_without_building_steps_and_captures_the_actual_inputs_and_context_once` |  |
| records resolved prerequisite values and preserves empty and falsey results | `suite::workflow_metadata::records_resolved_prerequisite_values_and_preserves_empty_and_falsey_results` |  |
| preserves the action argument snapshot across verification retries | `suite::workflow_metadata::preserves_the_action_argument_snapshot_across_verification_retries` |  |
| rejects obsolete argument writes after cancellation | `suite::workflow_metadata::rejects_obsolete_argument_writes_after_cancellation` |  |
| preserves labels on qualified runtime children | `suite::workflow_metadata::preserves_labels_on_qualified_runtime_children` |  |
| upgrades existing rows and tolerates repeated migration and rollback without losing engine data | `suite::workflow_metadata::runs_a_row_admitted_before_signatures_were_stored_without_losing_engine_data` | The crate ships forward-only migrations; there is no rollback or upgrade path to exercise. The old-row half is kept. |
| replaces snapshots on action retries without retaining arguments from an older attempt | `suite::workflow_metadata::replaces_snapshots_on_action_retries_without_retaining_arguments_from_an_older_attempt` |  |
| does not claim that handle ran when before settled the step | `suite::workflow_metadata::does_not_claim_that_handle_ran_when_before_settled_the_step` |  |
| records registered typed payloads without changing the action values | `suite::workflow_metadata::records_structured_payloads_without_changing_the_action_values` |  |
| rejects a snapshot after lease expiry or replacement without changing the newer snapshot | `suite::workflow_metadata::rejects_a_snapshot_after_lease_expiry_or_replacement_without_changing_the_newer_snapshot` |  |
| keeps non-JSON defaults executable while explicitly marking their argument unavailable | `suite::workflow_metadata::keeps_a_step_with_an_unsupplied_optional_input_executable_and_records_only_what_was_supplied` |  |

### brunocfalcao/scarlett/tests/Feature/ConsumerReadinessTest.php (14)

| PHP test | Rust test | Note |
| --- | --- | --- |
| keeps a scheduled root dormant until due and immediately releases its known children | `suite::consumer_readiness::keeps_a_scheduled_root_dormant_until_due_and_immediately_releases_its_known_children` |  |
| waits for both prerequisites and a scheduled time and never delays work already due | `suite::consumer_readiness::waits_for_both_prerequisites_and_a_scheduled_time_and_never_delays_work_already_due` |  |
| snapshots individual execution limits for dispatch retry heartbeat and crash recovery | `suite::consumer_readiness::snapshots_individual_execution_limits_for_dispatch_retry_heartbeat_and_crash_recovery` |  |
| rejects invalid execution options before storing any workflow | `suite::consumer_readiness::rejects_invalid_execution_options_before_storing_any_workflow` |  |
| revokes an entire workflow including running work without invoking its failure branches | `suite::consumer_readiness::revokes_an_entire_workflow_including_running_work_without_invoking_its_failure_branches` |  |
| injects attempt context into typed signatures and fences transactional consumer writes | `suite::consumer_readiness::hands_the_attempt_context_to_construction_and_action_and_fences_transactional_consumer_writes` |  |
| rolls back a guarded write on exception and refuses an expired lease | `suite::consumer_readiness::rolls_back_a_guarded_write_on_exception_and_refuses_an_expired_lease` |  |
| finds workflows by explicit subject and deletes only selected settled history | `suite::consumer_readiness::finds_workflows_by_explicit_subject_and_deletes_only_selected_settled_history` |  |
| uses the individual retry budget to permit a final attempt fallback | `suite::consumer_readiness::uses_the_individual_retry_budget_to_permit_a_final_attempt_fallback` |  |
| honours a separate verification budget without repeating the business action | `suite::consumer_readiness::honours_a_separate_verification_budget_without_repeating_the_business_action` |  |
| activates durable failure handling after an expired final attempt without reconstructing the failed step | `suite::consumer_readiness::activates_durable_failure_handling_after_an_expired_final_attempt_without_reconstructing_the_failed_step` |  |
| requires explicit permission to revoke an individual running step | `suite::consumer_readiness::requires_explicit_permission_to_revoke_an_individual_running_step` |  |
| does not allow consumer input to impersonate the execution context | `suite::consumer_readiness::does_not_allow_consumer_input_to_impersonate_the_execution_context` |  |
| rejects incomplete subjects and non-json metadata before admission | `suite::consumer_readiness::rejects_incomplete_subjects_and_non_json_metadata_before_admission` |  |

### brunocfalcao/scarlett/tests/Feature/PackageMigrationsTest.php (3)

| PHP test | Rust test | Note |
| --- | --- | --- |
| loads all package migrations through the provider and makes repeated migrate a no-op | `suite::package_migrations::loads_the_package_migration_through_the_provider_and_makes_repeated_migrate_a_no_op` |  |
| upgrades and rolls back the additive schema without losing existing workflows | `suite::package_migrations::runs_a_step_stored_without_an_execution_snapshot_on_the_configured_defaults` | The crate ships forward-only migrations; there is no rollback or upgrade path to exercise. The old-row half is kept. |
| adds query indexes on fresh installs and preserves data through upgrade repeat and rollback | `suite::package_migrations::adds_query_indexes_on_fresh_installs_and_finds_slots_of_very_long_subject_identifiers` | The crate ships forward-only migrations; there is no rollback or upgrade path to exercise. |

### brunocfalcao/scarlett/tests/Collision/ConnectionReleaseTest.php (13)

| PHP test | Rust test | Note |
| --- | --- | --- |
| releases an open connection without losing committed data and reconnects on demand | `collision::connection_release::returns_the_connection_to_the_pool_without_losing_committed_data` |  |
| leaves disabled connection handling and other named connections untouched | `collision::connection_release::returns_the_connection_to_the_pool_without_losing_committed_data` | Not applicable: PDO handle mechanics; connections are pooled here. Behaviour covered by the listed test. |
| preserves nested transactions and their after-commit callbacks | `collision::connection_release::preserves_nested_transactions_and_their_after_commit_callbacks` |  |
| does not disconnect a transaction opened directly through PDO | `collision::connection_release::preserves_nested_transactions_and_their_after_commit_callbacks` | Not applicable: PDO handle mechanics; connections are pooled here. Behaviour covered by the listed test. |
| preserves transactions on secondary PDO handles | `collision::connection_release::preserves_nested_transactions_and_their_after_commit_callbacks` | Not applicable: PDO handle mechanics; connections are pooled here. Behaviour covered by the listed test. |
| skips a connection configured for persistent PDO without changing its handle | `collision::connection_release::returns_the_connection_to_the_pool_without_losing_committed_data` | Not applicable: PDO handle mechanics; connections are pooled here. Behaviour covered by the listed test. |
| releases around actions and verification while preserving guarded writes and sequential progression | `collision::connection_release::holds_no_connection_around_actions_and_verification_while_preserving_guarded_writes_and_sequential_progression` |  |
| releases around durable failure handling without losing failure reasons or guarded writes | `collision::connection_release::holds_no_connection_around_durable_failure_handling_without_losing_failure_reasons_or_guarded_writes` |  |
| allows explicit release after input preparation and retains cancellation protection | `collision::connection_release::retains_cancellation_protection_between_input_preparation_and_the_action` |  |
| reconnects for verification retries without repeating a completed action | `collision::connection_release::verifies_again_without_repeating_a_completed_action` |  |
| preserves shared quota waits separately from bounded retries after reconnecting | `collision::connection_release::preserves_shared_quota_waits_separately_from_bounded_retries` |  |
| preserves nested runtime backup results and successor barriers after reconnecting | `collision::connection_release::preserves_nested_runtime_backup_results_and_successor_barriers` |  |
| keeps rollback and after-commit cancellation intact inside a guarded write | `collision::connection_release::keeps_rollback_and_after_commit_cancellation_intact_inside_a_guarded_write` |  |

### brunocfalcao/scarlett/tests/Collision/QueueTest.php (9)

| PHP test | Rust test | Note |
| --- | --- | --- |
| round trips a mapped result through a real database queue and independent worker | `collision::queue::round_trips_a_structured_result_through_a_real_database_queue_and_independent_worker` |  |
| keeps delayed jobs in the real queue until due and preserves primitive timeout routing | `collision::queue::keeps_delayed_jobs_in_the_real_queue_until_due_and_preserves_primitive_timeout_routing` |  |
| releases an early delivery and executes its later transport attempt without recovery | `collision::queue::releases_an_early_delivery_and_executes_its_later_transport_attempt_without_recovery` |  |
| fails unexpected transport errors without a cache and retains recoverable engine intent | `collision::queue::fails_unexpected_transport_errors_and_retains_recoverable_engine_intent` |  |
| fails timed out transport work without relying on a cache counter | `collision::queue::cuts_off_timed_out_transport_work_and_leaves_the_attempt_to_recovery` |  |
| delivers terminal failure hooks through an independent database queue worker | `collision::queue::delivers_terminal_failure_hooks_through_an_independent_database_queue_worker` |  |
| recovers terminal failure effects after real action or handler worker timeouts | `collision::queue::recovers_terminal_failure_effects_after_a_real_action_worker_timeout`<br>`collision::queue::recovers_terminal_failure_effects_after_a_real_handler_worker_timeout` |  |
| executes nested runtime backups and parent verification through an independent queue worker | `collision::queue::executes_nested_runtime_backups_and_parent_verification_through_an_independent_queue_worker` |  |
| round-trips BackedEnum and ModelReference payloads through an independent queue worker | `collision::queue::round_trips_enum_and_record_reference_payloads_through_an_independent_queue_worker` |  |

### brunocfalcao/scarlett/tests/Collision/RetentionTest.php (2)

| PHP test | Rust test | Note |
| --- | --- | --- |
| protects newly committed failure handlers inside an older transaction snapshot | `collision::retention::protects_newly_committed_failure_handlers_from_an_archive_inside_an_older_transaction_snapshot`<br>`collision::retention::protects_newly_committed_failure_handlers_from_a_purge_inside_an_older_transaction_snapshot` |  |
| serializes overlapping retention commands and counts each eligible workflow once | `collision::retention::serializes_overlapping_archive_commands_and_counts_each_eligible_workflow_once`<br>`collision::retention::serializes_overlapping_purge_commands_and_counts_each_eligible_workflow_once` |  |

### brunocfalcao/scarlett/tests/Collision/TransactionSnapshotTest.php (4)

| PHP test | Rust test | Note |
| --- | --- | --- |
| uses current sibling outcomes to advance a join or cascade inside a consumer transaction | `collision::transaction_snapshot::uses_current_sibling_outcomes_to_advance_a_cascade_inside_a_consumer_transaction`<br>`collision::transaction_snapshot::uses_current_sibling_outcomes_to_advance_a_join_inside_a_consumer_transaction` |  |
| uses current failure hook outcomes for parent admission and workflow settlement | `collision::transaction_snapshot::uses_current_failure_hook_outcomes_for_parent_admission_and_workflow_settlement` |  |
| preserves a concurrently completed step when cancelling from a consumer transaction | `collision::transaction_snapshot::preserves_a_concurrently_completed_step_when_cancelling_from_a_consumer_transaction` |  |
| archives settled work after a failure hook completes in another connection | `collision::transaction_snapshot::archives_settled_work_after_a_failure_hook_completes_in_another_connection` |  |

### brunocfalcao/scarlett/tests/Collision/QueueRedisTest.php (3)

| PHP test | Rust test | Note |
| --- | --- | --- |
| executes nested runtime plans, mapped payloads, and BackedEnums over real Redis queue workers | `collision::queue_redis::executes_nested_runtime_plans_structured_payloads_and_enums_over_three_real_redis_queue_workers`<br>`collision::queue_redis::executes_nested_runtime_plans_structured_payloads_and_enums_over_one_concurrent_redis_queue_worker` |  |
| holds throttled Redis jobs until due without spending retries | `collision::queue_redis::holds_throttled_redis_jobs_until_due_without_spending_retries` |  |
| recovers terminal failure effects after Redis worker timeout SIGKILL | `collision::queue_redis::recovers_terminal_failure_effects_after_a_redis_worker_timeout` |  |

### brunocfalcao/scarlett/tests/Collision/OwnershipTest.php (7)

| PHP test | Rust test | Note |
| --- | --- | --- |
| admits exactly one of two concurrent workers for the same attempt | `collision::ownership::admits_exactly_one_of_two_concurrent_workers_for_the_same_attempt` |  |
| serializes cancellation against a worker start | `collision::ownership::serializes_cancellation_against_a_worker_start` |  |
| releases a parallel successor only once under simultaneous completion | `collision::ownership::releases_a_parallel_successor_only_once_under_simultaneous_completion` |  |
| rejects an expired worker while recovery creates a fresh attempt | `collision::ownership::rejects_an_expired_worker_while_recovery_creates_a_fresh_attempt` |  |
| serializes admission against cooldown without partially starting a held workflow | `collision::ownership::serializes_admission_against_cooldown_without_partially_starting_a_held_workflow` |  |
| serializes consumer database writes with workflow revocation and rejects every later write | `collision::ownership::serializes_consumer_database_writes_with_workflow_revocation_and_rejects_every_later_write` |  |
| fences conflicting admission while creating a workflow | `collision::ownership::fences_conflicting_admission_while_creating_a_workflow` |  |

### brunocfalcao/scarlett/tests/Collision/CurrentWorkflowsTest.php (1)

| PHP test | Rust test | Note |
| --- | --- | --- |
| reads exact subject and slot identities in one query despite database collation equivalence | `collision::current_workflows::reads_exact_subject_and_slot_identities_in_one_query_despite_database_collation_equivalence` |  |

### brunocfalcao/scarlett/tests/Collision/SubjectDeletionTest.php (5)

| PHP test | Rust test | Note |
| --- | --- | --- |
| serializes deletion and a guarded consumer write with optional rollback veto | `collision::subject_deletion::serializes_deletion_and_a_guarded_consumer_write`<br>`collision::subject_deletion::serializes_a_vetoed_deletion_and_a_guarded_consumer_write` |  |
| stabilizes a related subjects running-state veto against a simultaneous worker claim | `collision::subject_deletion::stabilizes_a_related_subjects_running_state_veto_against_a_simultaneous_worker_claim` |  |
| serializes subject deletion with independent admission and consumer existence checks | `collision::subject_deletion::serializes_subject_deletion_with_independent_admission_and_consumer_existence_checks` |  |
| deletes exact subject identities despite case and trailing-space insensitive database comparisons | `collision::subject_deletion::deletes_exact_subject_identities_despite_case_and_trailing_space_insensitive_database_comparisons` |  |
| deletes current history even when the outer transaction predates admission or completion | `collision::subject_deletion::deletes_current_history_even_when_the_outer_transaction_predates_admission_or_completion` |  |

### brunocfalcao/scarlett/tests/Collision/ScaleAndChaosCollisionTest.php (5)

| PHP test | Rust test | Note |
| --- | --- | --- |
| serializes a 10-way concurrent SubjectSlot replace stampede across 10 worker processes | `collision::scale_and_chaos::serializes_a_10_way_concurrent_subject_slot_replace_stampede_across_10_connections` |  |
| releases a 12-way parallel barrier exactly once under 12-worker simultaneous finish contention | `collision::scale_and_chaos::releases_a_12_way_parallel_barrier_exactly_once_under_12_connection_simultaneous_finish_contention` |  |
| handles 2,000-workflow scale for currentForSubjects, selective recovery, batched retention, and throttle pruning | `collision::scale_and_chaos::handles_2000_workflow_scale_for_current_for_subjects_selective_recovery_batched_retention_and_throttle_pruning` |  |
| survives multi-worker Redis chaos with ConnectionRelease, cooldown pulses, slot replacements, and subject deletions | `collision::scale_and_chaos::survives_multi_worker_redis_chaos_with_cooldown_pulses_slot_replacements_and_subject_deletions` |  |
| drains 200 sequential and fan-out steps inside one continuous Redis worker without memory bloat or errors | `collision::scale_and_chaos::drains_200_sequential_and_fan_out_steps_inside_one_continuous_redis_worker_without_errors` |  |

### brunocfalcao/scarlett/tests/Collision/ConsumerLifecycleTest.php (4)

| PHP test | Rust test | Note |
| --- | --- | --- |
| serializes competing replacements for the same slot without consumer retries | `collision::consumer_lifecycle::serializes_competing_replacements_for_the_same_slot_without_consumer_retries` |  |
| serializes first admission of a subject slot | `collision::consumer_lifecycle::serializes_first_admission_of_a_subject_slot` |  |
| keeps workflow-before-consumer lock ordering when replacing against a guarded writer | `collision::consumer_lifecycle::keeps_workflow_before_consumer_lock_ordering_when_a_replacement_goes_through`<br>`collision::consumer_lifecycle::keeps_workflow_before_consumer_lock_ordering_when_a_replacement_is_vetoed` |  |
| claims a failure hook only once under duplicate worker delivery and fences an expired handler | `collision::consumer_lifecycle::claims_a_failure_hook_only_once_under_duplicate_worker_delivery_and_fences_an_expired_handler` |  |

### brunocfalcao/scarlett/tests/Collision/RuntimeChildrenTest.php (3)

| PHP test | Rust test | Note |
| --- | --- | --- |
| admits one runtime plan when duplicate current attempts race | `collision::runtime_children::admits_one_runtime_plan_when_duplicate_current_attempts_race_round_1`<br>`collision::runtime_children::admits_one_runtime_plan_when_duplicate_current_attempts_race_round_2`<br>`collision::runtime_children::admits_one_runtime_plan_when_duplicate_current_attempts_race_round_3` |  |
| fences runtime admission against workflow revocation | `collision::runtime_children::fences_runtime_admission_against_workflow_revocation_round_1`<br>`collision::runtime_children::fences_runtime_admission_against_workflow_revocation_round_2`<br>`collision::runtime_children::fences_runtime_admission_against_workflow_revocation_round_3` |  |
| rejects an expired plan while recovery admits the replacement attempt | `collision::runtime_children::rejects_an_expired_plan_while_recovery_admits_the_replacement_attempt_round_1`<br>`collision::runtime_children::rejects_an_expired_plan_while_recovery_admits_the_replacement_attempt_round_2`<br>`collision::runtime_children::rejects_an_expired_plan_while_recovery_admits_the_replacement_attempt_round_3` |  |

### brunocfalcao/scarlett/tests/Collision/MigrationsTest.php (4)

| PHP test | Rust test | Note |
| --- | --- | --- |
| upgrades an existing installation and leaves repeated migrations and workflow data untouched | `collision::migrations::leaves_repeated_migrations_and_committed_workflow_data_untouched` |  |
| keeps case accent and trailing-space keys distinct | `collision::migrations::keeps_case_accent_and_trailing_space_keys_distinct` |  |
| stores future scheduled dates beyond 2038 | `collision::migrations::stores_future_scheduled_dates_beyond_2038` |  |
| preserves incompatible records when rolling back database-specific storage changes | `collision::migrations::preserves_exact_keys_and_far_future_dates_across_repeated_migrations` | The crate ships forward-only migrations; there is no rollback or upgrade path to exercise. |

### brunocfalcao/scarlett/tests/Collision/ParentChildTest.php (5)

| PHP test | Rust test | Note |
| --- | --- | --- |
| settles nested parents once when the last leaves finish concurrently | `collision::parent_child::settles_nested_parents_once_when_the_last_leaves_finish_concurrently_round_1`<br>`collision::parent_child::settles_nested_parents_once_when_the_last_leaves_finish_concurrently_round_2`<br>`collision::parent_child::settles_nested_parents_once_when_the_last_leaves_finish_concurrently_round_3` |  |
| admits ancestor recovery once when the last parallel child rescues finish concurrently | `collision::parent_child::admits_ancestor_recovery_once_when_the_last_parallel_child_rescues_finish_concurrently_round_1`<br>`collision::parent_child::admits_ancestor_recovery_once_when_the_last_parallel_child_rescues_finish_concurrently_round_2`<br>`collision::parent_child::admits_ancestor_recovery_once_when_the_last_parallel_child_rescues_finish_concurrently_round_3` |  |
| never completes the parent when a last-child failure races another child completion | `collision::parent_child::never_completes_the_parent_when_a_last_child_failure_races_another_child_completion_round_1`<br>`collision::parent_child::never_completes_the_parent_when_a_last_child_failure_races_another_child_completion_round_2`<br>`collision::parent_child::never_completes_the_parent_when_a_last_child_failure_races_another_child_completion_round_3` |  |
| revokes the whole nested tree while its last child tries to finish | `collision::parent_child::revokes_the_whole_nested_tree_while_its_last_child_tries_to_finish_round_1`<br>`collision::parent_child::revokes_the_whole_nested_tree_while_its_last_child_tries_to_finish_round_2`<br>`collision::parent_child::revokes_the_whole_nested_tree_while_its_last_child_tries_to_finish_round_3` |  |
| keeps ancestors waiting while recovery replaces an expired child attempt | `collision::parent_child::keeps_ancestors_waiting_while_recovery_replaces_an_expired_child_attempt_round_1`<br>`collision::parent_child::keeps_ancestors_waiting_while_recovery_replaces_an_expired_child_attempt_round_2`<br>`collision::parent_child::keeps_ancestors_waiting_while_recovery_replaces_an_expired_child_attempt_round_3` |  |

### brunocfalcao/scarlett/tests/Collision/AdmissionTransactionsTest.php (2)

| PHP test | Rust test | Note |
| --- | --- | --- |
| orders atomic writes and follow-up admission before deletion without retrying a deadlock | `collision::admission_transactions::orders_a_consumer_write_and_follow_up_admission_ahead_of_a_later_deletion`<br>`collision::admission_transactions::orders_a_consumer_write_and_follow_up_admission_behind_a_deletion_that_came_first`<br>`collision::admission_transactions::orders_a_failure_hook_write_and_follow_up_admission_ahead_of_a_later_deletion`<br>`collision::admission_transactions::orders_a_failure_hook_write_and_follow_up_admission_behind_a_deletion_that_came_first`<br>`collision::admission_transactions::orders_a_step_write_and_follow_up_admission_ahead_of_a_later_deletion`<br>`collision::admission_transactions::orders_a_step_write_and_follow_up_admission_behind_a_deletion_that_came_first` |  |
| rejects cancelled action or failure ownership inside an older outer transaction snapshot | `collision::admission_transactions::rejects_cancelled_action_ownership_inside_an_older_outer_transaction_snapshot`<br>`collision::admission_transactions::rejects_cancelled_failure_ownership_inside_an_older_outer_transaction_snapshot` |  |

### scarlett.test/tests/Unit/StressSoakEnvironmentTest.php (2)

| PHP test | Rust test | Note |
| --- | --- | --- |
| uses isolated stress service defaults when no test overrides are configured | `host::unit_stress_soak_environment::uses_isolated_stress_service_defaults_when_no_test_overrides_are_configured` |  |
| applies dedicated MySQL and Redis overrides to stress service settings | `host::unit_stress_soak_environment::applies_dedicated_database_and_redis_overrides_to_stress_service_settings` |  |

### scarlett.test/tests/Integration/DispatcherParityE2ETest.php (5)

| PHP test | Rust test | Note |
| --- | --- | --- |
| consumes duplicate and already-settled queue jobs harmlessly in real queue:work | `host::integration_dispatcher_parity::consumes_duplicate_and_already_settled_queue_jobs_harmlessly_in_real_queue_work` |  |
| acknowledges late duplicate deliveries for every terminal state without replay or new failure effects | `host::integration_dispatcher_parity::acknowledges_late_duplicate_deliveries_for_a_cancelled_step_without_replay_or_new_failure_effects`<br>`host::integration_dispatcher_parity::acknowledges_late_duplicate_deliveries_for_a_completed_step_without_replay_or_new_failure_effects`<br>`host::integration_dispatcher_parity::acknowledges_late_duplicate_deliveries_for_a_failed_step_without_replay_or_new_failure_effects`<br>`host::integration_dispatcher_parity::acknowledges_late_duplicate_deliveries_for_a_skipped_step_without_replay_or_new_failure_effects`<br>`host::integration_dispatcher_parity::acknowledges_late_duplicate_deliveries_for_a_stopped_step_without_replay_or_new_failure_effects` |  |
| completes workflows combining before()->skip() and onException()->complete() across real queue:work | `host::integration_dispatcher_parity::completes_workflows_combining_before_skip_and_on_exception_complete_across_real_queue_work` |  |
| keeps already-running multi-stage runtime-child workflows moving under cooldown while new work stays held in real queue:work | `host::integration_dispatcher_parity::keeps_already_running_multi_stage_runtime_child_workflows_moving_under_cooldown_while_new_work_stays_held_in_real_queue_work` |  |
| preserves falsy scalar and empty array FromResult values across parallel stages in real queue:work | `host::integration_dispatcher_parity::preserves_falsy_scalar_and_empty_array_from_result_values_across_parallel_stages_in_real_queue_work` |  |

### scarlett.test/tests/Integration/WorkerTest.php (3)

| PHP test | Rust test | Note |
| --- | --- | --- |
| executes the HTTP-created workflow in a separate queue worker with typed results intact | `host::integration_worker::executes_the_http_created_workflow_in_a_separate_queue_worker_with_typed_results_intact` |  |
| restores isolated worker state and removes temporary files when the callback fails | `host::integration_worker::removes_the_isolated_database_and_the_step_log_when_the_test_body_fails` | Each test owns its database, so the state to restore is the database and the step log. |
| sends isolated worker errors to stderr without changing the host log | `host::integration_worker::sends_isolated_worker_errors_to_stderr_without_changing_the_host_log` |  |

### brunocfalcao/scarlett/tests/Collision/RecoveryAndCooldownTest.php (4)

| PHP test | Rust test | Note |
| --- | --- | --- |
| renews one expired action attempt when two recovery commands race | `collision::recovery_and_cooldown::renews_one_expired_action_attempt_when_two_recovery_commands_race` |  |
| preserves one delivery intent when two recovery commands race on a stale queued delivery | `collision::recovery_and_cooldown::preserves_one_delivery_intent_when_two_recovery_commands_race_on_a_stale_queued_delivery` |  |
| serializes reopen against concurrent admission during cooldown without leaving partial held workflows | `collision::recovery_and_cooldown::serializes_reopen_against_concurrent_admission_during_cooldown_without_leaving_partial_held_workflows` |  |
| preserves one failure handler attempt when two recovery commands race | `collision::recovery_and_cooldown::preserves_one_failure_handler_attempt_when_two_recovery_commands_race_on_a_lost_handler_delivery`<br>`collision::recovery_and_cooldown::preserves_one_failure_handler_attempt_when_two_recovery_commands_race_on_an_expired_handler` |  |

### scarlett.test/tests/Integration/StressSoakE2ETest.php (2)

| PHP test | Rust test | Note |
| --- | --- | --- |
| completes a high-fan-out multi-worker scarlett:stress run across 4 parallel queue workers | `host::integration_stress_soak::completes_a_high_fan_out_multi_worker_scarlett_stress_run_across_4_parallel_queue_workers` |  |
| drives mixed business lifecycles across 4 real Redis workers on an isolated MySQL InnoDB database | `host::integration_stress_soak::drives_mixed_business_lifecycles_across_4_real_redis_workers_on_an_isolated_postgresql_database` |  |

### scarlett.test/tests/Unit/ExampleTest.php (3)

| PHP test | Rust test | Note |
| --- | --- | --- |
| preserves zero and large subtotals through the synthetic quote payload contract | `host::unit_example::preserves_a_zero_subtotal_through_the_synthetic_quote_payload_contract`<br>`host::unit_example::preserves_the_largest_subtotal_through_the_synthetic_quote_payload_contract` |  |
| rejects malformed payloads and unsupported objects in QuoteMapper | `host::unit_example::rejects_a_null_quote_payload`<br>`host::unit_example::rejects_a_quote_payload_with_a_bool_subtotal`<br>`host::unit_example::rejects_a_quote_payload_with_a_float_subtotal`<br>`host::unit_example::rejects_a_quote_payload_with_a_missing_subtotal`<br>`host::unit_example::rejects_a_quote_payload_with_a_string_subtotal`<br>`host::unit_example::rejects_a_scalar_quote_payload` |  |
| rejects non-Quote objects passed to QuoteMapper::encode | `host::unit_example::rejects_objects_of_another_shape_as_quote_payloads` |  |

### scarlett.test/tests/Integration/StressInterruptionTest.php (1)

| PHP test | Rust test | Note |
| --- | --- | --- |
| cleans the disposable stress database after termination | `host::integration_stress_interruption::cleans_the_disposable_stress_database_after_termination` |  |

### scarlett.test/tests/Integration/LifecycleWorkerTest.php (6)

| PHP test | Rust test | Note |
| --- | --- | --- |
| executes action retries and verification retries through real queue:work without replaying the action | `host::integration_lifecycle_worker::executes_action_retries_and_verification_retries_through_real_queue_work_without_replaying_the_action` |  |
| honours throttle deadlines without executing early or spending retries | `host::integration_lifecycle_worker::honours_a_before_throttle_explicit_delay_without_executing_early_or_spending_retries`<br>`host::integration_lifecycle_worker::honours_a_before_throttle_minimum_delay_without_executing_early_or_spending_retries`<br>`host::integration_lifecycle_worker::honours_an_exception_throttle_explicit_delay_without_executing_early_or_spending_retries`<br>`host::integration_lifecycle_worker::honours_an_exception_throttle_minimum_delay_without_executing_early_or_spending_retries` |  |
| drains child failures, rescues, downstream cancellation and child-before-parent durable hooks in real workers | `host::integration_lifecycle_worker::drains_child_failures_rescues_downstream_cancellation_and_child_before_parent_durable_hooks_in_real_workers` |  |
| expands runtime Decision::children with FromResult and passes parent result downstream in queue:work | `host::integration_lifecycle_worker::expands_runtime_children_with_from_result_and_passes_the_parent_result_downstream_in_queue_work` |  |
| recovers expired running executions via artisan scarlett:recover and completes them in queue:work | `host::integration_lifecycle_worker::recovers_expired_running_executions_via_scarlett_recover_and_completes_them_in_queue_work` |  |
| replaces subject slots, deletes subjects, and archives/purges settled workflows around queue:work | `host::integration_lifecycle_worker::replaces_subject_slots_deletes_subjects_and_archives_and_purges_settled_workflows_around_queue_work` |  |

### scarlett.test/tests/Feature/ExampleTest.php (1)

| PHP test | Rust test | Note |
| --- | --- | --- |
| returns host status on the home route | `host::feature_example::returns_host_status_on_the_home_route` |  |

### scarlett.test/tests/Feature/WorkflowTest.php (13)

| PHP test | Rust test | Note |
| --- | --- | --- |
| computes a synthetic quote through parallel adjustments and a late typed join | `host::feature_workflow::computes_a_synthetic_quote_through_parallel_adjustments_and_a_late_typed_join` |  |
| retains configured integer truncation for uneven adjustments | `host::feature_workflow::retains_configured_integer_truncation_for_uneven_adjustments` |  |
| uses the configured rates for validation and workflow output | `host::feature_workflow::uses_the_configured_rates_for_validation_and_workflow_output` |  |
| rejects final total overflow when each adjustment product still fits | `host::feature_workflow::rejects_final_total_overflow_when_each_adjustment_product_still_fits` |  |
| validates example input and exposes the exact queued workflow | `host::feature_workflow::validates_example_input_and_exposes_the_exact_queued_workflow` |  |
| rejects subtotals outside integer calculation capacity before admission | `host::feature_workflow::rejects_subtotals_outside_integer_calculation_capacity_before_admission` |  |
| rejects missing and negative subtotals and unknown workflow identities | `host::feature_workflow::rejects_missing_and_negative_subtotals_and_unknown_workflow_identities` |  |
| rejects JSON boolean subtotals while accepting integer values | `host::feature_workflow::rejects_json_boolean_subtotals_while_accepting_integer_values` |  |
| returns not found before querying non-UUID workflow identities | `host::feature_workflow::returns_not_found_before_querying_non_uuid_workflow_identities` |  |
| exposes persisted failure reasons and lifecycle timestamps for local diagnosis | `host::feature_workflow::exposes_persisted_failure_reasons_and_lifecycle_timestamps_for_local_diagnosis` |  |
| holds HTTP-admitted workflows during cooldown until reopen releases them | `host::feature_workflow::holds_http_admitted_workflows_during_cooldown_until_reopen_releases_them` |  |
| rejects invalid configured basis point rates with a clear exception | `host::feature_workflow::rejects_a_boolean_configured_tax_rate_with_a_clear_exception`<br>`host::feature_workflow::rejects_a_float_configured_shipping_rate_with_a_clear_exception`<br>`host::feature_workflow::rejects_a_negative_configured_shipping_rate_with_a_clear_exception`<br>`host::feature_workflow::rejects_a_negative_configured_tax_rate_with_a_clear_exception`<br>`host::feature_workflow::rejects_a_null_configured_shipping_rate_with_a_clear_exception`<br>`host::feature_workflow::rejects_a_string_configured_tax_rate_with_a_clear_exception` |  |
| returns null instead of a type error when a step has_result is true but result is null | `host::feature_workflow::returns_null_instead_of_a_type_error_when_a_step_has_result_is_true_but_result_is_null` |  |

### scarlett.test/tests/Feature/StressConcurrencyTest.php (1)

| PHP test | Rust test | Note |
| --- | --- | --- |
| retains idle workers while the root has not yet released its children | `host::feature_stress_concurrency::retains_four_idle_workers_while_the_root_has_not_yet_released_its_children`<br>`host::feature_stress_concurrency::retains_the_single_idle_worker_while_the_root_has_not_yet_released_its_children` |  |

### scarlett.test/tests/Feature/StressCommandTest.php (14)

| PHP test | Rust test | Note |
| --- | --- | --- |
| runs an isolated stress workload without changing the host database | `host::feature_stress_command::runs_an_isolated_stress_workload_without_changing_the_host_database` |  |
| isolates stress workers from ambient database URLs and queue routing | `host::feature_stress_command::isolates_stress_workers_from_ambient_database_urls_and_queue_routing` |  |
| keeps every configured worker alive while a workflow tree expands | `host::feature_stress_command::keeps_every_configured_worker_alive_while_a_workflow_tree_expands` |  |
| rejects non-positive stress timing options | `host::feature_stress_command::rejects_non_positive_stress_timing_options` |  |
| rejects invalid stress workload dimensions | `host::feature_stress_command::rejects_a_stress_workload_of_negative_depth`<br>`host::feature_stress_command::rejects_a_stress_workload_of_zero_width`<br>`host::feature_stress_command::rejects_a_stress_workload_of_zero_workers`<br>`host::feature_stress_command::rejects_a_stress_workload_of_zero_workflows`<br>`host::feature_stress_command::rejects_a_stress_workload_whose_workflow_count_is_not_an_integer` |  |
| rejects stress workload dimensions whose step count overflows integer capacity before starting | `host::feature_stress_command::rejects_stress_workload_dimensions_whose_step_count_overflows_integer_capacity_before_starting` |  |
| rejects invalid configured stress timing values | `host::feature_stress_command::rejects_an_invalid_configured_stress_timeout`<br>`host::feature_stress_command::rejects_an_invalid_configured_stress_busy_timeout` |  |
| allows valid timing options to override invalid configured timing values | `host::feature_stress_command::allows_valid_timing_options_to_override_invalid_configured_timing_values` |  |
| refuses to start isolated workers when the host configuration is cached | `host::feature_stress_command::refuses_to_start_isolated_workers_when_the_host_program_is_missing` |  |
| reports execution throughput separately from setup time | `host::feature_stress_command::reports_execution_throughput_separately_from_setup_time` |  |
| fails a stress run when a queue failure remains despite completed workflows | `host::feature_stress_command::fails_a_stress_run_when_a_queue_failure_remains_despite_completed_workflows` |  |
| reports an incomplete step result instead of raising a decoder type error | `host::feature_stress_command::reports_an_incomplete_step_result_instead_of_raising_a_decoder_type_error` |  |
| reports a missing workflow during stress verification | `host::feature_stress_command::reports_a_missing_workflow_during_stress_verification` |  |
| reports an incomplete workflow graph during stress verification | `host::feature_stress_command::reports_an_incomplete_workflow_graph_during_stress_verification` |  |

### scarlett.test/tests/Feature/StressVerificationTest.php (4)

| PHP test | Rust test | Note |
| --- | --- | --- |
| verifies more than one workflow page without loading every workflow at once | `host::feature_stress_verification::verifies_more_than_one_workflow_page_without_loading_every_workflow_at_once` |  |
| fails fast with worker index and exit details when a worker crashes | `host::feature_stress_verification::fails_fast_with_worker_index_and_exit_details_when_a_worker_crashes` |  |
| accepts only requested termination after workflows complete | `host::feature_stress_verification::accepts_a_requested_termination_after_workflows_complete`<br>`host::feature_stress_verification::rejects_a_worker_that_crashed_after_workflows_complete`<br>`host::feature_stress_verification::rejects_a_worker_whose_shutdown_fails_after_workflows_complete` |  |
| explicitly disables PAO and isolates database and queue settings in stress worker environments | `host::feature_stress_verification::isolates_database_and_queue_settings_in_stress_worker_environments` |  |
