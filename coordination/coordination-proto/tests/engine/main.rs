//! The engine by hand-fed inputs: the rules, The engine, and the
//! entity rows. Tests are named by behaviour; this map names, for
//! each rule, the tests that check it. contract.rs checks O2, O5 and T1 to T3, T6
//! and T10 over generated schedules of the messaging contract.
//!
//! - O1: `owner::the_owner_checks_the_source_and_its_own_record`,
//!   `owner::a_create_for_a_held_task_from_another_author_is_answered_unknown_and_counted`,
//!   `owner::a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted`,
//!   `owner::a_repeated_create_for_a_held_task_is_answered_after_the_entity_expired`.
//! - O2: `owner::every_copy_of_a_create_is_answered_with_the_current_status_and_offered_once`,
//!   `owner::a_repeated_create_for_a_held_task_is_answered_after_the_entity_expired`.
//! - O3: `owner::a_task_reaches_its_owner_and_its_end_reaches_the_author`,
//!   `owner::every_copy_of_a_create_is_answered_with_the_current_status_and_offered_once`,
//!   `owner::a_create_that_arrives_with_no_time_left_is_stored_done_expired_and_never_offered`,
//!   `owner::a_kind_the_owner_no_longer_accepts_is_stored_failed`,
//!   `owner::a_lifetime_under_a_millisecond_is_not_zero`.
//! - O4: `cancel::a_cancel_whose_source_is_not_the_author_is_dropped_and_counted`,
//!   `cancel::a_cancel_whose_owner_is_another_node_is_answered_unknown_and_counted`,
//!   `owner::a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted`.
//! - O5: `cancel::a_cancelled_pending_task_ends_cancelled_by_the_engine_and_is_never_offered`,
//!   `cancel::the_agent_is_told_once_of_a_cancel_on_a_running_task_however_many_copies_arrive`,
//!   `cancel::a_cancel_for_a_task_the_owner_holds_done_changes_nothing_and_is_answered_with_the_status`,
//!   `cancel::ending_as_cancelled_needs_a_request_and_a_requested_task_may_still_end_ok`.
//! - O6: `cancel::a_cancel_before_any_status_that_arrives_before_its_create_stores_the_task_cancelled`,
//!   `cancel::a_task_stored_from_a_cancel_is_kept_for_the_cancels_remaining_time_and_a_create_after_it_was_forgotten_is_offered`,
//!   `cancel::a_cancel_after_a_status_for_a_task_not_held_is_answered_unknown`,
//!   `cancel::a_cancel_before_any_status_that_reaches_a_restarted_owner_before_it_publishes_again_stops_the_task`,
//!   `cancel::a_cancel_that_arrives_after_the_owners_record_of_its_entity_expired_still_stops_the_task`.
//! - O7: `owner::the_owner_notifies_each_change_while_running_and_requests_done_once`,
//!   `owner::an_update_that_changes_nothing_sends_nothing`,
//!   `owner::a_pending_task_fails_at_the_owners_deadline_and_requests_done_once`,
//!   `prop::a_timer_sends_no_notification_and_no_request_but_the_done_of_a_task_it_failed`.
//! - O8: `owner::the_owner_forgets_after_retention_its_deadline_and_its_done_request`,
//!   `owner::a_task_reaches_its_owner_and_its_end_reaches_the_author`,
//!   `cancel::a_task_stored_from_a_cancel_is_kept_for_the_cancels_remaining_time_and_a_create_after_it_was_forgotten_is_offered`.
//! - O9: `owner::what_messaging_reports_about_an_author_changes_nothing_at_the_owner`.
//! - A1: `author::a_remote_creation_opens_its_channel_and_requests_the_create_once_with_the_lifetime_as_deadline`,
//!   `author::a_creation_never_fails_for_an_unreachable_owner_and_stays_pending`,
//!   `author::creation_checks_the_assignee_record`,
//!   `author::a_publish_a_creation_and_an_update_one_byte_over_fail_too_large`,
//!   `author::a_task_needs_a_record_of_its_assignee_from_a_subscription`.
//! - A2: `author::a_status_from_another_node_or_behind_is_not_applied`,
//!   `author::a_status_in_the_same_state_replaces_the_detail`,
//!   `owner::a_request_whose_channel_is_not_its_task_is_answered_unknown_and_counted`,
//!   `author::an_unknown_answer_makes_the_task_lost_and_a_later_status_reports_it_again`,
//!   `prop::duplicated_and_reordered_statuses_never_move_a_task_backwards`.
//! - A3: `author::the_author_answers_a_done_request_with_a_receipt_and_unknown_when_not_held`.
//! - A4: `cancel::a_cancel_is_one_request_marked_before_a_status_and_never_repeated`,
//!   `cancel::a_cancel_waits_as_long_as_the_create_can_still_arrive`,
//!   `cancel::a_cancel_fails_at_the_caller_for_a_task_it_did_not_author_or_that_ended`,
//!   `cancel::a_lost_task_can_be_cancelled`,
//!   `cancel::a_task_this_node_authored_and_owns_is_cancelled_here`.
//! - A5: `author::an_unknown_answer_makes_the_task_lost_and_a_later_status_reports_it_again`,
//!   `author::an_answer_with_no_payload_changes_nothing`,
//!   `cancel::a_cancel_after_a_status_for_a_task_not_held_is_answered_unknown`.
//! - A6: `author::a_create_that_times_out_without_any_status_makes_the_task_lost`,
//!   `author::a_create_that_times_out_after_a_status_changes_nothing`,
//!   `cancel::a_cancel_that_times_out_changes_nothing`.
//! - A7: `author::an_owner_unreachable_for_longer_than_the_grace_period_makes_the_task_lost`,
//!   `author::a_reachable_owner_that_never_answers_never_makes_the_task_lost`,
//!   `author::an_owner_that_comes_back_within_the_grace_period_does_not_make_the_task_lost`,
//!   `author::an_owner_unreachable_at_creation_starts_the_grace_period_at_creation`.
//! - A8: `author::a_restart_of_the_owner_makes_the_task_lost_by_either_notice`.
//! - A9: `author::lost_is_reported_once_per_transition`, `author::a_done_task_is_never_made_lost`,
//!   `author::a_lost_task_whose_create_still_waits_is_kept_until_the_create_ends`.
//! - A10: `author::the_author_forgets_and_closes_the_channel_once_retention_passed_and_its_requests_ended`,
//!   `author::a_lost_task_is_forgotten_60_s_after_it_was_lost_once_its_requests_ended`,
//!   `author::a_lost_task_whose_create_still_waits_is_kept_until_the_create_ends`.
//! - A11: `author::the_first_status_abandons_the_create_whichever_way_it_came`,
//!   `author::a_status_that_answers_the_create_abandons_nothing`,
//!   `author::an_abandoned_create_is_ended_and_a_late_result_of_it_changes_nothing`.
//! - E1: `prop::duplicated_and_reordered_versions_never_apply_an_older_one`.
//! - E3: `entities::a_record_expires_its_lifetime_after_it_arrived_by_the_receiving_nodes_clock`,
//!   `entities::an_expired_record_is_forgotten_and_taken_by_anyone`.
//! - E6: `entities::a_lower_id_takes_an_entity_and_the_other_publish_fails`.

mod author;
mod cancel;
mod common;
mod entities;
mod owner;
mod prop;
mod server;
