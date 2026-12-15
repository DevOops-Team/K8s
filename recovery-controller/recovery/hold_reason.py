"""Finite HOLD reason labels; raw errors and identifiers never become Prometheus labels."""
_CODES = {
    'existing_recovery_linked': 'existing_recovery_linked',
    'execution_generation_superseded': 'execution_generation_superseded',
    'another recovery holds job lock': 'recovery_lock_unresolved',
    'vpn_management_path_down': 'vpn_management_path_down',
    'vpn_execution_identity_missing': 'vpn_execution_identity_missing',
    'restart blocked by non-transient init failure': 'init_non_transient_failure',
    'HOLD': 'classifier_hold',
    'init configuration mismatch requires correction': 'config_mismatch',
    'init fencing registration missing; do not create it': 'registration_missing',
    'unclassified_job_failure': 'unclassified_job_failure',
    'ambiguous_job_failure': 'ambiguous_job_failure',
    'ckpt-init requires pod_uid and jobset_uid from the producer': 'init_identity_missing',
    'init failure is not transient; verify permissions and configuration before retry': 'init_non_transient_failure',
    'init transient hint must be a boolean; inspect failure details before retry': 'init_detail_invalid',
    'code 7 requires the failed checkpoint generation and step': 'checkpoint_identity_missing',
    'verified current init JobSet identity required': 'init_jobset_unverified',
    'failed checkpoint does not match verified restore baseline': 'restore_baseline_mismatch',
    'job identity unresolved': 'job_identity_unresolved',
    'job_identity_unresolved': 'job_identity_unresolved',
    'recovery authority changed': 'authority_changed',
    'unexpected fencing phase': 'unexpected_fencing_phase',
    'new owner violates relocation action': 'invalid_relocation_owner',
    'watchdog_missing_and_no_gpu_fault': 'watchdog_missing_and_no_gpu_fault',
    'invalid shared stop wait deadline': 'invalid_stop_deadline',
    'unknown_cluster': 'unknown_cluster',
    'collector_unhealthy': 'collector_unhealthy',
    'site_heartbeat_alive': 'site_heartbeat_alive',
    'site_heartbeat_unknown': 'site_heartbeat_unknown',
    'node_identity_unresolved': 'node_identity_unresolved',
    'observe_mode_cancel': 'observe_mode_cancel',
    'verified original JobSet URI/digest missing': 'original_jobset_missing',
    'submitted jobset.json URI and sha256 are required': 'original_jobset_missing',
    'complete placement for the old generation required for relocation': 'old_placement_incomplete',
    'waiting for complete placement for the old generation': 'old_placement_pending',
    'placement does not match the old generation, cluster or fault node': 'old_placement_mismatch',
    'native node fault outside matching old placement': 'old_placement_mismatch',
    'primary fault node outside old placement': 'old_placement_mismatch',
    'fencing stop_wait_deadline required for relocation': 'invalid_stop_deadline',
    'relocation input fencing identity mismatch': 'authority_changed',
    'existing relocation action unresolved': 'relocation_action_unresolved',
    'original JobSet size/digest mismatch': 'original_jobset_invalid',
    'original object must be a JobSet': 'original_jobset_invalid',
}
_PREFIXES = {
    'automatic recovery limit reached (': 'retry_limit_reached',
    'stage deadline exceeded:': 'stage_timeout',
    'API attempt budget exhausted:': 'api_attempts_exhausted',
    'operation error:': 'operation_error',
    'init generation mismatch': 'generation_mismatch',
    'init owner claim denied': 'owner_conflict',
    'selected checkpoint quarantined': 'checkpoint_corrupt',
    'trusted restore/training failure:': 'restore_or_training_failed',
}
_STRAGGLER = {'straggler_identity_unresolved', 'straggler_auto_migration_disabled',
              'straggler_migration_limit', 'straggler_evidence_incomplete',
              'straggler_capacity_unknown', 'straggler_capacity_insufficient'}


def hold_reason_code(reason):
    if not isinstance(reason, str):
        return 'other'
    if reason in _STRAGGLER:
        return reason
    return _CODES.get(reason) or next((value for prefix, value in _PREFIXES.items()
                                       if reason.startswith(prefix)), 'other')

