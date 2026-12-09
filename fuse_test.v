module fuse

import os
import x.json2

fn new_env(now i64) (Fuse, &ClockBox) {
	box := &ClockBox{ at: now }
	mut cfg := default_fuse_config()
	cfg.services['stripe'] = ServiceConfig{
		threshold:       50
		timeout_seconds: 10
		min_requests:    4
		release_seconds: 5
		window_seconds:  60
		probe_lock_ttl:  30
	}
	mut f := new_fuse(cfg, new_memory_store()) or { panic(err) }
	f.clock = FixedClock{box}
	return f, box
}

fn held(id string, at i64) HeldJob {
	return HeldJob{
		id:            id
		dispatched_at: at
		name:          'jobs.ChargeCustomer'
	}
}

fn test_closed_by_default() ! {
	f, _ := new_env(1000)
	b := f.breaker('stripe')
	assert b.is_closed()!
	assert !b.is_open()!
	assert !b.is_half_open()!
}

fn test_trips_at_threshold_after_min_requests() ! {
	f, _ := new_env(1000)
	b := f.breaker('stripe')
	for _ in 0 .. 3 {
		b.record_failure(new_http_error(503, ''))!
	}
	assert b.state()! == .closed, 'must not evaluate before min_requests'
	b.record_failure(new_http_error(503, ''))!
	assert b.state()! == .open
	stats := b.stats()!
	assert stats.attempts == 4
	assert stats.failures == 4
	assert stats.failure_rate == 100.0
}

fn test_threshold_percentage() ! {
	f, _ := new_env(1000)
	b := f.breaker('stripe')
	b.record_success()!
	b.record_success()!
	b.record_failure(new_http_error(503, ''))!
	b.record_failure(new_http_error(503, ''))!
	// 2 of 4 failed = 50%, which reaches the 50% threshold.
	assert b.state()! == .open
}

fn test_excluded_status_codes_count_as_attempts() ! {
	f, _ := new_env(1000)
	b := f.breaker('stripe')
	for _ in 0 .. 6 {
		b.record_failure(new_http_error(429, 'rate limited'))!
	}
	assert b.state()! == .closed
	stats := b.stats()!
	assert stats.attempts == 6
	assert stats.failures == 0
}

fn test_unauthorized_and_forbidden_are_excluded() ! {
	f, _ := new_env(1000)
	b := f.breaker('stripe')
	b.record_failure(new_http_error(401, ''))!
	b.record_failure(new_http_error(403, ''))!
	assert b.stats()!.failures == 0
	b.record_failure(new_http_error(500, ''))!
	assert b.stats()!.failures == 1
}

fn test_half_open_after_timeout_and_probe_lock() ! {
	f, mut box := new_env(1000)
	b := f.breaker('stripe')
	for _ in 0 .. 4 {
		b.record_failure(new_http_error(503, ''))!
	}
	assert b.state()! == .open
	box.at = 1011
	assert !b.is_open()!, 'timeout passed, so the circuit moves to half-open'
	assert b.is_half_open()!
	assert b.admit(held('a', 1000))! == .probe
	assert b.admit(held('b', 1001))! == .hold, 'only one probe at a time'
	b.record_success()!
	assert b.state()! == .closed
}

fn test_probe_failure_reopens_and_releases_lock() ! {
	f, mut box := new_env(1000)
	b := f.breaker('stripe')
	for _ in 0 .. 4 {
		b.record_failure(new_http_error(503, ''))!
	}
	box.at = 1011
	assert b.admit(held('a', 1000))! == .probe
	b.record_probe_failure(new_http_error(503, ''))!
	assert b.state()! == .open
	assert b.admit(held('b', 1001))! == .hold
}

fn test_open_holds_jobs() ! {
	f, _ := new_env(1000)
	b := f.breaker('stripe')
	b.force_open()!
	assert b.state()! == .open
	assert b.admit(held('a', 1000))! == .hold
}

fn test_kill_switch_overrides_config() ! {
	f, _ := new_env(1000)
	assert f.is_enabled()!
	f.store.put('fuse:enabled', '0', 60)!
	assert !f.is_enabled()!
	f.store.put('fuse:enabled', '1', 60)!
	assert f.is_enabled()!
}

fn test_window_rolls() ! {
	f, mut box := new_env(1000)
	b := f.breaker('stripe')
	b.record_failure(new_http_error(503, ''))!
	assert b.stats()!.attempts == 1
	box.at = 1061
	assert b.stats()!.attempts == 0, 'a new window starts empty'
}

fn test_stats_and_reset() ! {
	f, _ := new_env(1000)
	b := f.breaker('stripe')
	for _ in 0 .. 4 {
		b.record_failure(new_http_error(503, ''))!
	}
	stats := b.stats()!
	assert stats.state == .open
	assert stats.opened_at != none
	assert stats.recovery_at != none
	assert stats.threshold == 50
	assert stats.min_requests == 4
	assert stats.window == 60
	b.reset()!
	after := b.stats()!
	assert after.state == .closed
	assert after.attempts == 0
	assert after.failures == 0
}

fn test_force_open_and_close() ! {
	f, _ := new_env(1000)
	b := f.breaker('stripe')
	assert b.force_open()!
	assert !b.force_open()!, 'already open'
	assert b.state()! == .open
	assert b.force_close()!
	assert b.state()! == .closed
}

fn test_release_and_probe_lock_ttl_overrides() ! {
	f, _ := new_env(1000)
	b := f.breaker_with('stripe', 120, 7, 200)
	assert b.window == 120
	assert b.release == 7
	assert b.probe_lock_ttl == 205
}

fn test_unconfigured_service_uses_defaults() ! {
	f, _ := new_env(1000)
	b := f.breaker('mailgun')
	assert b.threshold == 50
	assert b.timeout == 60
	assert b.min_requests == 10
	assert b.window == 60
	assert b.release == 10
}

fn test_peak_hours() {
	mut box := &ClockBox{ at: 12 * 3600 } // 12:00 UTC
	mut cfg := default_fuse_config()
	cfg.timezone = 'UTC'
	service := ServiceConfig{
		threshold:            40
		peak_hours_threshold: 60
		peak_hours:           Hours{9, 17}
	}
	assert cfg.threshold_for(service, FixedClock{box}) == 60
	box.at = 20 * 3600
	assert cfg.threshold_for(service, FixedClock{box}) == 40
	// A window crossing midnight.
	wrapped := ServiceConfig{
		threshold:            40
		peak_hours_threshold: 60
		peak_hours:           Hours{22, 6}
	}
	box.at = 23 * 3600
	assert cfg.threshold_for(wrapped, FixedClock{box}) == 60
	box.at = 5 * 3600
	assert cfg.threshold_for(wrapped, FixedClock{box}) == 60
	box.at = 12 * 3600
	assert cfg.threshold_for(wrapped, FixedClock{box}) == 40
}

fn test_oldest_job_probe_elects_oldest() ! {
	mut box := &ClockBox{ at: 1000 }
	mut cfg := default_fuse_config()
	cfg.services['stripe'] = ServiceConfig{
		timeout_seconds:   10
		min_requests:      1
		recovery_strategy: OldestJobProbe{}
	}
	mut f := new_fuse(cfg, new_memory_store()) or { panic(err) }
	f.clock = FixedClock{box}
	b := f.breaker('stripe')
	b.force_open()!
	b.admit(held('new', 2000))!
	b.admit(held('old', 1000))!
	if candidate := b.stats()!.probe_candidate {
		assert candidate.id == 'old'
	} else {
		assert false, 'an oldest-job candidate must be elected'
	}
	box.at = 1011
	assert b.admit(held('new', 2000))! == .hold
	assert b.admit(held('old', 1000))! == .probe
}

struct AlwaysProbe {}

fn (s AlwaysProbe) allows_attempt(breaker &CircuitBreaker) !bool {
	return true
}

fn (s AlwaysProbe) record_success(breaker &CircuitBreaker) !bool {
	return true
}

fn (s AlwaysProbe) record_failure(breaker &CircuitBreaker) ! {}

fn test_custom_minimal_recovery_strategy() ! {
	mut box := &ClockBox{ at: 1000 }
	mut cfg := default_fuse_config()
	cfg.services['stripe'] = ServiceConfig{
		timeout_seconds:   10
		min_requests:      1
		recovery_strategy: AlwaysProbe{}
	}
	mut f := new_fuse(cfg, new_memory_store()) or { panic(err) }
	f.clock = FixedClock{box}
	b := f.breaker('stripe')
	b.force_open()!
	box.at = 1011
	assert b.admit(held('a', 1000))! == .probe
}

fn test_config_validation() {
	mut cfg := default_fuse_config()
	cfg.services['bad'] = ServiceConfig{ threshold: 101 }
	if _ := cfg.validate() {
		assert false, 'threshold above 100 must be refused'
	}
	cfg.services['bad'] = ServiceConfig{ peak_hours: Hours{24, 5} }
	if _ := cfg.validate() {
		assert false, 'hour above 23 must be refused'
	}
}

fn test_held_job_json_roundtrip() ! {
	job := held('abc', 1234)
	raw := json2.encode(job, json2.EncoderOptions{})
	decoded := json2.decode[HeldJob](raw, json2.DecoderOptions{})!
	assert decoded.id == job.id
	assert decoded.dispatched_at == job.dispatched_at
	assert decoded.name == job.name
}

fn test_env_loading() {
	os.setenv('FUSE_ENABLED', 'false', true)
	os.setenv('FUSE_CACHE_PREFIX', 'myapp', true)
	os.setenv('FUSE_STATUS_PAGE_ENABLED', 'true', true)
	cfg := load_config_from_env()
	assert !cfg.enabled
	assert cfg.cache_prefix == 'myapp'
	assert cfg.status_page.enabled
	os.unsetenv('FUSE_ENABLED')
	os.unsetenv('FUSE_CACHE_PREFIX')
	os.unsetenv('FUSE_STATUS_PAGE_ENABLED')
}
