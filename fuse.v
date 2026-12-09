module fuse

import os
import time
import x.json2

// This file is the standalone Fuse implementation. The framework copy
// (`framework/fuse.v`) is byte-identical apart from the module line; keep the
// two in sync (the package CI has a conformance job).

// CircuitState is the state of one service's circuit.
pub enum CircuitState {
	closed
	open
	half_open
}

// state_from_label parses the cached string form of a state.
pub fn state_from_label(label string) CircuitState {
	match label {
		'open' { return .open }
		'half_open' { return .half_open }
		else { return .closed }
	}
}

// label is the cached/JSON string form, matching the PHP and Go packages.
pub fn (s CircuitState) label() string {
	match s {
		.open { return 'open' }
		.half_open { return 'half_open' }
		else { return 'closed' }
	}
}

// Hours are the first and last hour of a daily period, 0 to 23, both
// inclusive. start > end crosses midnight.
pub struct Hours {
pub:
	start int = 9
	end   int = 17
}

// FailureInfo is what a classifier sees about one failed attempt.
pub struct FailureInfo {
pub:
	message     string
	status_code int
}

// FailureClassifier decides whether an error means the service is down. An
// error that does not count still counts as an attempt.
pub interface FailureClassifier {
	should_count(info FailureInfo) bool
}

// excluded_status_codes never count as failures: rate limits and auth
// problems say nothing about whether the service is up.
pub const excluded_status_codes = [429, 401, 403]!

// DefaultFailureClassifier counts every error except a 429, 401, or 403
// carried by a HttpError.
pub struct DefaultFailureClassifier {}

// should_count reports whether the attempt counts toward the failure rate.
pub fn (c DefaultFailureClassifier) should_count(info FailureInfo) bool {
	if info.status_code == 0 {
		return true
	}
	return info.status_code !in excluded_status_codes
}

// HttpError is an error carrying an HTTP status, so the default classifier
// can tell a rate limit from an outage.
pub struct HttpError {
pub:
	status_code int
	body        string
}

// msg implements IError.
pub fn (e HttpError) msg() string {
	if e.body != '' {
		return 'http ${e.status_code}: ${e.body}'
	}
	return 'http ${e.status_code}'
}

// code implements IError.
pub fn (e HttpError) code() int {
	return e.status_code
}

// new_http_error builds a classified HTTP error.
pub fn new_http_error(status_code int, body string) HttpError {
	return HttpError{status_code, body}
}

// failure_info extracts what a classifier can decide from.
pub fn failure_info(err IError) FailureInfo {
	mut status := 0
	if err is HttpError {
		status = err.status_code
	}
	return FailureInfo{ message: err.msg(), status_code: status }
}

// HeldJob is a queued job as the breaker sees it. Its id and dispatch time
// survive every release, so recovery strategies recognize the same job across
// cycles. dispatched_at is Unix milliseconds.
pub struct HeldJob {
pub:
	id            string
	dispatched_at i64
	name          string
}

// CircuitBreakerOpened reports a circuit tripping.
pub struct CircuitBreakerOpened {
pub:
	service      string
	failure_rate f64
	attempts     i64
	failures     i64
}

// CircuitBreakerHalfOpen reports a circuit testing recovery.
pub struct CircuitBreakerHalfOpen {
pub:
	service string
}

// CircuitBreakerClosed reports a circuit recovering.
pub struct CircuitBreakerClosed {
pub:
	service string
}

// FuseEventSink receives state transitions. The framework adapter forwards
// them to Laravel V's Events dispatcher.
pub interface FuseEventSink {
	opened(event CircuitBreakerOpened)
	half_open(event CircuitBreakerHalfOpen)
	closed(event CircuitBreakerClosed)
}

// NoopEventSink drops every event.
pub struct NoopEventSink {}

// opened drops the event.
pub fn (s NoopEventSink) opened(event CircuitBreakerOpened) {}

// half_open drops the event.
pub fn (s NoopEventSink) half_open(event CircuitBreakerHalfOpen) {}

// closed drops the event.
pub fn (s NoopEventSink) closed(event CircuitBreakerClosed) {}

// FuseStore is the shared state of every circuit: counters, state, locks and
// the probe candidate. Use one shared store across workers (Redis for
// multi-process deployments); MemoryStore is single-process.
pub interface FuseStore {
	get(key string) ?string
	put(key string, value string, ttl_seconds int) !
	forget(key string) !
	add(key string, value string, ttl_seconds int) !bool
	increment(key string) !i64
	touch(key string, ttl_seconds int) !
	acquire_lock(key string, ttl_seconds int) !bool
	release_lock(key string) !
}

struct MemoryEntry {
mut:
	value      string
	expires_at i64
}

@[heap]
struct MemoryState {
mut:
	entries map[string]MemoryEntry
	locks   map[string]i64
}

// MemoryStore is a single-process, non-atomic FuseStore. It is fine for one
// worker or tests; use a shared Redis-backed store when several workers run.
pub struct MemoryStore {
mut:
	state &MemoryState
}

// new_memory_store creates an empty in-memory store.
pub fn new_memory_store() MemoryStore {
	return MemoryStore{&MemoryState{
		entries: map[string]MemoryEntry{}
		locks:   map[string]i64{}
	}}
}

fn memory_int(s string) i64 {
	if s == '' {
		return 0
	}
	return s.i64()
}

fn (mut st MemoryState) get(key string, now i64) ?string {
	entry := st.entries[key] or { return none }
	if entry.expires_at > 0 && now > entry.expires_at {
		st.entries.delete(key)
		return none
	}
	return entry.value
}

fn (mut st MemoryState) put(key string, value string, ttl_seconds int, now i64) {
	mut expires := i64(0)
	if ttl_seconds > 0 {
		expires = now + i64(ttl_seconds)
	}
	st.entries[key] = MemoryEntry{value, expires}
}

fn (mut st MemoryState) increment(key string, now i64) i64 {
	mut entry := st.entries[key] or { MemoryEntry{} }
	if entry.expires_at > 0 && now > entry.expires_at {
		entry = MemoryEntry{}
	}
	next := memory_int(entry.value) + 1
	entry.value = next.str()
	st.entries[key] = entry
	return next
}

fn (mut st MemoryState) touch(key string, ttl_seconds int, now i64) {
	mut entry := st.entries[key] or { return }
	if ttl_seconds > 0 {
		entry.expires_at = now + i64(ttl_seconds)
	}
	st.entries[key] = entry
}

fn (mut st MemoryState) acquire_lock(key string, ttl_seconds int, now i64) bool {
	if expires := st.locks[key] {
		if expires > now {
			return false
		}
	}
	st.locks[key] = now + i64(ttl_seconds)
	return true
}

// get returns a live value.
pub fn (s MemoryStore) get(key string) ?string {
	return s.state.get(key, time.now().unix())
}

// put stores a value with a TTL in seconds (<= 0 means no expiry).
pub fn (s MemoryStore) put(key string, value string, ttl_seconds int) ! {
	s.state.put(key, value, ttl_seconds, time.now().unix())
}

// forget removes a key.
pub fn (s MemoryStore) forget(key string) ! {
	s.state.entries.delete(key)
}

// add stores a value only when the key is absent (non-atomic here).
pub fn (s MemoryStore) add(key string, value string, ttl_seconds int) !bool {
	now := time.now().unix()
	if _ := s.state.get(key, now) {
		return false
	}
	s.state.put(key, value, ttl_seconds, now)
	return true
}

// increment adds one to an integer value, preserving its expiry.
pub fn (s MemoryStore) increment(key string) !i64 {
	return s.state.increment(key, time.now().unix())
}

// touch refreshes a key's expiry.
pub fn (s MemoryStore) touch(key string, ttl_seconds int) ! {
	s.state.touch(key, ttl_seconds, time.now().unix())
}

// acquire_lock claims a named lock until its TTL expires.
pub fn (s MemoryStore) acquire_lock(key string, ttl_seconds int) !bool {
	return s.state.acquire_lock(key, ttl_seconds, time.now().unix())
}

// release_lock frees a named lock.
pub fn (s MemoryStore) release_lock(key string) ! {
	s.state.locks.delete(key)
}

// Clock reads the current time, so window math is testable.
pub interface Clock {
	now() i64
}

// SystemClock reads the wall clock.
pub struct SystemClock {}

// now returns Unix seconds.
pub fn (c SystemClock) now() i64 {
	return time.now().unix()
}

// ClockBox is mutable time storage for FixedClock.
@[heap]
pub struct ClockBox {
pub mut:
	at i64
}

// FixedClock reads ClockBox, so tests can advance time.
pub struct FixedClock {
pub:
	box &ClockBox
}

// now returns the boxed time.
pub fn (c FixedClock) now() i64 {
	return c.box.at
}

// RecoveryStrategy decides how a half-open circuit tests recovery. Keep
// strategies stateless: the framework caches one instance per service.
pub interface RecoveryStrategy {
	allows_attempt(breaker &CircuitBreaker) !bool
	record_success(breaker &CircuitBreaker) !bool
	record_failure(breaker &CircuitBreaker) !
}

// JobAwareRecoveryStrategy is a RecoveryStrategy that can tell jobs apart.
// The middleware calls these methods instead of the plain ones when a
// strategy implements them, as in the Go and Rust ports.
pub interface JobAwareRecoveryStrategy {
	RecoveryStrategy
	allows_attempt_for(breaker &CircuitBreaker, job HeldJob) !bool
	observe_held_job(breaker &CircuitBreaker, job HeldJob) !
	candidate(breaker &CircuitBreaker) ?HeldJob
	forget_candidate(breaker &CircuitBreaker) !
}

// SingleProbe lets one probe through at a time and closes the circuit on its
// first success. The probe holds a cache lock for the breaker's probe lock TTL.
pub struct SingleProbe {}

// allows_attempt takes the probe lock.
pub fn (s SingleProbe) allows_attempt(breaker &CircuitBreaker) !bool {
	return breaker.store.acquire_lock(breaker.key('probe'), breaker.probe_lock_ttl)
}

// record_success frees the probe lock and closes the circuit.
pub fn (s SingleProbe) record_success(breaker &CircuitBreaker) !bool {
	breaker.store.release_lock(breaker.key('probe'))!
	return true
}

// record_failure frees the probe lock.
pub fn (s SingleProbe) record_failure(breaker &CircuitBreaker) ! {
	breaker.store.release_lock(breaker.key('probe'))!
}

const candidate_suffix = 'probe-candidate'

// OldestJobProbe keeps the oldest held job as the probe until it succeeds or
// fails for good, however many workers run.
pub struct OldestJobProbe {}

// allows_attempt takes the probe lock, like SingleProbe.
pub fn (p OldestJobProbe) allows_attempt(breaker &CircuitBreaker) !bool {
	return SingleProbe{}.allows_attempt(breaker)
}

// allows_attempt_for elects job if it is the oldest, and lets it through only
// when it is the candidate and gets the probe lock.
pub fn (p OldestJobProbe) allows_attempt_for(breaker &CircuitBreaker, job HeldJob) !bool {
	p.elect(breaker, job)!
	candidate := read_candidate(breaker.store, breaker.key(candidate_suffix)) or {
		return false
	}
	if candidate.id != job.id {
		return false
	}
	return SingleProbe{}.allows_attempt(breaker)
}

// record_success frees the probe lock and closes the circuit.
pub fn (p OldestJobProbe) record_success(breaker &CircuitBreaker) !bool {
	return SingleProbe{}.record_success(breaker)
}

// record_failure frees the probe lock and keeps the candidate.
pub fn (p OldestJobProbe) record_failure(breaker &CircuitBreaker) ! {
	SingleProbe{}.record_failure(breaker)!
}

// candidate returns the elected job, if any.
pub fn (p OldestJobProbe) candidate(breaker &CircuitBreaker) ?HeldJob {
	return read_candidate(breaker.store, breaker.key(candidate_suffix))
}

// forget_candidate drops the elected job.
pub fn (p OldestJobProbe) forget_candidate(breaker &CircuitBreaker) ! {
	candidate := read_candidate(breaker.store, breaker.key(candidate_suffix)) or { return }
	forget_candidate(breaker.store, breaker.cfg.cache_prefix, breaker.service, candidate.id)!
}

// observe_held_job elects job if it is older than the candidate.
pub fn (p OldestJobProbe) observe_held_job(breaker &CircuitBreaker, job HeldJob) ! {
	p.elect(breaker, job)!
}

// elect compares job with the candidate and keeps the older one.
fn (p OldestJobProbe) elect(breaker &CircuitBreaker, job HeldJob) ! {
	key := breaker.key(candidate_suffix)
	ttl := breaker.timeout + 3 * breaker.release
	prefix := breaker.cfg.cache_prefix
	service := breaker.service
	lock_key := breaker.key('probe-candidate-lock')
	if !breaker.store.acquire_lock(lock_key, 2)! {
		return
	}
	defer {
		breaker.store.release_lock(lock_key) or {}
	}
	if breaker.is_closed()! {
		return
	}
	current := read_candidate(breaker.store, key)
	if c := current {
		if c.id == job.id {
			remember_candidate(breaker.store, key, prefix, service, c, ttl)!
			return
		}
		if c.dispatched_at <= job.dispatched_at {
			return
		}
		breaker.store.forget(reverse_candidate_key(prefix, c.id))!
	}
	remember_candidate(breaker.store, key, prefix, service, job, ttl)!
}

fn remember_candidate(store FuseStore, key string, prefix string, service string, job HeldJob, ttl int) ! {
	store.put(key, json2.encode(job, json2.EncoderOptions{}), ttl)!
	store.put(reverse_candidate_key(prefix, job.id), service, ttl)!
}

fn reverse_candidate_key(prefix string, id string) string {
	return '${prefix}:${candidate_suffix}:${id}'
}

fn read_candidate(store FuseStore, key string) ?HeldJob {
	raw := store.get(key) or { return none }
	job := json2.decode[HeldJob](raw, json2.DecoderOptions{}) or { return none }
	return job
}

// forget_candidate drops a service's elected probe when it is the job with
// id, along with the job's reverse lookup, under the election lock.
pub fn forget_candidate(store FuseStore, prefix string, service string, id string) ! {
	key := '${prefix}:${service}:${candidate_suffix}'
	lock_key := '${prefix}:${service}:probe-candidate-lock'
	if !store.acquire_lock(lock_key, 2)! {
		return
	}
	defer {
		store.release_lock(lock_key) or {}
	}
	if candidate := read_candidate(store, key) {
		if candidate.id == id {
			store.forget(key)!
		}
	}
	store.forget(reverse_candidate_key(prefix, id))!
}

// ServiceConfig is one service's settings. A zero field uses FuseConfig's default.
pub struct ServiceConfig {
pub mut:
	threshold            int
	timeout_seconds      int
	min_requests         int
	release_seconds      int
	probe_lock_ttl       int
	window_seconds       int
	peak_hours_threshold int
	peak_hours           ?Hours
	failure_classifier   FailureClassifier = DefaultFailureClassifier{}
	recovery_strategy    RecoveryStrategy  = SingleProbe{}
}

// StatusPageConfig configures the monitoring page.
pub struct StatusPageConfig {
pub mut:
	enabled          bool
	prefix           string = 'fuse'
	polling_interval int    = 2
	// allow_remote serves the page outside the local environment. When
	// false (the default), only app.env == 'local' may open it.
	allow_remote bool
}

// FuseConfig is Fuse's configuration. Durations are seconds.
pub struct FuseConfig {
pub mut:
	enabled                bool = true
	default_threshold      int  = 50
	default_timeout        int  = 60
	default_min_requests   int  = 10
	default_release        int  = 10
	default_probe_lock_ttl int  = 65
	default_window         int  = 60
	services               map[string]ServiceConfig
	cache_prefix           string = 'fuse'
	timezone               string
	status_page            StatusPageConfig = StatusPageConfig{ prefix: 'fuse', polling_interval: 2 }
}

// default_fuse_config creates Fuse's defaults with no services.
pub fn default_fuse_config() FuseConfig {
	return FuseConfig{
		services:    map[string]ServiceConfig{}
		status_page: StatusPageConfig{ prefix: 'fuse', polling_interval: 2 }
	}
}

fn env_bool(key string, fallback bool) bool {
	raw := os.getenv(key).to_lower()
	if raw == '' {
		return fallback
	}
	return raw in ['1', 'true', 'yes', 'on']
}

// load_config_from_env reads the FUSE_* variables over the defaults.
pub fn load_config_from_env() FuseConfig {
	mut cfg := default_fuse_config()
	cfg.enabled = env_bool('FUSE_ENABLED', true)
	cfg.cache_prefix = os.getenv('FUSE_CACHE_PREFIX')
	if cfg.cache_prefix == '' {
		cfg.cache_prefix = 'fuse'
	}
	cfg.timezone = os.getenv('FUSE_TIMEZONE')
	cfg.status_page.enabled = env_bool('FUSE_STATUS_PAGE_ENABLED', false)
	cfg.status_page.prefix = os.getenv('FUSE_STATUS_PAGE_PREFIX')
	if cfg.status_page.prefix == '' {
		cfg.status_page.prefix = 'fuse'
	}
	return cfg
}

// validate refuses settings that can never work.
pub fn (cfg FuseConfig) validate() ! {
	for name, service in cfg.services {
		for threshold in [service.threshold, service.peak_hours_threshold] {
			if threshold < 0 || threshold > 100 {
				return error('fuse: the ${name} service threshold ${threshold} is not a percentage from 0 to 100')
			}
		}
		if hours := service.peak_hours {
			if hours.start < 0 || hours.start > 23 || hours.end < 0 || hours.end > 23 {
				return error('fuse: the ${name} service peak hours ${hours.start} to ${hours.end} are not hours from 0 to 23')
			}
		}
	}
	return
}

fn first_positive(values []int) int {
	for value in values {
		if value > 0 {
			return value
		}
	}
	return 0
}

fn (cfg FuseConfig) hour_now(clock Clock) int {
	mut current := time.unix(clock.now())
	if cfg.timezone != '' {
		loc := time.load_location(cfg.timezone) or { return current.hour }
		current = current.in(loc) or { current }
	}
	return current.hour
}

// threshold_for returns the threshold that applies now, honoring peak hours.
pub fn (cfg FuseConfig) threshold_for(service ServiceConfig, clock Clock) int {
	threshold := first_positive([service.threshold, cfg.default_threshold, 50])
	if service.peak_hours_threshold == 0 {
		return threshold
	}
	hours := service.peak_hours or { Hours{} }
	hour := cfg.hour_now(clock)
	in_peak := if hours.start <= hours.end {
		hour >= hours.start && hour <= hours.end
	} else {
		hour >= hours.start || hour <= hours.end
	}
	if in_peak {
		return service.peak_hours_threshold
	}
	return threshold
}

// Stats is a circuit's state and the current window's counts.
pub struct Stats {
pub mut:
	state           CircuitState
	attempts        i64
	failures        i64
	failure_rate    f64
	opened_at       ?i64
	recovery_at     ?i64
	timeout         i64
	threshold       int
	min_requests    int
	window          i64
	probe_candidate ?HeldJob
}

struct Trip {
	rate     f64
	attempts i64
	failures i64
}

const state_ttl = 365 * 24 * 60 * 60

// Fuse holds the configuration, the shared store and the event sink.
pub struct Fuse {
pub mut:
	cfg    FuseConfig
	store  FuseStore
	events FuseEventSink = NoopEventSink{}
	clock  Clock         = SystemClock{}
}

// new_fuse validates cfg and creates the service.
pub fn new_fuse(cfg FuseConfig, store FuseStore) !Fuse {
	cfg.validate()!
	return Fuse{
		cfg:   cfg
		store: store
	}
}

// is_enabled reports whether Fuse protects jobs. The `{prefix}:enabled` cache
// key overrides the configuration as a runtime kill switch.
pub fn (f &Fuse) is_enabled() !bool {
	if value := f.store.get('${f.cfg.cache_prefix}:enabled') {
		return !(value == '' || value == '0' || value.to_lower() == 'false')
	}
	return f.cfg.enabled
}

// breaker returns the circuit of service.
pub fn (f &Fuse) breaker(service string) CircuitBreaker {
	return f.breaker_with(service, 0, 0, 0)
}

// breaker_with returns a breaker whose non-zero overrides win over the
// service's settings. job_timeout keeps the probe lock at least that long.
pub fn (f &Fuse) breaker_with(service string, window_override int, release_override int, job_timeout int) CircuitBreaker {
	settings := f.cfg.services[service] or { ServiceConfig{} }
	mut probe_lock_ttl := first_positive([settings.probe_lock_ttl, f.cfg.default_probe_lock_ttl,
		65])
	if job_timeout > 0 {
		if job_timeout + 5 > probe_lock_ttl {
			probe_lock_ttl = job_timeout + 5
		}
	}
	return CircuitBreaker{
		service:        service
		cfg:            f.cfg
		store:          f.store
		events:         f.events
		clock:          f.clock
		threshold:      f.cfg.threshold_for(settings, f.clock)
		timeout:        first_positive([settings.timeout_seconds, f.cfg.default_timeout, 60])
		min_requests:   first_positive([settings.min_requests, f.cfg.default_min_requests, 10])
		window:         first_positive([window_override, settings.window_seconds, f.cfg.default_window,
			60])
		release:        first_positive([release_override, settings.release_seconds,
			f.cfg.default_release, 10])
		probe_lock_ttl: probe_lock_ttl
		classifier:     settings.failure_classifier
		strategy:       settings.recovery_strategy
	}
}

// CircuitBreaker is one service's circuit, with its state in the shared store.
pub struct CircuitBreaker {
pub:
	service string
mut:
	cfg            FuseConfig
	store          FuseStore
	events         FuseEventSink
	clock          Clock
	threshold      int
	timeout        int
	min_requests   int
	window         int
	release        int
	probe_lock_ttl int
	classifier     FailureClassifier
	strategy       RecoveryStrategy
}

// key is the cache key of a breaker suffix.
pub fn (b &CircuitBreaker) key(suffix string) string {
	return '${b.cfg.cache_prefix}:${b.service}:${suffix}'
}

// timeout_seconds is how long the circuit stays open before probing.
pub fn (b &CircuitBreaker) timeout_seconds() int {
	return b.timeout
}

// release_seconds is how long a held job waits before it runs again.
pub fn (b &CircuitBreaker) release_seconds() int {
	return b.release
}

// probe_lock_seconds is how long a half-open probe holds its lock.
pub fn (b &CircuitBreaker) probe_lock_seconds() int {
	return b.probe_lock_ttl
}

// state returns the current circuit state.
pub fn (b &CircuitBreaker) state() !CircuitState {
	raw := b.store.get(b.key('state')) or { return .closed }
	return state_from_label(raw)
}

// is_closed reports whether the circuit is closed.
pub fn (b &CircuitBreaker) is_closed() !bool {
	return b.state()! == .closed
}

// is_half_open reports whether the circuit is testing recovery.
pub fn (b &CircuitBreaker) is_half_open() !bool {
	return b.state()! == .half_open
}

// is_open reports whether the circuit is open. Once the timeout has passed it
// moves the circuit to half-open and reports false.
pub fn (b &CircuitBreaker) is_open() !bool {
	state := b.state()!
	if state != .open {
		return false
	}
	opened_at := (b.store.get(b.key('opened_at')) or { '0' }).i64()
	if opened_at > 0 && b.clock.now() - opened_at >= b.timeout {
		b.transition_to(.half_open, Trip{})!
		return !b.is_half_open()!
	}
	return true
}

// Admission is what the circuit decides for one job.
pub enum Admission {
	hold
	probe
	run
}

// admit decides whether job may run: held while open, a single probe while
// half-open, or normal while closed.
pub fn (b &CircuitBreaker) admit(job HeldJob) !Admission {
	strategy := b.strategy
	if b.is_open()! {
		if strategy is JobAwareRecoveryStrategy {
			strategy.observe_held_job(b, job)!
		}
		return .hold
	}
	if !b.is_half_open()! {
		return .run
	}
	allowed := if strategy is JobAwareRecoveryStrategy {
		strategy.allows_attempt_for(b, job)!
	} else {
		strategy.allows_attempt(b)!
	}
	if allowed {
		return .probe
	}
	return .hold
}

// record_probe_failure records a failed probe. A failure the classifier does
// not count leaves the circuit half-open, so the strategy still frees the
// probe.
pub fn (b &CircuitBreaker) record_probe_failure(err IError) ! {
	before := b.state()!
	b.record_failure(err)!
	after := b.state()!
	if after == before {
		b.strategy.record_failure(b)!
	}
	return
}

fn (b &CircuitBreaker) current_window() string {
	mut width := b.window
	if width < 1 {
		width = 1
	}
	return (b.clock.now() / width).str()
}

fn (b &CircuitBreaker) increment(suffix string) !i64 {
	key := b.key(suffix)
	ttl := b.window * 2
	count := b.store.increment(key)!
	b.store.touch(key, ttl)!
	return count
}

fn (b &CircuitBreaker) increment_attempts() ! {
	b.increment('attempts:${b.current_window()}')!
}

// record_success records a successful attempt. While half-open the recovery
// strategy decides whether the circuit closes.
pub fn (b &CircuitBreaker) record_success() ! {
	mut counting_err := ''
	b.increment_attempts() or { counting_err = err.msg() }
	state := b.state()!
	if state == .half_open {
		closes := b.strategy.record_success(b)!
		if closes {
			b.transition_to(.closed, Trip{})!
		}
	}
	if counting_err != '' {
		return error(counting_err)
	}
	return
}

// record_failure records a failed attempt and trips the circuit once the
// window's failure rate reaches the threshold. An unclassified error only
// counts as an attempt.
pub fn (b &CircuitBreaker) record_failure(err IError) ! {
	if !b.classifier.should_count(failure_info(err)) {
		return b.increment_attempts()
	}
	return b.record_counted_failure()
}

// record_counted_failure records a failure that bypasses classification.
pub fn (b &CircuitBreaker) record_counted_failure() ! {
	state := b.state()!
	if state == .half_open {
		b.transition_to(.open, Trip{ rate: 100, attempts: 1, failures: 1 })!
		return b.strategy.record_failure(b)
	}
	window := b.current_window()
	attempts := b.increment('attempts:${window}')!
	failures := b.increment('failures:${window}')!
	rate := failure_rate(attempts, failures)
	if attempts >= i64(b.min_requests) && rate >= f64(b.threshold) {
		b.transition_to(.open, Trip{ rate: rate, attempts: attempts, failures: failures })!
	}
	return
}

// failure_rate is failures over attempts as a percentage.
pub fn failure_rate(attempts i64, failures i64) f64 {
	if attempts == 0 {
		return 0
	}
	return f64(failures) / f64(attempts) * 100
}

fn (b &CircuitBreaker) forget_candidate() {
	strategy := b.strategy
	if strategy is JobAwareRecoveryStrategy {
		strategy.forget_candidate(b) or {}
	}
}

fn (b &CircuitBreaker) transition_to(state CircuitState, t Trip) !bool {
	lock_key := b.key('transition')
	if !b.store.acquire_lock(lock_key, 5)! {
		return false
	}
	defer {
		b.store.release_lock(lock_key) or {}
	}
	current := b.state() or { CircuitState.closed }
	if current == state {
		return false
	}
	if current == .closed && state == .open {
		b.forget_candidate()
	}
	b.store.put(b.key('state'), state.label(), state_ttl)!
	match state {
		.open {
			b.store.put(b.key('opened_at'), b.clock.now().str(), state_ttl)!
		}
		.closed {
			b.store.forget(b.key('opened_at'))!
			b.forget_candidate()
		}
		.half_open {}
	}
	match state {
		.open {
			b.events.opened(CircuitBreakerOpened{
				service:      b.service
				failure_rate: t.rate
				attempts:     t.attempts
				failures:     t.failures
			})
		}
		.half_open {
			b.events.half_open(CircuitBreakerHalfOpen{b.service})
		}
		.closed {
			b.events.closed(CircuitBreakerClosed{b.service})
		}
	}
	return true
}

// stats returns the circuit state and the current window's counts.
pub fn (b &CircuitBreaker) stats() !Stats {
	window := b.current_window()
	attempts := (b.store.get(b.key('attempts:${window}')) or { '0' }).i64()
	failures := (b.store.get(b.key('failures:${window}')) or { '0' }).i64()
	opened_raw := b.store.get(b.key('opened_at')) or { '' }
	state := b.state()!
	mut stats := Stats{
		state:        state
		attempts:     attempts
		failures:     failures
		failure_rate: f64(int(failure_rate(attempts, failures) * 10)) / 10
		timeout:      i64(b.timeout)
		threshold:    b.threshold
		min_requests: b.min_requests
		window:       i64(b.window)
	}
	if opened_raw != '' {
		opened := opened_raw.i64()
		stats.opened_at = opened
		stats.recovery_at = opened + b.timeout
	}
	strategy := b.strategy
	if state != .closed && strategy is JobAwareRecoveryStrategy {
		stats.probe_candidate = strategy.candidate(b)
	}
	return stats
}

// reset closes the circuit and clears the window, probe lock and candidate.
pub fn (b &CircuitBreaker) reset() ! {
	window := b.current_window()
	for suffix in ['state', 'opened_at', 'attempts:${window}', 'failures:${window}'] {
		b.store.forget(b.key(suffix))!
	}
	b.store.release_lock(b.key('probe'))!
	b.store.release_lock(b.key('transition'))!
	strategy := b.strategy
	if strategy is JobAwareRecoveryStrategy {
		strategy.forget_candidate(b)!
	}
}

// force_open opens the circuit now and reports whether the state changed.
pub fn (b &CircuitBreaker) force_open() !bool {
	return b.transition_to(.open, Trip{})
}

// force_close closes the circuit now and reports whether the state changed.
pub fn (b &CircuitBreaker) force_close() !bool {
	changed := b.transition_to(.closed, Trip{})!
	if !changed && b.is_closed()! {
		b.forget_candidate()
	}
	return changed
}
