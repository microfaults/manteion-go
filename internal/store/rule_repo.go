package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"manteion-go/internal/model"
)

// GenerationBumper is the slice of desired.Generations the rule repo drives: an
// in-transaction bump and the post-commit wake-up. Nil disables bumping.
type GenerationBumper interface {
	BumpTx(ctx context.Context, tx *sql.Tx, service string) (uint64, error)
	Notify(service string, generation uint64)
}

// RuleRepo provides CRUD operations for fault injection rules backed by PostgreSQL.
// Every mutation bumps the rule_version counter, and the generation of each
// service it touches, in the same transaction; the service's pollers are woken
// only after that transaction commits.
type RuleRepo struct {
	db   *sql.DB
	gens GenerationBumper
}

// NewRuleRepo creates a new rule repository. An untyped nil gens disables
// generation bumping (for tests that do not observe generations).
func NewRuleRepo(db *sql.DB, gens GenerationBumper) *RuleRepo { return &RuleRepo{db: db, gens: gens} }

// bumpGeneration bumps service inside tx; 0 when generations are disabled.
func (r *RuleRepo) bumpGeneration(ctx context.Context, tx *sql.Tx, service string) (uint64, error) {
	if r.gens == nil || service == "" {
		return 0, nil
	}
	return r.gens.BumpTx(ctx, tx, service)
}

// notify wakes a service's pollers after the transaction that bumped it committed.
func (r *RuleRepo) notify(service string, generation uint64) {
	if r.gens != nil && generation > 0 {
		r.gens.Notify(service, generation)
	}
}

// serviceGeneration is the generation a service reached in a bump.
type serviceGeneration struct {
	service    string
	generation uint64
}

// Create inserts a new rule and bumps the rule version and the service's generation.
func (r *RuleRepo) Create(ctx context.Context, rule *model.Rule) error {
	if err := rule.Validate(); err != nil {
		return err
	}

	labels, err := jsonbMarshal(rule.Match.Labels)
	if err != nil {
		return fmt.Errorf("marshal match_labels: %w", err)
	}

	var gen uint64
	if err := execTx(ctx, r.db, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO rules (id, name, service, enabled, priority, injection_point,
				match_labels, action_type, fault_spec_id, fault_composition_id,
				cachebox_mode, cachebox_key_strategy, mode, start_policy, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
			rule.ID, rule.Name, rule.Service, rule.Enabled, rule.Priority,
			nullString(rule.Match.InjectionPoint), labels,
			rule.Action.Type,
			nullString(rule.Action.FaultSpecID), nullString(rule.Action.FaultCompID),
			nullCacheBoxMode(rule.Action.CacheBox), nullCacheBoxKeyStrategy(rule.Action.CacheBox),
			rule.Mode, rule.StartPolicy, rule.CreatedAt, rule.UpdatedAt,
		)
		if err != nil {
			return fmt.Errorf("insert rule: %w", err)
		}

		if err := r.bumpVersion(ctx, tx); err != nil {
			return err
		}
		gen, err = r.bumpGeneration(ctx, tx, rule.Service)
		return err
	}); err != nil {
		return err
	}
	r.notify(rule.Service, gen)
	return nil
}

func nullCacheBoxMode(cb *model.CacheBoxRuleConfig) sql.NullString {
	if cb == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: cb.Mode, Valid: true}
}

func nullCacheBoxKeyStrategy(cb *model.CacheBoxRuleConfig) sql.NullString {
	if cb == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: cb.KeyStrategy, Valid: true}
}

// Get returns a rule by ID, or ErrNotFound.
func (r *RuleRepo) Get(ctx context.Context, id string) (*model.Rule, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT id, name, service, enabled, priority, injection_point,
			match_labels, action_type, fault_spec_id, fault_composition_id,
			cachebox_mode, cachebox_key_strategy, mode, start_policy, created_at, updated_at
		FROM rules WHERE id = $1`, id)

	return r.scanRule(row)
}

// Update replaces an existing rule and bumps the rule version and the generation
// of the rule's service, and of its previous service when the update moves it.
func (r *RuleRepo) Update(ctx context.Context, rule *model.Rule) error {
	if err := rule.Validate(); err != nil {
		return err
	}

	labels, err := jsonbMarshal(rule.Match.Labels)
	if err != nil {
		return fmt.Errorf("marshal match_labels: %w", err)
	}

	var bumped []serviceGeneration
	if err := execTx(ctx, r.db, func(tx *sql.Tx) error {
		// Lock the row and read the service it is leaving: a move bumps both.
		var prev string
		err := tx.QueryRowContext(ctx, `SELECT service FROM rules WHERE id = $1 FOR UPDATE`, rule.ID).Scan(&prev)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("lock rule: %w", err)
		}

		_, err = tx.ExecContext(ctx, `
			UPDATE rules SET name=$2, service=$3, enabled=$4, priority=$5, injection_point=$6,
				match_labels=$7, action_type=$8, fault_spec_id=$9, fault_composition_id=$10,
				cachebox_mode=$11, cachebox_key_strategy=$12, mode=$13, start_policy=$14, updated_at=$15
			WHERE id = $1`,
			rule.ID, rule.Name, rule.Service, rule.Enabled, rule.Priority,
			nullString(rule.Match.InjectionPoint), labels,
			rule.Action.Type,
			nullString(rule.Action.FaultSpecID), nullString(rule.Action.FaultCompID),
			nullCacheBoxMode(rule.Action.CacheBox), nullCacheBoxKeyStrategy(rule.Action.CacheBox),
			rule.Mode, rule.StartPolicy, time.Now(),
		)
		if err != nil {
			return fmt.Errorf("update rule: %w", err)
		}
		if err := r.bumpVersion(ctx, tx); err != nil {
			return err
		}

		// BumpTx holds the service_generations row lock until commit, so updates
		// moving rules in opposite directions (A to B, B to A) must lock the two
		// rows in the same order or Postgres aborts one with a deadlock (40P01):
		// bump in sorted service order, once per distinct service.
		services := []string{rule.Service}
		if prev != rule.Service {
			services = append(services, prev)
			slices.Sort(services)
		}
		for _, svc := range services {
			gen, err := r.bumpGeneration(ctx, tx, svc)
			if err != nil {
				return err
			}
			bumped = append(bumped, serviceGeneration{svc, gen})
		}
		return nil
	}); err != nil {
		return err
	}
	for _, b := range bumped {
		r.notify(b.service, b.generation)
	}
	return nil
}

// Delete removes a rule by ID and bumps the rule version and the generation of
// the service the rule belonged to. ErrNotFound when no rule has the id;
// ErrInUse when a phase still links the rule (phase_rules.rule_id is
// RESTRICT), the rule then left as it was.
func (r *RuleRepo) Delete(ctx context.Context, id string) error {
	var svc string
	var gen uint64
	if err := execTx(ctx, r.db, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `DELETE FROM rules WHERE id = $1 RETURNING service`, id).Scan(&svc)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if isFKViolation(err) {
			return fmt.Errorf("delete rule: a phase still links it: %w (%w)", ErrInUse, err)
		}
		if err != nil {
			return fmt.Errorf("delete rule: %w", err)
		}
		if err := r.bumpVersion(ctx, tx); err != nil {
			return err
		}
		gen, err = r.bumpGeneration(ctx, tx, svc)
		return err
	}); err != nil {
		return err
	}
	r.notify(svc, gen)
	return nil
}

// ErrRuleUnattached is EnableIfAttached's refusal: the rule exists but no
// phase links it, and an enabled rule attached to no phase is served to every
// instance of its service at once.
var ErrRuleUnattached = errors.New("store: rule is attached to no phase")

// SetEnabled sets the rule's enabled flag in one statement, always writing
// (even when the flag already has that value), and bumps the rule version and
// the rule's service generation in the same transaction, as Update does, so
// the service's held polls are woken after the commit. ErrNotFound when no
// rule has the id.
func (r *RuleRepo) SetEnabled(ctx context.Context, id string, enabled bool) error {
	return r.switchEnabled(ctx, id, `
		UPDATE rules SET enabled = $2, updated_at = now()
		WHERE id = $1
		RETURNING service`, enabled)
}

// Touch stamps the rule's updated_at and bumps the rule version and the
// rule's service generation, like SetEnabled, without writing any other
// column. It is for a change the rule's instances must pick up that lives
// outside the rule's row (its fault spec's params). ErrNotFound when no rule
// has the id.
func (r *RuleRepo) Touch(ctx context.Context, id string) error {
	return r.switchEnabled(ctx, id, `
		UPDATE rules SET updated_at = now()
		WHERE id = $1
		RETURNING service`)
}

// EnableIfAttached enables the rule only if at least one phase links it, in
// one statement; the rule version and its service's generation are bumped as
// by SetEnabled. ErrNotFound when no rule has the id, ErrRuleUnattached when
// it exists but no phase links it (it is then left as it was). The phase
// links read are key-share locked, so an experiment delete that removes them
// either commits before (the rule is not enabled) or waits for this commit and
// then removes them: the rule is then enabled and attached to no phase, so
// served to every instance of its service, until its owner switches it off.
// The demo's worker does at its next status poll, which finds the experiment
// gone and ends the run with its rule off.
func (r *RuleRepo) EnableIfAttached(ctx context.Context, id string) error {
	return r.switchEnabled(ctx, id, `
		UPDATE rules SET enabled = true, updated_at = now()
		WHERE id = $1
		  AND EXISTS (SELECT 1 FROM phase_rules WHERE rule_id = $1 FOR KEY SHARE)
		RETURNING service`)
}

// switchEnabled runs one UPDATE ... RETURNING service on the rule and bumps
// like Update. When the UPDATE matched no row it tells a missing rule
// (ErrNotFound) from one the UPDATE's condition excluded (ErrRuleUnattached).
func (r *RuleRepo) switchEnabled(ctx context.Context, id, query string, args ...any) error {
	var svc string
	var gen uint64
	if err := execTx(ctx, r.db, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, query, append([]any{id}, args...)...).Scan(&svc)
		if errors.Is(err, sql.ErrNoRows) {
			var exists bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM rules WHERE id = $1)`, id).Scan(&exists); err != nil {
				return fmt.Errorf("switch rule: check existence: %w", err)
			}
			if !exists {
				return ErrNotFound
			}
			return ErrRuleUnattached
		}
		if err != nil {
			return fmt.Errorf("switch rule: %w", err)
		}
		if err := r.bumpVersion(ctx, tx); err != nil {
			return err
		}
		gen, err = r.bumpGeneration(ctx, tx, svc)
		return err
	}); err != nil {
		return err
	}
	r.notify(svc, gen)
	return nil
}

// List returns all rules ordered by priority (desc), then creation time, then id.
func (r *RuleRepo) List(ctx context.Context) ([]*model.Rule, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, name, service, enabled, priority, injection_point,
			match_labels, action_type, fault_spec_id, fault_composition_id,
			cachebox_mode, cachebox_key_strategy, mode, start_policy, created_at, updated_at
		FROM rules ORDER BY priority DESC, created_at, id`)
	if err != nil {
		return nil, fmt.Errorf("list rules: %w", err)
	}
	defer rows.Close()

	return r.scanRules(rows)
}

// ForService returns the enabled rules a service's SDK should currently enforce,
// ordered by priority (desc), then creation time, then id. The order is total on
// purpose: the SDK evaluates equal-priority rules in the order delivered and the
// materialized document's ETag hashes that order, but a tie left to the scan
// follows physical position, which every UPDATE and the choice of plan change.
//
// This is the authoritative poll set: the SDK reconciles to EXACTLY this array,
// so the query is phase-aware (M4) — a rule is served iff it is attached to NO
// experiment phase, OR attached to a phase that is currently 'running' in an
// experiment that is 'running' too. A phase-scoped fault rule is therefore
// dark during the baseline (its phase pending) and stops the instant the
// measurement window ends ('running' only, deliberately NOT 'draining'), so it
// neither corrupts the baseline delta nor gets resurrected after finishPhase
// clears it. The experiment gate covers a cancel or stop that fails after the
// experiment's terminal CAS: its phase stays 'running', and without the gate
// its rules would be served for ever, since nothing revisits that phase.
//
// Each rule also carries the running phase it is served through (ServedPhaseID
// and ServedExperimentID, empty for a rule attached to no phase), which the
// compiler turns into a cache-box rule's context. A rule on several running
// phases is still one row, under the first of them in the order running phases
// are considered everywhere else (newest-started, a missing start time last,
// then id: ListRunningPhases), so it names the phase the synthesized cache-box
// rule names when the attached running phases involve its service. The join is
// LIMIT 1 per rule for that reason; it must never multiply rows, which would
// deliver the rule once per phase.
func (r *RuleRepo) ForService(ctx context.Context, service string) ([]*model.Rule, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT r.id, r.name, r.service, r.enabled, r.priority, r.injection_point,
			r.match_labels, r.action_type, r.fault_spec_id, r.fault_composition_id,
			r.cachebox_mode, r.cachebox_key_strategy, r.mode, r.start_policy, r.created_at, r.updated_at,
			rp.id, rp.experiment_id
		FROM rules r
		LEFT JOIN LATERAL (
			SELECT p.id, p.experiment_id
			FROM phase_rules pr
			JOIN experiment_phases p ON p.id = pr.phase_id
			JOIN experiments e ON e.id = p.experiment_id AND e.status = 'running'
			WHERE pr.rule_id = r.id AND p.status = 'running'
			ORDER BY p.started_at DESC NULLS LAST, p.id
			LIMIT 1) rp ON true
		WHERE r.service = $1 AND r.enabled = true
		  AND ( rp.id IS NOT NULL
		        OR NOT EXISTS (SELECT 1 FROM phase_rules pr WHERE pr.rule_id = r.id) )
		ORDER BY r.priority DESC, r.created_at, r.id`, service)
	if err != nil {
		return nil, fmt.Errorf("rules for service: %w", err)
	}
	defer rows.Close()

	return r.scanServedRules(rows)
}

// EnabledForService returns every enabled rule targeting service, ordered by
// priority (desc), then creation time, then id. This is the instance-scoped view
// the SDK instance detail reports as active_rule_ids and the kill-switch disables.
// Unlike ForService it is deliberately NOT phase-gated: a rule attached to a
// pending phase is dark today but goes live the moment its phase starts, so a
// kill-switch that skipped it would only be a pause.
func (r *RuleRepo) EnabledForService(ctx context.Context, service string) ([]*model.Rule, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, name, service, enabled, priority, injection_point,
			match_labels, action_type, fault_spec_id, fault_composition_id,
			cachebox_mode, cachebox_key_strategy, mode, start_policy, created_at, updated_at
		FROM rules
		WHERE service = $1 AND enabled = true
		ORDER BY priority DESC, created_at, id`, service)
	if err != nil {
		return nil, fmt.Errorf("enabled rules for service: %w", err)
	}
	defer rows.Close()

	return r.scanRules(rows)
}

// Count returns the total number of rules.
func (r *RuleRepo) Count(ctx context.Context) (int, error) {
	var n int
	err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM rules`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count rules: %w", err)
	}
	return n, nil
}

// Version returns the current rule store version number.
func (r *RuleRepo) Version(ctx context.Context) (uint64, error) {
	var v uint64
	err := r.db.QueryRowContext(ctx,
		`SELECT version FROM rule_version WHERE id = 1`).Scan(&v)
	if err != nil {
		return 0, fmt.Errorf("read rule_version: %w", err)
	}
	return v, nil
}

// bumpVersion increments the rule_version counter within a transaction.
func (r *RuleRepo) bumpVersion(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx,
		`UPDATE rule_version SET version = version + 1 WHERE id = 1`)
	if err != nil {
		return fmt.Errorf("bump rule_version: %w", err)
	}
	return nil
}

// scanRule scans a single rule row.
func (r *RuleRepo) scanRule(row *sql.Row) (*model.Rule, error) {
	var rule model.Rule
	var injPoint, faultSpecID, faultCompID, cbMode, cbKeyStrategy sql.NullString
	var labelsJSON []byte

	err := row.Scan(
		&rule.ID, &rule.Name, &rule.Service, &rule.Enabled, &rule.Priority,
		&injPoint, &labelsJSON, &rule.Action.Type, &faultSpecID, &faultCompID,
		&cbMode, &cbKeyStrategy, &rule.Mode, &rule.StartPolicy, &rule.CreatedAt, &rule.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("scan rule: %w", err)
	}

	rule.Match.InjectionPoint = fromNullString(injPoint)
	populateRuleAction(&rule, faultSpecID, faultCompID, cbMode, cbKeyStrategy)

	if labelsJSON != nil {
		if err := jsonbScan(labelsJSON, &rule.Match.Labels); err != nil {
			return nil, fmt.Errorf("unmarshal match_labels: %w", err)
		}
	}

	return &rule, nil
}

// scanRules scans multiple rule rows.
func (r *RuleRepo) scanRules(rows *sql.Rows) ([]*model.Rule, error) {
	return scanRuleRows(rows, false)
}

// scanServedRules scans ForService's rows: the rule columns, then the running
// phase the rule is served through as (id, experiment_id), both NULL for a rule
// attached to no phase.
func (r *RuleRepo) scanServedRules(rows *sql.Rows) ([]*model.Rule, error) {
	return scanRuleRows(rows, true)
}

// scanRuleRows scans rule rows; served says the query selects the served phase's
// two columns after the rule's own.
func scanRuleRows(rows *sql.Rows, served bool) ([]*model.Rule, error) {
	var result []*model.Rule
	for rows.Next() {
		var rule model.Rule
		var injPoint, faultSpecID, faultCompID, cbMode, cbKeyStrategy sql.NullString
		var servedPhaseID, servedExperimentID sql.NullString
		var labelsJSON []byte

		dest := []any{
			&rule.ID, &rule.Name, &rule.Service, &rule.Enabled, &rule.Priority,
			&injPoint, &labelsJSON, &rule.Action.Type, &faultSpecID, &faultCompID,
			&cbMode, &cbKeyStrategy, &rule.Mode, &rule.StartPolicy, &rule.CreatedAt, &rule.UpdatedAt,
		}
		if served {
			dest = append(dest, &servedPhaseID, &servedExperimentID)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("scan rule row: %w", err)
		}

		rule.Match.InjectionPoint = fromNullString(injPoint)
		rule.ServedPhaseID = fromNullString(servedPhaseID)
		rule.ServedExperimentID = fromNullString(servedExperimentID)
		populateRuleAction(&rule, faultSpecID, faultCompID, cbMode, cbKeyStrategy)

		if labelsJSON != nil {
			if err := jsonbScan(labelsJSON, &rule.Match.Labels); err != nil {
				return nil, fmt.Errorf("unmarshal match_labels: %w", err)
			}
		}

		result = append(result, &rule)
	}
	return result, rows.Err()
}

func populateRuleAction(rule *model.Rule, faultSpecID, faultCompID, cbMode, cbKeyStrategy sql.NullString) {
	rule.Action.FaultSpecID = fromNullString(faultSpecID)
	rule.Action.FaultCompID = fromNullString(faultCompID)
	if cbMode.Valid {
		rule.Action.CacheBox = &model.CacheBoxRuleConfig{
			Mode:        cbMode.String,
			KeyStrategy: fromNullString(cbKeyStrategy),
		}
	}
}
