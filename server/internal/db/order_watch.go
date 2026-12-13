package db

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jmoiron/sqlx"
	"github.com/ovh-buy/server/internal/types"
)

// ErrOrderWatchAccountStale 表示目标账户已被删除，或同一账户 ID 的凭据/区域已变更。
var ErrOrderWatchAccountStale = errors.New("order watch account deleted or credentials changed")

// OrderWatchAccountFingerprint 计算账户的区域 + 完整三元组凭据摘要（含 ConsumerKey / AppSecret，不存明文密钥），
// 用于在同一事务内识别同 ID 换号（包括仅更换同应用下的 ConsumerKey）或改区。
func OrderWatchAccountFingerprint(acc types.OVHAccount) string {
	raw := strings.Join([]string{
		strings.TrimSpace(acc.Endpoint),
		strings.TrimSpace(acc.Zone),
		strings.TrimSpace(acc.AppKey),
		strings.TrimSpace(acc.AppSecret),
		strings.TrimSpace(acc.ConsumerKey),
	}, "\x00")
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:16])
}

// verifyAccountMatchesTx 在同一 SQLite 事务内以 ovh_accounts 表的实时权威身份为栅栏：
//   - 若账户行已被删除，返回 ErrOrderWatchAccountStale；
//   - 若调用方传入了预期指纹 wantFP，解密比对当前 ovh_accounts 的完整凭据指纹；一旦不一致（包括新监听尚未跑起之前的窗口），
//     立即返回 ErrOrderWatchAccountStale，绝不允许旧代次调用方清理、建基线或写快照。
func verifyAccountMatchesTx(tx *sqlx.Tx, accountID, wantFP string) error {
	var r accountRow
	if err := tx.Get(&r, `SELECT * FROM ovh_accounts WHERE id = ?`, accountID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrOrderWatchAccountStale
		}
		return fmt.Errorf("check account exists %s: %w", accountID, err)
	}
	if wantFP != "" {
		dbAcc := rowToAccount(r)
		if OrderWatchAccountFingerprint(dbAcc) != wantFP {
			return ErrOrderWatchAccountStale
		}
	}
	return nil
}

// OrderWatchSnapshot 记录单个 OVH 订单最近一次已知状态、交付阶段、历史事件键及有界待投递通知。
type OrderWatchSnapshot struct {
	AccountID      string
	OrderID        string
	OrderDate      string
	ExpirationDate string
	OrderURL       string
	Summary        string
	PriceText      string
	Status         string
	Steps          map[string]string
	Events         []string
	FollowUpSeeded bool
	PendingNotice  string
	Terminal       bool
	UpdatedAt      string
}

type orderWatchRow struct {
	AccountID      string `db:"account_id"`
	OrderID        string `db:"order_id"`
	OrderDate      string `db:"order_date"`
	ExpirationDate string `db:"expiration_date"`
	OrderURL       string `db:"order_url"`
	Summary        string `db:"summary"`
	PriceText      string `db:"price_text"`
	Status         string `db:"status"`
	StepsJSON      string `db:"steps_json"`
	EventsJSON     string `db:"events_json"`
	FollowUpSeeded int    `db:"followup_seeded"`
	PendingNotice  string `db:"pending_notice"`
	Terminal       int    `db:"terminal"`
	UpdatedAt      string `db:"updated_at"`
}

// IsOrderWatchAccountSeeded 查询账户是否已完成首次基线初始化。
func (db *DB) IsOrderWatchAccountSeeded(accountID string) (bool, error) {
	var seededAt string
	err := db.Get(&seededAt, `SELECT seeded_at FROM order_watch_accounts WHERE account_id = ?`, accountID)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check order watch account seeded %s: %w", accountID, err)
	}
	return seededAt != "", nil
}

// EnsureOrderWatchAccountFresh 在同一事务内以 ovh_accounts 当前身份校验调用方，并维护基线代次：
//   - 若账户已删除，或调用方持有的 acc 与 ovh_accounts 当前凭据/区域不一致（旧快照），立即返回 ErrOrderWatchAccountStale 且一行不改；
//   - 若当前权威指纹与 order_watch_accounts.account_fp 不一致（同 ID 换号/换 ConsumerKey/改区），清空旧订单快照并绑定新指纹（seeded_at=”）；
//   - 首次初始化（尚无 order_watch_accounts 行）时同样预先登记 (account_id, seeded_at=”, account_fp=wantFP)，使部分基线快照也严格绑定当前代次。
func (db *DB) EnsureOrderWatchAccountFresh(acc types.OVHAccount) (seeded bool, reset bool, err error) {
	tx, err := db.Beginx()
	if err != nil {
		return false, false, err
	}
	defer tx.Rollback()

	wantFP := OrderWatchAccountFingerprint(acc)
	if err := verifyAccountMatchesTx(tx, acc.ID, wantFP); err != nil {
		return false, false, err
	}

	var row struct {
		SeededAt  string `db:"seeded_at"`
		AccountFP string `db:"account_fp"`
	}
	err = tx.Get(&row, `SELECT seeded_at, account_fp FROM order_watch_accounts WHERE account_id = ?`, acc.ID)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := tx.Exec(`DELETE FROM order_watch_orders WHERE account_id = ?`, acc.ID); err != nil {
			return false, false, fmt.Errorf("clear unseeded order watch orders %s: %w", acc.ID, err)
		}
		if _, err := tx.Exec(
			`INSERT INTO order_watch_accounts (account_id, seeded_at, account_fp) VALUES (?, '', ?)`,
			acc.ID, wantFP,
		); err != nil {
			return false, false, fmt.Errorf("init order watch account fp %s: %w", acc.ID, err)
		}
		if err := tx.Commit(); err != nil {
			return false, false, err
		}
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("check order watch account %s: %w", acc.ID, err)
	}
	if row.AccountFP != "" && row.AccountFP != wantFP {
		if _, err := tx.Exec(`DELETE FROM order_watch_orders WHERE account_id = ?`, acc.ID); err != nil {
			return false, false, fmt.Errorf("clear stale order watch orders %s: %w", acc.ID, err)
		}
		if _, err := tx.Exec(
			`UPDATE order_watch_accounts SET seeded_at = '', account_fp = ? WHERE account_id = ?`,
			wantFP, acc.ID,
		); err != nil {
			return false, false, fmt.Errorf("reset order watch account fp %s: %w", acc.ID, err)
		}
		if err := tx.Commit(); err != nil {
			return false, false, err
		}
		return false, true, nil
	}
	if row.AccountFP == "" {
		if _, err := tx.Exec(`UPDATE order_watch_accounts SET account_fp = ? WHERE account_id = ?`, wantFP, acc.ID); err != nil {
			return false, false, fmt.Errorf("backfill order watch account_fp %s: %w", acc.ID, err)
		}
		if err := tx.Commit(); err != nil {
			return false, false, err
		}
	}
	return row.SeededAt != "", false, nil
}

// MarkOrderWatchAccountSeeded 标记账户已完成订单基线初始化（要求账户仍存在于 ovh_accounts）。
func (db *DB) MarkOrderWatchAccountSeeded(accountID, seededAt string) error {
	return db.MarkOrderWatchAccountSeededWithFP(accountID, "", seededAt)
}

// MarkOrderWatchAccountSeededWithFP 在事务内对照 ovh_accounts 当前权威身份核验指纹无误后，标记账户完成基线初始化。
func (db *DB) MarkOrderWatchAccountSeededWithFP(accountID, accountFP, seededAt string) error {
	tx, err := db.Beginx()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := verifyAccountMatchesTx(tx, accountID, accountFP); err != nil {
		return err
	}
	var existingFP string
	if err := tx.Get(&existingFP, `SELECT account_fp FROM order_watch_accounts WHERE account_id = ?`, accountID); err == nil {
		if accountFP != "" && existingFP != "" && existingFP != accountFP {
			return ErrOrderWatchAccountStale
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("check existing seed fp %s: %w", accountID, err)
	}

	if _, err := tx.Exec(
		`INSERT INTO order_watch_accounts (account_id, seeded_at, account_fp) VALUES (?, ?, ?)
		 ON CONFLICT(account_id) DO UPDATE SET seeded_at = excluded.seeded_at, account_fp = CASE WHEN excluded.account_fp != '' THEN excluded.account_fp ELSE order_watch_accounts.account_fp END`,
		accountID, seededAt, accountFP,
	); err != nil {
		return fmt.Errorf("mark order watch account seeded %s: %w", accountID, err)
	}
	return tx.Commit()
}

// ListOrderWatchSnapshots 读取指定账户下的全部订单监听快照（按 order_id 索引）。
func (db *DB) ListOrderWatchSnapshots(accountID string) (map[string]OrderWatchSnapshot, error) {
	var rows []orderWatchRow
	err := db.Select(&rows, `
		SELECT account_id, order_id, order_date, expiration_date, order_url, summary, price_text,
		       status, steps_json, events_json, followup_seeded, pending_notice, terminal, updated_at
		FROM order_watch_orders
		WHERE account_id = ?
	`, accountID)
	if err != nil {
		return nil, fmt.Errorf("list order watch snapshots %s: %w", accountID, err)
	}
	out := make(map[string]OrderWatchSnapshot, len(rows))
	for _, r := range rows {
		steps := map[string]string{}
		if r.StepsJSON != "" {
			_ = json.Unmarshal([]byte(r.StepsJSON), &steps)
		}
		if steps == nil {
			steps = map[string]string{}
		}
		var events []string
		if r.EventsJSON != "" {
			_ = json.Unmarshal([]byte(r.EventsJSON), &events)
		}
		if events == nil {
			events = []string{}
		}
		out[r.OrderID] = OrderWatchSnapshot{
			AccountID:      r.AccountID,
			OrderID:        r.OrderID,
			OrderDate:      r.OrderDate,
			ExpirationDate: r.ExpirationDate,
			OrderURL:       r.OrderURL,
			Summary:        r.Summary,
			PriceText:      r.PriceText,
			Status:         r.Status,
			Steps:          steps,
			Events:         events,
			FollowUpSeeded: r.FollowUpSeeded != 0,
			PendingNotice:  r.PendingNotice,
			Terminal:       r.Terminal == 1,
			UpdatedAt:      r.UpdatedAt,
		}
	}
	return out, nil
}

// UpsertOrderWatchSnapshot 插入或更新单个订单的监听快照（默认对未显式指定 FollowUpSeeded 的调用视为已建时间线基线）。
func (db *DB) UpsertOrderWatchSnapshot(s OrderWatchSnapshot) error {
	if !s.FollowUpSeeded && len(s.Steps) == 0 && len(s.Events) == 0 {
		s.FollowUpSeeded = true
	}
	return db.UpsertOrderWatchSnapshotWithFP("", s)
}

// UpsertOrderWatchSnapshotWithFP 在事务内对照 ovh_accounts 当前权威身份核验无误后写入快照。
func (db *DB) UpsertOrderWatchSnapshotWithFP(accountFP string, s OrderWatchSnapshot) error {
	steps := s.Steps
	if steps == nil {
		steps = map[string]string{}
	}
	stepsRaw, err := json.Marshal(steps)
	if err != nil {
		return fmt.Errorf("marshal order watch steps: %w", err)
	}
	events := s.Events
	if events == nil {
		events = []string{}
	}
	eventsRaw, err := json.Marshal(events)
	if err != nil {
		return fmt.Errorf("marshal order watch events: %w", err)
	}

	tx, err := db.Beginx()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := verifyAccountMatchesTx(tx, s.AccountID, accountFP); err != nil {
		return err
	}
	if accountFP != "" {
		var existingFP string
		if err := tx.Get(&existingFP, `SELECT account_fp FROM order_watch_accounts WHERE account_id = ?`, s.AccountID); err == nil {
			if existingFP != "" && existingFP != accountFP {
				return ErrOrderWatchAccountStale
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check account fp before snapshot %s: %w", s.AccountID, err)
		}
	}

	row := orderWatchRow{
		AccountID:      s.AccountID,
		OrderID:        s.OrderID,
		OrderDate:      s.OrderDate,
		ExpirationDate: s.ExpirationDate,
		OrderURL:       s.OrderURL,
		Summary:        s.Summary,
		PriceText:      s.PriceText,
		Status:         s.Status,
		StepsJSON:      string(stepsRaw),
		EventsJSON:     string(eventsRaw),
		FollowUpSeeded: boolInt(s.FollowUpSeeded),
		PendingNotice:  s.PendingNotice,
		Terminal:       boolInt(s.Terminal),
		UpdatedAt:      s.UpdatedAt,
	}
	_, err = tx.NamedExec(`
		INSERT INTO order_watch_orders (
			account_id, order_id, order_date, expiration_date, order_url, summary, price_text,
			status, steps_json, events_json, followup_seeded, pending_notice, terminal, updated_at
		) VALUES (
			:account_id, :order_id, :order_date, :expiration_date, :order_url, :summary, :price_text,
			:status, :steps_json, :events_json, :followup_seeded, :pending_notice, :terminal, :updated_at
		)
		ON CONFLICT(account_id, order_id) DO UPDATE SET
			order_date      = excluded.order_date,
			expiration_date = excluded.expiration_date,
			order_url       = excluded.order_url,
			summary         = excluded.summary,
			price_text      = excluded.price_text,
			status          = excluded.status,
			steps_json      = excluded.steps_json,
			events_json     = excluded.events_json,
			followup_seeded = excluded.followup_seeded,
			pending_notice  = excluded.pending_notice,
			terminal        = excluded.terminal,
			updated_at      = excluded.updated_at
	`, row)
	if err != nil {
		return fmt.Errorf("upsert order watch snapshot %s/%s: %w", s.AccountID, s.OrderID, err)
	}
	return tx.Commit()
}

// ClearOrderWatchPendingNoticesWithFP 在通知成功送达后，在同一事务内核验账户身份并批量清除待投递通知字段。
func (db *DB) ClearOrderWatchPendingNoticesWithFP(accountID, accountFP string, orderIDs []string) error {
	if len(orderIDs) == 0 {
		return nil
	}
	tx, err := db.Beginx()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := verifyAccountMatchesTx(tx, accountID, accountFP); err != nil {
		return err
	}
	for _, oid := range orderIDs {
		if _, err := tx.Exec(
			`UPDATE order_watch_orders SET pending_notice = '' WHERE account_id = ? AND order_id = ?`,
			accountID, oid,
		); err != nil {
			return fmt.Errorf("clear pending notice %s/%s: %w", accountID, oid, err)
		}
	}
	return tx.Commit()
}
