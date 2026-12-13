package db

import (
	"encoding/json"
	"fmt"

	"github.com/ovh-buy/server/internal/types"
)

// queueRow 是表结构的一一对应（snake_case 列名 + JSON 列做 string）
type queueRow struct {
	Duration           string  `db:"duration"`
	ID                 string  `db:"id"`
	AccountID          string  `db:"account_id"`
	PlanCode           string  `db:"plan_code"`
	Datacenter         string  `db:"datacenter"`
	OptionsJSON        string  `db:"options"`
	Status             string  `db:"status"`
	CreatedAt          string  `db:"created_at"`
	UpdatedAt          string  `db:"updated_at"`
	RetryInterval      int     `db:"retry_interval"`
	RetryCount         int     `db:"retry_count"`
	FailureCount       int     `db:"failure_count"`
	MaxRetries         int     `db:"max_retries"`
	LastCheckTime      float64 `db:"last_check_time"`
	QuickOrder         int     `db:"quick_order"`
	Priority           int     `db:"priority"`
	FromTelegram       int     `db:"from_telegram"`
	ConfigSniperTaskID string  `db:"config_sniper_task_id"`
	AutoPay            int     `db:"auto_pay"`
	Preorder           int     `db:"preorder"`
	PreorderWaitStock  int     `db:"preorder_wait_stock"`
	Coupon             string  `db:"coupon"`
	OrderGroup         string  `db:"order_group"`
	GroupLimit         int     `db:"group_limit"`
	StopReason         string  `db:"stop_reason"`
}

func rowToQueueItem(r queueRow) (types.QueueItem, error) {
	var opts []string
	if r.OptionsJSON != "" {
		if err := json.Unmarshal([]byte(r.OptionsJSON), &opts); err != nil {
			return types.QueueItem{}, fmt.Errorf("queue %s options: %w", r.ID, err)
		}
	}
	if opts == nil {
		opts = []string{}
	}
	return types.QueueItem{
		ID:                 r.ID,
		AccountID:          r.AccountID,
		Duration:           r.Duration,
		PlanCode:           r.PlanCode,
		Datacenter:         r.Datacenter,
		Options:            opts,
		Status:             r.Status,
		CreatedAt:          r.CreatedAt,
		UpdatedAt:          r.UpdatedAt,
		RetryInterval:      r.RetryInterval,
		RetryCount:         r.RetryCount,
		FailureCount:       r.FailureCount,
		MaxRetries:         r.MaxRetries,
		LastCheckTime:      r.LastCheckTime,
		QuickOrder:         r.QuickOrder == 1,
		Priority:           r.Priority,
		FromTelegram:       r.FromTelegram == 1,
		ConfigSniperTaskID: r.ConfigSniperTaskID,
		AutoPay:            r.AutoPay == 1,
		Preorder:           r.Preorder == 1,
		PreorderWaitStock:  r.Preorder == 1 && r.PreorderWaitStock == 1,
		Coupon:             r.Coupon,
		OrderGroup:         r.OrderGroup,
		GroupLimit:         r.GroupLimit,
		StopReason:         r.StopReason,
	}, nil
}

func queueItemToRow(q types.QueueItem) (queueRow, error) {
	if q.Options == nil {
		q.Options = []string{}
	}
	optsJSON, err := json.Marshal(q.Options)
	if err != nil {
		return queueRow{}, err
	}
	bi := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	return queueRow{
		ID:                 q.ID,
		AccountID:          q.AccountID,
		Duration:           q.Duration,
		PlanCode:           q.PlanCode,
		Datacenter:         q.Datacenter,
		OptionsJSON:        string(optsJSON),
		Status:             q.Status,
		CreatedAt:          q.CreatedAt,
		UpdatedAt:          q.UpdatedAt,
		RetryInterval:      q.RetryInterval,
		RetryCount:         q.RetryCount,
		FailureCount:       q.FailureCount,
		MaxRetries:         q.MaxRetries,
		LastCheckTime:      q.LastCheckTime,
		QuickOrder:         bi(q.QuickOrder),
		Priority:           q.Priority,
		FromTelegram:       bi(q.FromTelegram),
		ConfigSniperTaskID: q.ConfigSniperTaskID,
		AutoPay:            bi(q.AutoPay),
		Preorder:           bi(q.Preorder),
		PreorderWaitStock:  bi(q.Preorder && q.PreorderWaitStock),
		Coupon:             q.Coupon,
		OrderGroup:         q.OrderGroup,
		GroupLimit:         q.GroupLimit,
		StopReason:         q.StopReason,
	}, nil
}

// ListQueue 纯只读读取全部队列任务（不执行任何隐式写库副作用）。
func (db *DB) ListQueue() ([]types.QueueItem, error) {
	var rows []queueRow
	if err := db.Select(&rows, `SELECT * FROM queue ORDER BY created_at`); err != nil {
		return nil, fmt.Errorf("list queue: %w", err)
	}
	out := make([]types.QueueItem, 0, len(rows))
	for _, r := range rows {
		item, err := rowToQueueItem(r)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

// splitGroupLimits 将队列中合计组的配额上限分为两类：
//   - activeLimits：存在至少一条未完成活动任务（status != "completed"）的组，其上限为当前权威值（UPSERT 覆盖更新）；
//   - completedOnlyLimits：整组仅剩已完成任务的组，其行上的 GroupLimit 可能是缩量前的历史值，
//     只允许在 queue_order_groups 尚无登记行时做首次初始化（INSERT OR IGNORE），绝不覆盖已登记的权威缩量值。
func splitGroupLimits(items []types.QueueItem) (activeLimits map[string]int, completedOnlyLimits map[string]int) {
	activeLimits = make(map[string]int)
	completedOnlyLimits = make(map[string]int)
	for _, q := range items {
		if q.OrderGroup != "" && q.GroupLimit > 0 && q.Status != "completed" {
			activeLimits[q.OrderGroup] = q.GroupLimit
		}
	}
	for _, q := range items {
		if q.OrderGroup != "" && q.GroupLimit > 0 && q.Status == "completed" {
			if _, hasActive := activeLimits[q.OrderGroup]; !hasActive {
				completedOnlyLimits[q.OrderGroup] = q.GroupLimit
			}
		}
	}
	return activeLimits, completedOnlyLimits
}

// ReconcileOrderGroupLimits 仅在受控启动阶段调用：将 queue 表中的权威活动组上限同步至 queue_order_groups（仅含历史完成行的组不覆盖已有登记值）。
func (db *DB) ReconcileOrderGroupLimits() error {
	tx, err := db.Beginx()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var rows []queueRow
	if err := tx.Select(&rows, `SELECT * FROM queue ORDER BY created_at`); err != nil {
		return fmt.Errorf("reconcile list queue: %w", err)
	}
	items := make([]types.QueueItem, 0, len(rows))
	for _, r := range rows {
		it, err := rowToQueueItem(r)
		if err != nil {
			return err
		}
		items = append(items, it)
	}
	activeLimits, completedOnlyLimits := splitGroupLimits(items)
	for grp, limit := range activeLimits {
		if _, err := tx.Exec(
			`INSERT INTO queue_order_groups(id, max_orders) VALUES(?, ?)
			 ON CONFLICT(id) DO UPDATE SET max_orders = excluded.max_orders`,
			grp, limit,
		); err != nil {
			return fmt.Errorf("reconcile order group %s: %w", grp, err)
		}
	}
	for grp, limit := range completedOnlyLimits {
		if _, err := tx.Exec(
			`INSERT OR IGNORE INTO queue_order_groups(id, max_orders) VALUES(?, ?)`,
			grp, limit,
		); err != nil {
			return fmt.Errorf("reconcile completed order group %s: %w", grp, err)
		}
	}
	return tx.Commit()
}

// ReplaceQueue 用给定列表覆盖整张表，并在同一事务内按活动成员权威上限同步 queue_order_groups。
func (db *DB) ReplaceQueue(items []types.QueueItem) error {
	return db.ReplaceQueueWithGroupLimit(items, "", 0)
}

// ReplaceQueueWithGroupLimit 在单个 SQLite 事务内重写 queue 并显式写入（含首次登记 UPSERT）权威合计组上限。
func (db *DB) ReplaceQueueWithGroupLimit(items []types.QueueItem, explicitGroup string, explicitLimit int) error {
	tx, err := db.Beginx()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM queue`); err != nil {
		return fmt.Errorf("clear queue: %w", err)
	}
	for _, q := range items {
		r, err := queueItemToRow(q)
		if err != nil {
			return err
		}
		_, err = tx.NamedExec(`
			INSERT INTO queue
			(id, account_id, duration, plan_code, datacenter, options, status, created_at, updated_at,
			 retry_interval, retry_count, failure_count, max_retries, last_check_time,
			 quick_order, priority, from_telegram, config_sniper_task_id, auto_pay, preorder, preorder_wait_stock, coupon, order_group, group_limit, stop_reason)
			VALUES
			(:id, :account_id, :duration, :plan_code, :datacenter, :options, :status, :created_at, :updated_at,
			 :retry_interval, :retry_count, :failure_count, :max_retries, :last_check_time,
			 :quick_order, :priority, :from_telegram, :config_sniper_task_id, :auto_pay, :preorder, :preorder_wait_stock, :coupon, :order_group, :group_limit, :stop_reason)
		`, r)
		if err != nil {
			return fmt.Errorf("insert queue %s: %w", q.ID, err)
		}
	}
	activeLimits, completedOnlyLimits := splitGroupLimits(items)
	if explicitGroup != "" && explicitLimit > 0 {
		activeLimits[explicitGroup] = explicitLimit
		delete(completedOnlyLimits, explicitGroup)
	}
	for grp, limit := range activeLimits {
		if _, err := tx.Exec(
			`INSERT INTO queue_order_groups(id, max_orders) VALUES(?, ?)
			 ON CONFLICT(id) DO UPDATE SET max_orders = excluded.max_orders`,
			grp, limit,
		); err != nil {
			return fmt.Errorf("sync order group limit %s: %w", grp, err)
		}
	}
	for grp, limit := range completedOnlyLimits {
		if _, err := tx.Exec(
			`INSERT OR IGNORE INTO queue_order_groups(id, max_orders) VALUES(?, ?)`,
			grp, limit,
		); err != nil {
			return fmt.Errorf("init completed order group limit %s: %w", grp, err)
		}
	}
	return tx.Commit()
}

// DeleteQueueItem 按 id 删除单条
func (db *DB) DeleteQueueItem(id string) error {
	_, err := db.Exec(`DELETE FROM queue WHERE id = ?`, id)
	return err
}

// ClearQueue 清空队列，返回删了多少条
func (db *DB) ClearQueue() (int64, error) {
	res, err := db.Exec(`DELETE FROM queue`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
