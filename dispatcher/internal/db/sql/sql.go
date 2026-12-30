package sql

import (
	"context"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"time"
)

type Database struct {
	db *gorm.DB
}

type Channel struct {
	Code      string    `gorm:"code" json:"code"`
	Enabled   bool      `gorm:"enabled" json:"enabled"`
	CreatedAt time.Time `gorm:"created_at" json:"created_at"`
}

type UserSubscriptions struct {
	ID         int64     `gorm:"id,omitempty" json:"id,omitempty"`
	UserId     int64     `gorm:"user_id" json:"user_id"`
	Channel    string    `gorm:"channel" json:"channel"`
	Active     bool      `gorm:"active" json:"active"`
	Target     string    `gorm:"target" json:"target"`
	LastSeenAt time.Time `gorm:"last_seen_at" json:"last_seen_at"`
	UpdatedAt  time.Time `gorm:"updated_at" json:"updated_at"`
	CreatedAt  time.Time `gorm:"created_at" json:"created_at"`
}

type UserWallet struct {
	ID        int64     `gorm:"AUTO_INCREMENT" json:"id,omitempty"`
	UserID    int64     `gorm:"user_id" json:"user_id"`
	ChainID   int64     `gorm:"chain_id" json:"chain_id"`
	Address   string    `gorm:"address" json:"address"`
	Deleted   bool      `gorm:"deleted" json:"deleted"`
	UpdatedAt time.Time `gorm:"updated_at" json:"updated_at"`
	CreatedAt time.Time `gorm:"created_at" json:"created_at"`
	DeletedAt time.Time `gorm:"deleted_at" json:"deleted_at"`
}

type UserTransaction struct {
	ID        int64     `gorm:"AUTO_INCREMENT" json:"id,omitempty"`
	EventID   string    `gorm:"event_id" json:"event_id"`
	WalletID  int64     `gorm:"wallet_id" json:"wallet_id"`
	UserID    int64     `gorm:"user_id" json:"user_id"`
	ChainID   int64     `gorm:"chain_id" json:"chain_id"`
	TxHash    string    `gorm:"tx_hash" json:"tx_hash"`
	Type      string    `gorm:"type" json:"type"`
	Direction string    `gorm:"direction" json:"direction"`
	FromAddr  string    `gorm:"from_addr" json:"from_addr"`
	ToAddr    string    `gorm:"to_addr" json:"to_addr"`
	Token     string    `gorm:"token" json:"token"`
	Value     string    `gorm:"value" json:"value"`
	BlockTime time.Time `gorm:"block_time" json:"block_time"`
	CreatedAt time.Time `gorm:"created_at" json:"created_at"`
}

type Deliveries struct {
	ID             int64     `gorm:"AUTO_INCREMENT" json:"id,omitempty"`
	UserTxID       int64     `gorm:"user_tx_id" json:"user_tx_id"`
	SubscriptionID int64     `gorm:"subscription_id" json:"subscription_id"`
	Channel        string    `gorm:"channel" json:"channel"`
	Status         string    `gorm:"status" json:"status"`
	Attempts       int64     `gorm:"attempts" json:"attempts"`
	NextAttemptAt  time.Time `gorm:"next_attempt_at" json:"next_attempt_at"`
	LockedBy       string    `gorm:"locked_by" json:"locked_by"`
	LockedUntil    time.Time `gorm:"locked_until" json:"locked_until"`
	LastError      string    `gorm:"last_error" json:"last_error"`
	SentAt         time.Time `gorm:"sent_at" json:"sent_at"`
	CancelReason   string    `gorm:"column:cancel_reason"`
}

type ClaimedDelivery struct {
	ID                 int64     `gorm:"column:id"`
	UserID             int64     `gorm:"column:user_id"`
	Channel            string    `gorm:"column:channel"`
	Attempts           int       `gorm:"column:attempts"`
	Target             string    `gorm:"column:target"`
	WalletDeleted      bool      `gorm:"column:wallet_deleted"`
	SubscriptionActive bool      `gorm:"column:subscription_active"`
	ChannelEnabled     bool      `gorm:"column:channel_enabled"`
	ChainID            int64     `gorm:"column:chain_id"`
	TxHash             string    `gorm:"column:tx_hash"`
	Type               string    `gorm:"column:type"`
	Direction          string    `gorm:"column:direction"`
	FromAddr           string    `gorm:"column:from_addr"`
	ToAddr             string    `gorm:"column:to_addr"`
	Token              string    `gorm:"column:token"`
	Value              string    `gorm:"column:value"`
	BlockTime          time.Time `gorm:"column:block_time"`
}

type ClaimedDeliveryParams struct {
	Channel     string
	LockedBy    string
	Timeout     time.Duration
	Limit       int
	MaxAttempts int
}

type UpdateDeliveryParams struct {
	ID       int64
	LockedBy string
}

func (db *Database) ClaimDeliveries(ctx context.Context, params ClaimedDeliveryParams) ([]ClaimedDelivery, error) {
	cds := make([]ClaimedDelivery, 0)
	err := db.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		sub := tx.
			Select("id").
			Where("status = 'pending'").
			Where("channel = ?", params.Channel).
			Where("max_attempts < ?", params.MaxAttempts).
			Where("next_attempt_at <= now()").
			Where("locked_until is null or locked_until < now()").
			Order("next_attempt_at").
			Limit(params.Limit).
			Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"})
		ds := make([]Deliveries, 0)
		err := tx.Model(&ds).
			Clauses(clause.Returning{}).
			Where("id IN ?", sub).
			Updates(map[string]interface{}{
				"locked_by":    params.LockedBy,
				"locked_until": time.Now().Add(params.Timeout),
				"attempts":     gorm.Expr("attempts + 1"),
			}).Error
		if err != nil {
			return err
		}
		cIDs := make([]int64, len(ds))
		for i, d := range ds {
			cIDs[i] = d.ID
		}
		err = tx.Table("deliveries as d").
			Select("d.id, "+
				"t.user_id, "+
				"d.channel, "+
				"d.attempts, "+
				"s.target, "+
				"w.deleted as wallet_deleted, "+
				"s.active as subscription_active, "+
				"c.enabled as channel_enabled, "+
				"t.chain_id,"+
				"t.tx_hash, "+
				"t.type,"+
				"t.direction, "+
				"t.from_addr, "+
				"t.to_addr, "+
				"t.token, "+
				"t.value, "+
				"t.block_time").
			Joins("user_transaction t on t.id = d.user_tx_id").
			Joins("user_wallet w on w.id = t.wallet_id").
			Joins("user_subscription s on s.id = d.subscription").
			Joins("channel c on c.id = d.channel").
			Where("id IN (?)", cIDs).
			Scan(&cds).Error
		return err
	})
	return cds, err
}

func (db *Database) MarkSent(ctx context.Context, params UpdateDeliveryParams, sentAt time.Time) error {
	err := db.db.WithContext(ctx).Model(&Deliveries{}).
		Where("id = ? and locked_by = ?", params.ID, params.LockedBy).
		Updates(map[string]any{
			"status": "sent",
			"sentAt": sentAt,
		}).Error
	return err
}

func (db *Database) MarkExpired(ctx context.Context, params UpdateDeliveryParams) error {
	err := db.db.WithContext(ctx).Model(&Deliveries{}).
		Where("id = ? and locked_by = ?", params.ID, params.LockedBy).
		Updates(map[string]any{
			"status": "expired",
		}).Error
	return err
}

func (db *Database) MarkFailed(ctx context.Context, params UpdateDeliveryParams, lastError string) error {
	err := db.db.WithContext(ctx).Model(&Deliveries{}).
		Where("id = ? and locked_by = ?", params.ID, params.LockedBy).
		Updates(map[string]any{
			"status":     "failed",
			"last_error": lastError,
		}).Error
	return err
}

func (db *Database) ScheduleRetry(ctx context.Context, params UpdateDeliveryParams, lastError string, nextAttemptAt time.Time) error {
	err := db.db.WithContext(ctx).Model(&Deliveries{}).
		Where("id = ? and locked_by = ?", params.ID, params.LockedBy).
		Updates(map[string]any{
			"last_error":      lastError,
			"next_attempt_at": nextAttemptAt,
		}).Error
	return err
}

func (db *Database) MarkCancelled(ctx context.Context, params UpdateDeliveryParams, reason string) error {
	err := db.db.WithContext(ctx).Model(&Deliveries{}).
		Where("id = ? and locked_by = ?", params.ID, params.LockedBy).
		Updates(map[string]any{
			"status":        "cancelled",
			"cancel_reason": reason,
		}).Error
	return err
}
