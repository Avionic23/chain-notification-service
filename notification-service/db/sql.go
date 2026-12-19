package db

import (
	"context"
	"errors"
	"gorm.io/gorm"
	"time"
)

var ErrUniqueConstraint = errors.New("unique constraint")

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
	IsDeleted bool      `gorm:"is_deleted" json:"is_deleted"`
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
}

type NewTransfer struct {
	Tx       UserTransaction
	Channels []UserSubscriptions
}

func NewDatabase(url string) (*Database, error) {
	return &Database{}, nil
}

func (d *Database) GetUserWallet(ctx context.Context, chainID int64, addresses []string) ([]UserWallet, error) {
	walletAddrs := make([]UserWallet, 0)
	// select records by chainID, address, isDeleted = false
	return walletAddrs, nil
}

func (d *Database) SaveUserTransaction(ctx context.Context, transfer NewTransfer) error {
	// save user transaction and deliveries in one transaction
	err := d.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		err := tx.Create(&transfer.Tx).Error
		if err != nil {
			return err
		}
		for _, channel := range transfer.Channels {
			delivery := Deliveries{
				UserTxID:       transfer.Tx.ID,
				SubscriptionID: channel.ID,
				Channel:        channel.Channel,
			}
			err = tx.Create(&delivery).Error
			if err != nil {
				return err
			}
		}
		return nil
	})
	return err
}

func (d *Database) GetUserSubscriptions(ctx context.Context, userID int64) ([]UserSubscriptions, error) {
	return nil, nil
}

func (d *Database) Close() error {
	return nil
}
