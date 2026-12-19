package db

import "gorm.io/gorm"

type Database struct {
	db *gorm.DB
}

type WalletAddress struct {
	ID        int    `gorm:"AUTO_INCREMENT" json:"id,omitempty"`
	Address   string `gorm:"address" json:"address"`
	IsDeleted bool   `gorm:"is_deleted" json:"is_deleted"`
	UpdatedAt uint64 `gorm:"updated_at" json:"updated_at"`
}

func (d *Database) GetLatestUpdatedAddrs(updatedAt uint64) ([]WalletAddress, error) {
	walletAddr := make([]WalletAddress, 0)
	// fetch wallet addresses higher than 'updateAt'
	return walletAddr, nil
}

func (d *Database) Close() error {
	return nil
}
