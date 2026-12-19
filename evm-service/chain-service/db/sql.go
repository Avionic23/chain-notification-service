package db

import "gorm.io/gorm"

type Database struct {
	db *gorm.DB
}

func (db *Database) SaveLastBlock(chainId, blockNumber uint64) error {
	return nil
}

func (db *Database) GetLastBlock(chainId uint64) (uint64, error) {
	return 0, nil
}

func (db *Database) InsertBlock(chainId, blockNumber uint64) error {
	return nil
}
