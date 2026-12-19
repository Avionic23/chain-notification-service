package notification_service

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/rabbitmq/amqp091-go"
	"notification-service/internal/events"
	"notification-service/notification-service/db"
	"sync"
	"time"
)

type Database interface {
	GetUserWallet(ctx context.Context, chainID int64, addresses []string) ([]db.UserWallet, error)
	SaveUserTransaction(ctx context.Context, transfer db.NewTransfer) error
	GetUserSubscriptions(ctx context.Context, userID int64) ([]db.UserSubscriptions, error)
	Close() error
}

type Consumer interface {
	Consume(ctx context.Context) (<-chan amqp091.Delivery, <-chan *amqp091.Error, func(), error)
	Close() error
}

type NotificationService struct {
	consumer Consumer
	db       Database
	wg       sync.WaitGroup
}

func NewService(consumer Consumer, db Database) *NotificationService {
	return &NotificationService{
		consumer: consumer,
		db:       db,
		wg:       sync.WaitGroup{},
	}
}

func (ns *NotificationService) GracefulClose() {
	ns.wg.Wait()
	ns.db.Close()
	ns.consumer.Close()
}

func (ns *NotificationService) ProcessTransaction(ctx context.Context) error {
	ns.wg.Add(1)
	defer ns.wg.Done()
outerLoop:
	for {
		parentCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		deliveries, closed, unsubscribe, err := ns.consumer.Consume(parentCtx)
		cancel()
		if err != nil {
			// retry/backoff
			continue
		}
	innerLoop:
		for {
			select {
			case <-ctx.Done():
				unsubscribe()
				return ctx.Err()
			case <-closed:
				continue outerLoop
			case d, ok := <-deliveries:
				if !ok {
					continue outerLoop
				}
				txEvent := events.TxEvent{}
				switch d.ContentType {
				case "application/json":
					err = json.Unmarshal(d.Body, &txEvent)
					if err != nil {
						d.Nack(false, false)
						continue
					}
				default:
					d.Nack(false, false)
					continue
				}
				addresses := []string{txEvent.From, txEvent.To}
				parentCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
				userWallets, err := ns.db.GetUserWallet(parentCtx, int64(txEvent.ChainId), addresses)
				cancel()
				if err != nil {
					// retry/backoff
					d.Nack(false, true)
					continue
				}
				for _, wallet := range userWallets {
					parentCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
					channels, err := ns.db.GetUserSubscriptions(parentCtx, wallet.UserID)
					cancel()
					if err != nil {
						// retry/backoff
						d.Nack(false, true)
						continue innerLoop
					}
					tx := db.UserTransaction{
						EventID:   txEvent.EventID,
						UserID:    wallet.UserID,
						WalletID:  wallet.ID,
						ChainID:   int64(txEvent.ChainId),
						TxHash:    txEvent.Hash,
						Type:      txEvent.Type,
						FromAddr:  txEvent.From,
						ToAddr:    txEvent.To,
						Value:     txEvent.Value,
						BlockTime: txEvent.Time,
						CreatedAt: time.Now(),
					}
					if wallet.Address == txEvent.From {
						tx.Direction = "out"
					}
					if wallet.Address == txEvent.To {
						tx.Direction = "in"
					}
					transfer := db.NewTransfer{Tx: tx, Channels: channels}
					parentCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
					err = ns.db.SaveUserTransaction(parentCtx, transfer)
					cancel()
					if err != nil && !errors.Is(err, db.ErrUniqueConstraint) {
						// retry/backoff
						d.Nack(false, true)
						continue innerLoop
					}
				}
				d.Ack(false)
			}
		}
	}
}
